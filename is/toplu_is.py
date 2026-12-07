# -*- coding: utf-8 -*-
"""TOPLU HAT — Şablon 2 (satış ve stok) · grup B231210092

  docker compose exec spark spark-submit is/toplu_is.py            # bütün hat
  docker compose exec spark spark-submit is/toplu_is.py --bekle 90 # sonda 90 s bekle (Spark UI ekran görüntüsü için)

Hat: ham JSON (S3) → temizleme (+karantina) → Parquet (zstd, tarih=…/) → Delta tablosu
     → boyut tablolarıyla broadcast join → iki toplu sorunun özetleri → S3 + analiz/cikti/*.csv

İki toplu soru:
  T1 (sıralama): En çok satan ve en çok iade edilen ürünler hangileri; hangi kategorinin iade oranı yüksek?
  T2 (eğilim):   Mağazalar nasıl karşılaştırılır — mağaza ve haftanın günü başına ciro, m² başına ciro?

Kirli veri kararı (Z10):
  • tekrar eden olay (aynı siparis_id)        → atılır (dropDuplicates) — aynı satış iki kez sayılmasın
  • birim_fiyat eksik/boş                     → DÜZELTİLİR: ürünün fiyatı sabittir, aynı ürünün diğer
                                                kayıtlarındaki fiyatla doldurulur
  • siparis_id, magaza_id, urun_id, adet, tur,
    olay_zamani eksik/boş                     → KARANTİNA tablosuna ayrılır (s3a://islenmis/karantina/satis/)
"""
import argparse, csv, os, sys, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F, Window
from ortak_is import (BOYUT, HAM, KANIT, KARANTINA, OZET, PARQUET, SEMA, TABLO, Sure,
                      olcum_yaz, plan_metni, s3_dosyalar)

ap = argparse.ArgumentParser()
ap.add_argument("--kodek", default="zstd", help="Parquet kodeki (ölçüm: is/olcum_bicim.py)")
ap.add_argument("--bekle", type=int, default=0, help="iş bitince Spark UI açık kalsın diye kaç saniye beklensin")
ap.add_argument("--delta-yok", action="store_true", help="Delta tablosunu yeniden yazma (yalnızca analiz)")
a = ap.parse_args()

spark = SparkSession.builder.appName("toplu-satis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
CIKTI = "/kit/analiz/cikti"
os.makedirs(CIKTI, exist_ok=True)

# ── 1. Ham veriyi oku (şema elle) ──────────────────────────────────────────
with Sure() as s:
    ham = (spark.read.schema(SEMA).json(HAM)
           .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
           .withColumn("tarih", F.to_date("olay_zamani")))
    ham.cache()
    n_ham = ham.count()
olcum_yaz("Z5", "ham okuma + önbellek", round(s.s, 2), "s", 1, f"{n_ham:,} satır")

# ── 2. Temizle ─────────────────────────────────────────────────────────────
# 2a. tekrar: aynı siparis_id'li satırlardan biri kalır (siparis_id boşsa tekrar ayıklaması yapılamaz → karantina)
tekilsiz = ham.dropDuplicates(["siparis_id"])
# dropDuplicates(siparis_id) siparis_id'si null olanları da TEK satıra indirir; onları ayrıca ekleyip karantinaya yollarız
null_sip = ham.filter(F.col("siparis_id").isNull())
tekil = tekilsiz.filter(F.col("siparis_id").isNotNull()).unionByName(null_sip)
n_tekrar = n_ham - tekil.count()
olcum_yaz("Z10", "toplu: atılan tekrar olay", n_tekrar, "kayıt", 1, "dropDuplicates(siparis_id)")

# 2b. birim_fiyat düzeltme: ürünün en sık görülen fiyatı
fiyat = (tekil.filter(F.col("birim_fiyat").isNotNull() & F.col("urun_id").isNotNull())
              .groupBy("urun_id", "birim_fiyat").count()
              .withColumn("s", F.row_number().over(Window.partitionBy("urun_id").orderBy(F.desc("count"))))
              .filter("s = 1").select("urun_id", F.col("birim_fiyat").alias("dogru_fiyat")))
duzeltilecek = tekil.filter(F.col("birim_fiyat").isNull() & F.col("urun_id").isNotNull()).count()
duzeltilmis = (tekil.join(F.broadcast(fiyat), "urun_id", "left")
                    .withColumn("fiyat_duzeltildi", F.col("birim_fiyat").isNull() & F.col("dogru_fiyat").isNotNull())
                    .withColumn("birim_fiyat", F.coalesce("birim_fiyat", "dogru_fiyat"))
                    .drop("dogru_fiyat"))
olcum_yaz("Z10", "toplu: düzeltilen birim_fiyat", duzeltilecek, "kayıt", 1, "ürünün en sık fiyatıyla dolduruldu")

# 2c. karantina
gecerli_kosul = F.lit(True)
for alan in ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]:
    gecerli_kosul = gecerli_kosul & F.col(alan).isNotNull()
temiz = duzeltilmis.filter(gecerli_kosul)
karantina = duzeltilmis.filter(~gecerli_kosul)
karantina.write.mode("overwrite").parquet(KARANTINA)
n_kar = spark.read.parquet(KARANTINA).count()
olcum_yaz("Z10", "toplu: karantinaya alınan kayıt", n_kar, "kayıt", 1, KARANTINA)

# ── 3. Parquet (tarih=…/ bölümlü, zstd) ────────────────────────────────────
# Küçük dosya problemi (Z4): dropDuplicates'in shuffle'ı veriyi 8 bölüme dağıtır; her bölüm her tarihe
# yazınca 8 × 14 ≈ 100 küçük dosya oluşur (ölçüldü: 98 dosya, ort. 0,43 MB). repartition("tarih")
# her tarihin satırlarını tek göreve toplar → günde 1 dosya.
if os.environ.get("KUCUK_DOSYA") != "1":
    temiz = temiz.repartition("tarih")
with Sure() as s:
    temiz.write.mode("overwrite").option("compression", a.kodek).partitionBy("tarih").parquet(PARQUET)
d = [x for x in s3_dosyalar(spark, PARQUET) if x[0].endswith(".parquet")]
olcum_yaz("Z4", "işlenmiş Parquet dosya sayısı", len(d), "dosya", 1,
          f"ortalama {sum(b for _, b in d)/len(d)/1e6:.2f} MB · yazma {s.s:.1f} s")
n_temiz = spark.read.parquet(PARQUET).count()
olcum_yaz("Z10", "toplu: temiz satır", n_temiz, "satır", 1, f"ham {n_ham:,} − tekrar {n_tekrar} − karantina {n_kar}")
ham.unpersist()

# ── 4. Delta tablosu (sürüm 0: ilk yükleme) ────────────────────────────────
if not a.delta_yok:
    with Sure() as s:
        spark.read.parquet(PARQUET).write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
    olcum_yaz("Z7", "Delta ilk yazma süresi", round(s.s, 2), "s", 1, TABLO)

# ── 5. Boyut tabloları ─────────────────────────────────────────────────────
urunler = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "magazalar.csv")

olaylar = spark.read.format("delta").load(TABLO)

# ── 6. T1: ürün ve kategori — en çok satan / iade edilen, iade oranı ───────
urun_ozet = (olaylar.filter(F.col("tur").isin("satis", "iade"))
             .groupBy("urun_id")
             .agg(F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satilan_adet"),
                  F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
                  F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat")).otherwise(0)).alias("ciro"))
             .join(F.broadcast(urunler), "urun_id")
             .withColumn("brut_kar", F.col("ciro") - F.col("satilan_adet") * F.col("birim_maliyet")))

kategori_ozet = (urun_ozet.groupBy("kategori")
                 .agg(F.sum("satilan_adet").alias("satilan_adet"), F.sum("iade_adet").alias("iade_adet"),
                      F.sum("ciro").alias("ciro"), F.sum("brut_kar").alias("brut_kar"))
                 .withColumn("iade_orani", F.col("iade_adet") / F.col("satilan_adet"))
                 .orderBy(F.desc("iade_orani")))

# explain(): planı dosyaya yaz (Adım 8) — T1'in kategori sorgusu (join + iki groupBy + orderBy)
with open(f"{KANIT}/explain-1.txt", "w", encoding="utf-8") as f:
    f.write("# T1 · kategori başına satış, iade ve iade oranı — explain(mode='formatted')\n")
    f.write("# kaynak: Delta tablosu s3a://tablolar/satis · boyut: urunler.csv (broadcast)\n\n")
    f.write(plan_metni(kategori_ozet))

# Delta'da tarih filtresi: bölüm budama (partition pruning) + pushdown gösterimi
son_hafta = (spark.read.parquet(PARQUET)
             .filter((F.col("tarih") >= F.date_sub(F.current_date(), 7)) & (F.col("tur") == "iade"))
             .groupBy("urun_id").agg(F.sum("adet").alias("iade_adet"))
             .orderBy(F.desc("iade_adet")))
with open(f"{KANIT}/explain-2.txt", "w", encoding="utf-8") as f:
    f.write("# Son 7 günde en çok iade edilen ürünler (Parquet) — bölüm budama ve PushedFilters\n\n")
    f.write(plan_metni(son_hafta))

with Sure() as s:
    urun_satir = urun_ozet.orderBy(F.desc("satilan_adet")).collect()
    kat_satir = kategori_ozet.collect()
olcum_yaz("Z5", "T1 sorgu süresi (ürün + kategori)", round(s.s, 2), "s", 1, "Delta, broadcast join")

# ── 7. T2: mağaza karşılaştırması ──────────────────────────────────────────
gunluk = (olaylar.filter(F.col("tur") == "satis")
          .groupBy("magaza_id", "tarih")
          .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro"), F.count("*").alias("satis_sayisi"))
          .join(F.broadcast(magazalar), "magaza_id")
          .withColumn("gun", F.date_format("tarih", "E"))
          .withColumn("ciro_m2", F.col("ciro") / F.col("metrekare")))
saatlik = (olaylar.filter(F.col("tur") == "satis")
           .withColumn("tr_saat", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")))
           .groupBy("tr_saat").agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro"), F.count("*").alias("satis_sayisi")))
with open(f"{KANIT}/explain-3.txt", "w", encoding="utf-8") as f:
    f.write("# T2 · mağaza × gün cirosu + magazalar.csv join — explain(mode='formatted')\n\n")
    f.write(plan_metni(gunluk))
with Sure() as s:
    gunluk_satir = gunluk.orderBy("magaza_id", "tarih").collect()
    saat_satir = saatlik.orderBy("tr_saat").collect()
olcum_yaz("Z5", "T2 sorgu süresi (mağaza × gün + saat)", round(s.s, 2), "s", 1, "Delta, broadcast join")

# ── 8. Çıktılar: S3 (özet Parquet) ve analiz/cikti (küçültülmüş CSV) ──────
spark.createDataFrame(urun_satir).write.mode("overwrite").parquet(OZET + "urun/")
spark.createDataFrame(gunluk_satir).write.mode("overwrite").parquet(OZET + "magaza_gun/")


def csv_yaz(ad, satirlar):
    with open(f"{CIKTI}/{ad}", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(satirlar[0].asDict().keys())
        for r in satirlar:
            w.writerow(r.asDict().values())


csv_yaz("t1_urun.csv", urun_satir)
csv_yaz("t1_kategori.csv", kat_satir)
csv_yaz("t2_magaza_gun.csv", gunluk_satir)
csv_yaz("t2_saat.csv", saat_satir)
print("✓ özetler: analiz/cikti/*.csv ve", OZET)

if a.bekle:
    print(f"Spark UI açık: http://localhost:4040 — {a.bekle} s bekleniyor")
    time.sleep(a.bekle)
spark.stop()
