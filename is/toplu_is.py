# -*- coding: utf-8 -*-
"""TOPLU HAT · Şablon 2 (satış ve stok) · Grup B231210092
ham JSON (S3) → temizleme → Parquet → Delta → boyut tablolarıyla join → iki toplu soru → sonuçlar

Toplu sorularımız:
  Soru 1  En çok satan ve en çok iade edilen ürünler; kategori bazında iade oranı ve brüt kâr
          (join: urunler.csv → kategori, marka, birim_maliyet)
  Soru 2  Şehir ve mağaza bazında günlük ciro ve iade oranı 14 günde nasıl değişiyor?
          (join: magazalar.csv → sehir, metrekare)

Çalıştırma (spark kapsayıcısında; önce toplu veriyi üretin, bkz. README):
  docker compose exec spark spark-submit is/toplu_is.py --kim Sude
  docker compose exec spark spark-submit is/toplu_is.py --kim Sude --join sortmerge     # performans kararı: önce
  docker compose exec spark spark-submit is/toplu_is.py --kim Sude --join broadcast     # performans kararı: sonra
  docker compose exec spark spark-submit is/toplu_is.py --kim Sude --bekle              # Spark UI ekran görüntüsü için iş bitince bekler

Çıktılar:
  kanit/explain-1.txt          Soru 2 sorgusunun fiziksel planı (explain formatted)
  kanit/toplu-cikti-<join>.txt bu çalıştırmanın ekran çıktısı (Out-File ile siz kaydedin)
  analiz/veri/*.csv            R grafikleri için küçük sonuç tabloları
  s3a://islenmis/satis/        temiz veri · Parquet · tarih=… bölümlü
  s3a://islenmis/satis_karantina/   ayrılan kusurlu kayıtlar
  s3a://tablolar/satis         temiz veri · Delta tablosu
  s3a://islenmis/satis_sonuc/  soru sonuçları (servis deposuna yüklemek için)
"""
import argparse, contextlib, csv, io, os, statistics, time
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="satis", choices=["satis"])
ap.add_argument("--kim", default="?", help="ölçümü yapan kişi (olcumler.csv için)")
ap.add_argument("--join", default="broadcast", choices=["broadcast", "sortmerge"],
                help="boyut tablolarıyla join stratejisi (performans kararı, Adım 8.4)")
ap.add_argument("--tekrar", type=int, default=3, help="analiz sorguları kaç kez ölçülsün (yönerge: en az 3)")
ap.add_argument("--kodek", default="zstd", choices=["snappy", "zstd", "gzip"], help="Parquet kodeki (Adım 6'daki ölçüme göre)")
ap.add_argument("--birlestir", action="store_true",
                help="Parquet'i her gün için tek dosyada birleştir (küçük dosya problemi, Z4): önce bayraksız, sonra bayrakla çalıştırıp karşılaştırın")
ap.add_argument("--yazma-atla", action="store_true", help="Parquet/Delta yazmayı atla (yalnızca analiz; tekrar ölçerken hızlı)")
ap.add_argument("--bekle", action="store_true", help="iş bitince Enter'a basılana kadar bekle (Spark UI: localhost:4040)")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"toplu-satis-{a.join}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
if a.join == "sortmerge":
    # Spark küçük tabloyu kendiliğinden broadcast eder (eşik 10 MB). "Önce" ölçümü için bunu kapatıyoruz.
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.parquet.compression.codec", a.kodek)

HAM = "s3a://ham/satis/"
BOYUT = "s3a://ham/boyut/satis/"
PARQUET = "s3a://islenmis/satis/"
KARANTINA = "s3a://islenmis/satis_karantina/"
TABLO = "s3a://tablolar/satis"
SONUC = "s3a://islenmis/satis_sonuc/"
os.makedirs("/kit/kanit", exist_ok=True)
os.makedirs("/kit/analiz/veri", exist_ok=True)

olcumler = []
def kaydet(olcum, deger, birim, kac, notu):
    olcumler.append(f"8,{a.kim},{olcum},{deger},{birim},{kac},{notu}")

# ── 1. Ham veriyi oku: şemayı elle veriyoruz (H2) ─────────────────────────
# Şema çıkarımı bütün JSON'u bir kez fazladan okur; elle verince tek okuma yeter.
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.IntegerType()),
    T.StructField("urun_id", T.IntegerType()),
    T.StructField("adet", T.IntegerType()),
    T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType()),
])
t0 = time.time()
ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_zamani")))
n_ham = ham.count()
print(f"ham satır: {n_ham:,}   ({time.time()-t0:.1f} s)")

# ── 2. Kirli veri: say, karar ver (Z10) ───────────────────────────────────
# Üretici kusurlu kayıtlarda bir alanı ya SİLİYOR (eksik alan) ya da null yapıyor (boş değer).
# Spark ikisini de null okur; ayırmak için ham metne bakıyoruz.
metin = spark.read.text(HAM)
alanlar = [f.name for f in SEMA.fields]
sayimlar = metin.select(
    *[F.sum(F.when(~F.col("value").contains(f'"{x}":'), 1).otherwise(0)).alias(f"eksik_{x}") for x in alanlar],
    *[F.sum(F.when(F.col("value").contains(f'"{x}": null'), 1).otherwise(0)).alias(f"bos_{x}") for x in alanlar],
).first().asDict()
eksik = {x: sayimlar[f"eksik_{x}"] for x in alanlar}
bos = {x: sayimlar[f"bos_{x}"] for x in alanlar}
tekrar = n_ham - ham.dropDuplicates().count()
print("\nKirli veri sayımı (alan · eksik · boş):")
for x in alanlar:
    print(f"  {x:12s} eksik {eksik[x]:>6,}   boş {bos[x]:>6,}")
print(f"  tekrar eden olay (birebir aynı satır): {tekrar:,}")
kaydet("eksik alanlı kayıt", sum(eksik.values()), "kayıt", 1, "alan JSON'da hiç yok")
kaydet("boş değerli kayıt", sum(bos.values()), "kayıt", 1, "alan null")
kaydet("tekrar eden olay", tekrar, "olay", 1, "birebir aynı satır")

# Kararımız:
#   • Tekrar eden olaylar → ATILIR (aynı satış iki kez sayılırsa stok ve ciro yanlış çıkar; H3 idempotentlik).
#   • birim_fiyat eksik/boş → DÜZELTİLİR: bir ürünün fiyatı veride sabit; aynı ürünün öteki satırlarından alınır.
#   • olay_zamani, urun_id, magaza_id, adet ya da tur eksik/boş → KARANTİNAYA alınır (ayrı klasör):
#     bu alanlar olmadan olay hiçbir soruya doğru katılamaz; ama atmak yerine saklıyoruz ki sonradan bakılabilsin.
#   • siparis_id eksik/boş → tutulur ama tekrar ayıklamada kullanılamaz (sayısı raporda).
tekil = ham.dropDuplicates()
fiyat = (tekil.where("birim_fiyat IS NOT NULL AND urun_id IS NOT NULL")
              .groupBy("urun_id").agg(F.max("birim_fiyat").alias("bilinen_fiyat")))
duzeltilmis = (tekil.join(F.broadcast(fiyat), "urun_id", "left")
                    .withColumn("fiyat_duzeltildi", F.col("birim_fiyat").isNull() & F.col("bilinen_fiyat").isNotNull())
                    .withColumn("birim_fiyat", F.coalesce("birim_fiyat", "bilinen_fiyat"))
                    .drop("bilinen_fiyat"))
zorunlu = "olay_zamani IS NOT NULL AND urun_id IS NOT NULL AND magaza_id IS NOT NULL AND adet IS NOT NULL AND tur IS NOT NULL AND birim_fiyat IS NOT NULL"
temiz = duzeltilmis.where(zorunlu).drop("fiyat_duzeltildi")
karantina = duzeltilmis.where(f"NOT ({zorunlu})")
n_temiz = temiz.count()
n_karantina = karantina.count()
n_duzeltilen = duzeltilmis.where("fiyat_duzeltildi").count()
print(f"\ntemiz: {n_temiz:,} · karantina: {n_karantina:,} · fiyatı düzeltilen: {n_duzeltilen:,} · atılan tekrar: {tekrar:,}")
kaydet("karantinaya alınan kayıt", n_karantina, "kayıt", 1, "zorunlu alan eksik/boş")
kaydet("fiyatı düzeltilen kayıt", n_duzeltilen, "kayıt", 1, "aynı ürünün fiyatından")
kaydet("temiz kayıt", n_temiz, "kayıt", 1, f"ham {n_ham}")

# ── 3. Parquet ve Delta olarak yaz (Z2, Z4, Z7) ───────────────────────────
if not a.yazma_atla:
    t0 = time.time()
    yazilacak = temiz.repartition("tarih") if a.birlestir else temiz     # aynı günün satırları tek görevde → gün başına 1 dosya
    yazilacak.write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
    sure = time.time() - t0
    karantina.write.mode("overwrite").parquet(KARANTINA)
    fs = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark.sparkContext._jvm.java.net.URI(PARQUET), spark.sparkContext._jsc.hadoopConfiguration())
    it = fs.listFiles(spark.sparkContext._jvm.org.apache.hadoop.fs.Path(PARQUET), True)
    boyutlar = []
    while it.hasNext():
        f = it.next()
        if f.getPath().getName().endswith(".parquet"):
            boyutlar.append(f.getLen())
    print(f"\nParquet ({a.kodek}) yazıldı: {PARQUET} · {sure:.1f} s · {len(boyutlar)} dosya · "
          f"toplam {sum(boyutlar)/1e6:.1f} MB · ortalama {sum(boyutlar)/max(len(boyutlar),1)/1e6:.2f} MB")
    duzen = "birleştirilmiş" if a.birlestir else "birleştirilmemiş"
    kaydet(f"Spark Parquet dosya sayısı · {duzen}", len(boyutlar), "dosya", 1, f"tarih=… bölümlü · {a.kodek}")
    kaydet(f"Spark Parquet ortalama dosya boyutu · {duzen}", round(sum(boyutlar)/max(len(boyutlar),1)/1e6, 2), "MB", 1, "küçük dosya kontrolü")
    t0 = time.time(); spark.read.parquet(PARQUET).where("tur = 'iade'").count(); okuma = time.time() - t0
    print(f"Parquet'ten bir sayım (iade) süresi: {okuma:.2f} s")
    kaydet(f"Parquet okuma (iade sayımı) · {duzen}", round(okuma, 2), "s", 1, f"{len(boyutlar)} dosya")

    t0 = time.time()
    yazilacak.write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
    print(f"Delta tablosu yazıldı: {TABLO} · {time.time()-t0:.1f} s")

# ── 4. Analiz: Delta tablosu + boyut tabloları ────────────────────────────
satis = spark.read.format("delta").load(TABLO)
urunler = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "magazalar.csv")
if a.join == "broadcast":
    urunler, magazalar = F.broadcast(urunler), F.broadcast(magazalar)

tutar = F.col("adet") * F.col("birim_fiyat")
# Soru 1 — ürün ve kategori
urun_ozet = (satis.where("tur IN ('satis', 'iade')")
             .join(urunler, "urun_id")
             .groupBy("urun_id", "kategori", "marka")
             .agg(F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satilan_adet"),
                  F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
                  F.sum(F.when(F.col("tur") == "satis", tutar).otherwise(-tutar)).alias("net_ciro"),
                  F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_maliyet"))
                         .otherwise(-F.col("adet") * F.col("birim_maliyet"))).alias("maliyet"))
             .withColumn("iade_orani", F.round(F.col("iade_adet") / F.col("satilan_adet"), 4))
             .withColumn("brut_kar", (F.col("net_ciro") - F.col("maliyet")).cast("decimal(18,2)"))
             .withColumn("net_ciro", F.col("net_ciro").cast("decimal(18,2)"))
             .withColumn("maliyet", F.col("maliyet").cast("decimal(18,2)")))
# Oran doğrudan ortalanmaz: önce (iade, satılan) toplanır, en sonda bölünür (H5 combiner kuralı).
kategori_ozet = (urun_ozet.groupBy("kategori")
                 .agg(F.sum("satilan_adet").alias("satilan_adet"), F.sum("iade_adet").alias("iade_adet"),
                      F.sum("net_ciro").alias("net_ciro"), F.sum("brut_kar").alias("brut_kar"))
                 .withColumn("iade_orani", F.round(F.col("iade_adet") / F.col("satilan_adet"), 4))
                 .orderBy(F.desc("net_ciro")))
# Soru 2 — şehir × mağaza × gün
gunluk = (satis.where("tur IN ('satis', 'iade')")
          .join(magazalar, "magaza_id")
          .groupBy("tarih", "sehir", "magaza_id")
          .agg(F.sum(F.when(F.col("tur") == "satis", tutar).otherwise(-tutar)).cast("decimal(18,2)").alias("net_ciro"),
               F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satilan_adet"),
               F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"))
          .withColumn("iade_orani", F.round(F.col("iade_adet") / F.col("satilan_adet"), 4))
          .orderBy("tarih", "sehir", "magaza_id"))

# Servis deposu (Adım 9) için iki tablo daha:
#   mağaza × ürün × gün satışları (uygulamanın "bu mağazada bu ürün son 7 günde kaç sattı?" sorusu)
#   dönem sonu stok: başlangıç stoğu + stok girişi + iade − satış (ürün bazında; başlangıç stoğu ürün bazında verilir)
magaza_urun_gun = (satis.groupBy("magaza_id", "urun_id", "tarih")
                   .agg(F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satilan_adet"),
                        F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
                        F.sum(F.when(F.col("tur") == "stok_girisi", F.col("adet")).otherwise(0)).alias("giris_adet")))
baslangic = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/satis_baslangic_stok.csv")
stok_son = (satis.groupBy("urun_id")
            .agg(F.sum(F.when(F.col("tur") == "satis", -F.col("adet")).otherwise(F.col("adet"))).alias("degisim"))
            .join(baslangic, "urun_id", "right")       # 500 satır; stoğu hiç hareket etmeyen ürün de kalsın
            .withColumn("stok", F.col("baslangic_stok") + F.coalesce(F.col("degisim"), F.lit(0)))
            .select("urun_id", "baslangic_stok", "degisim", "stok"))

# ── 5. Plan: explain (Adım 8.2) ──────────────────────────────────────────
tampon = io.StringIO()
with contextlib.redirect_stdout(tampon):
    print(f"### Soru 2 · şehir × mağaza × gün ciro · join={a.join}\n")
    gunluk.explain(mode="formatted")
    print(f"\n\n### Soru 1 · ürün özeti (join urunler) · join={a.join}\n")
    urun_ozet.explain(mode="formatted")
plan = tampon.getvalue()
ad = "kanit/explain-1.txt" if a.join == "broadcast" else "kanit/explain-1-sortmerge.txt"
open(f"/kit/{ad}", "w", encoding="utf-8").write(plan)
import re
s2 = plan.split("### Soru 1")[0]
n_ex = len(re.findall(r"^\(\d+\) Exchange", s2, re.M)); n_bex = len(re.findall(r"^\(\d+\) BroadcastExchange", s2, re.M))
print(f"\nPlan kaydedildi: {ad}   (Soru 2: {n_ex} Exchange (shuffle) · {n_bex} BroadcastExchange)")
print("İpucu: planın 'BroadcastHashJoin' mi 'SortMergeJoin' mi kullandığına ve PushedFilters / ReadSchema satırlarına bakın.")

# ── 6. Süre ölçümü (Adım 8.4): her sorgu --tekrar kez ────────────────────
def olc(df, ad):
    sureler = []
    for _ in range(a.tekrar):
        t0 = time.time()
        df.write.format("noop").mode("overwrite").save()   # sonucu üretir, hiçbir yere yazmaz
        sureler.append(time.time() - t0)
    ort = statistics.mean(sureler)
    print(f"  {ad:28s} ortalama {ort:.2f} s   ({', '.join(f'{s:.2f}' for s in sureler)})")
    kaydet(f"{ad} süresi · join={a.join}", round(ort, 2), "s", a.tekrar, "noop yazma · ilk çalıştırma dahil")
    return ort
print(f"\nSüreler (join={a.join}, {a.tekrar} tekrar):")
olc(urun_ozet, "Soru 1 (ürün özeti)")
olc(gunluk, "Soru 2 (günlük ciro)")

# ── 7. Sonuçları yaz: S3 (servis deposu için) ve küçük CSV (R için) ──────
def csv_yaz(df, yol):
    satirlar = df.collect()        # sonuçlar küçük (en fazla birkaç yüz satır); büyük veride collect() yapmayın
    with open(yol, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        for r in satirlar:
            w.writerow(list(r))
    return len(satirlar)

if not a.yazma_atla:
    urun_ozet.write.mode("overwrite").parquet(SONUC + "urun_ozet")
    gunluk.write.mode("overwrite").parquet(SONUC + "gunluk_magaza")
    magaza_urun_gun.coalesce(1).write.mode("overwrite").parquet(SONUC + "magaza_urun_gun")
    stok_son.coalesce(1).write.mode("overwrite").parquet(SONUC + "stok_son")
n1 = csv_yaz(urun_ozet.orderBy(F.desc("satilan_adet")), "/kit/analiz/veri/soru1_urun.csv")
n2 = csv_yaz(kategori_ozet, "/kit/analiz/veri/soru1_kategori.csv")
n3 = csv_yaz(gunluk, "/kit/analiz/veri/soru2_gunluk.csv")
n4 = csv_yaz(stok_son.orderBy("stok"), "/kit/analiz/veri/stok_son.csv")
print(f"\nR için yazıldı: analiz/veri/soru1_urun.csv ({n1}) · soru1_kategori.csv ({n2}) · soru2_gunluk.csv ({n3}) · stok_son.csv ({n4})")

print("\nEn çok satan 5 ürün:")
urun_ozet.orderBy(F.desc("satilan_adet")).show(5, truncate=False)
print("En çok iade edilen 5 ürün (adet):")
urun_ozet.orderBy(F.desc("iade_adet")).show(5, truncate=False)
print("Kategori bazında:")
kategori_ozet.show(truncate=False)

print("\n== kanit/olcumler.csv'ye eklenecek satırlar ==")
print("\n".join(olcumler))

if a.bekle:
    input("\nSpark UI açık: http://localhost:4040 → Stages ve Jobs ekran görüntülerini alın, sonra Enter'a basın… ")
spark.stop()
