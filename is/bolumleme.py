# -*- coding: utf-8 -*-
"""Adım 7 · Z3 — bölüm anahtarı adayları, sıcak nokta ölçümü, tuzlama, tekrarın sonuca etkisi.

  docker compose exec spark spark-submit is/bolumleme.py

Her aday anahtar için:
  • en büyük anahtarın toplamdaki payı (%)
  • anahtar hash'iyle 8 bölüme (Spark shuffle) ve 6 bölüme (Kafka konumuz) dağıtınca en dolu bölüm ÷ ortalama
Ölçümler kanit/olcumler.csv'ye, ayrıntılı tablo analiz/cikti/bolumleme.csv'ye yazılır.
"""
import csv, sys
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from ortak_is import HAM, PARQUET, SEMA, olcum_yaz

spark = SparkSession.builder.appName("bolumleme").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(PARQUET).cache()
n = df.count()

ADAYLAR = {
    "urun_id": F.col("urun_id").cast("string"),
    "magaza_id": F.col("magaza_id").cast("string"),
    "tarih": F.col("tarih").cast("string"),
    "siparis_id": F.col("siparis_id"),
    "magaza_id+urun_id (bileşik)": F.concat_ws("-", "magaza_id", "urun_id"),
    # tuzlama: aynı ürünün olayları 8 alt anahtara bölünür (tuz = siparis_id'nin hash'i mod 8)
    "urun_id + tuz(8)": F.concat_ws("-", F.col("urun_id"), F.pmod(F.hash("siparis_id"), F.lit(8))),
    "urun_id + tuz(32)": F.concat_ws("-", F.col("urun_id"), F.pmod(F.hash("siparis_id"), F.lit(32))),
}

satirlar = []
for ad, ifade in ADAYLAR.items():
    k = df.select(ifade.alias("k"))
    sayim = k.groupBy("k").count()
    farkli = sayim.count()
    en_buyuk = sayim.agg(F.max("count")).first()[0]
    sonuc = {"anahtar": ad, "farkli_deger": farkli, "en_buyuk_pay_yuzde": round(100 * en_buyuk / n, 2)}
    for b in (8, 6):
        bol = sayim.groupBy(F.pmod(F.hash("k"), F.lit(b)).alias("bolum")).agg(F.sum("count").alias("c")).collect()
        dolu = max(r["c"] for r in bol)
        sonuc[f"max_ort_{b}"] = round(dolu / (n / b), 2)
    satirlar.append(sonuc)
    olcum_yaz("Z3", f"sıcak nokta · {ad}", sonuc["max_ort_8"], "en dolu ÷ ortalama (8 bölüm)", 1,
              f"en büyük anahtar %{sonuc['en_buyuk_pay_yuzde']} · {farkli} farklı değer · 6 bölümde {sonuc['max_ort_6']}")

# Ürün payları: en büyük 5 ürün toplamın ne kadarı? (Zipf çarpıklığı)
ilk5 = df.groupBy("urun_id").count().orderBy(F.desc("count")).limit(5).collect()
olcum_yaz("Z3", "en çok olay üreten 5 ürünün payı", round(100 * sum(r["count"] for r in ilk5) / n, 1), "%", 1,
          "ürünler: " + ", ".join(str(r["urun_id"]) for r in ilk5))

with open("/kit/analiz/cikti/bolumleme.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(satirlar[0]))
    w.writeheader()
    w.writerows(satirlar)

# ── Tekrar eden olay sonucu değiştiriyor mu? (H3 idempotentlik) ────────────
ham = spark.read.schema(SEMA).json(HAM).filter("tur = 'satis' AND adet IS NOT NULL AND birim_fiyat IS NOT NULL")
ciro_ham = ham.agg(F.sum(F.col("adet") * F.col("birim_fiyat"))).first()[0]
adet_ham = ham.agg(F.sum("adet")).first()[0]
tekil = ham.dropDuplicates(["siparis_id"])
ciro_tekil = tekil.agg(F.sum(F.col("adet") * F.col("birim_fiyat"))).first()[0]
adet_tekil = tekil.agg(F.sum("adet")).first()[0]
olcum_yaz("Z3", "tekrar ayıklanmasa fazladan sayılan satış adedi", adet_ham - adet_tekil, "adet", 1,
          f"ham {adet_ham:,} / tekil {adet_tekil:,}")
olcum_yaz("Z3", "tekrar ayıklanmasa fazladan ciro", round(ciro_ham - ciro_tekil, 2), "TL", 1,
          f"%{100*(ciro_ham-ciro_tekil)/ciro_tekil:.3f} fazla")
spark.stop()
