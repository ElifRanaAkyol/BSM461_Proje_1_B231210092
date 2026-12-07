# -*- coding: utf-8 -*-
"""Adım 6 · Z2 (dosya biçimi), Z4 (nesne deposu), Z10 (kirli veri sayımı) ölçümleri.

  docker compose exec spark spark-submit is/olcum_bicim.py [--tekrar 3]

Ölçtükleri (hepsi kanit/olcumler.csv'ye yazılır):
  1. Ham JSON: dosya sayısı, toplam bayt, olay başına ortalama bayt
  2. Kirli veri: alan başına "eksik alan" ve "boş değer" sayısı, tekrar eden olay sayısı
  3. Parquet'i üç kodekle (snappy, zstd, gzip) yazar: boyut, dosya sayısı, yazma süresi
  4. Aynı sorgu JSON'da ve her Parquet kodekinde: süre (her biri --tekrar kez, ortalama)
"""
import argparse, statistics, sys
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from ortak_is import HAM, SEMA, ZORUNLU, Sure, olcum_yaz, s3_dosyalar

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=3)
a = ap.parse_args()

spark = SparkSession.builder.appName("olcum-bicim").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ── 1. Ham JSON ────────────────────────────────────────────────────────────
dosyalar = [d for d in s3_dosyalar(spark, HAM) if d[0].endswith(".jsonl")]
json_bayt = sum(b for _, b in dosyalar)
metin = spark.read.text(HAM)
satir = metin.count()
olcum_yaz("Z4", "ham JSON dosya sayısı", len(dosyalar), "dosya", 1, "s3://ham/satis/tarih=*/ — günde bir dosya")
olcum_yaz("Z4", "ham JSON ortalama dosya boyutu", round(json_bayt / len(dosyalar) / 1e6, 2), "MB", 1, "")
olcum_yaz("Z2", "ham JSON toplam boyut", round(json_bayt / 1e6, 2), "MB", 1, f"{satir:,} satır")
olcum_yaz("Z1", "olay başına ortalama JSON boyutu", round(json_bayt / satir, 1), "bayt/olay", 1,
          "toplam bayt ÷ satır (satır sonu dahil)")

# ── 2. Kirli veri sayımı (Z10) ─────────────────────────────────────────────
# Eksik alan = anahtar JSON'da hiç yok; boş değer = anahtar var ama değeri null.
ifadeler = []
for alan in ZORUNLU:
    ifadeler.append(F.sum((~F.col("value").contains(f'"{alan}":')).cast("int")).alias(f"eksik_{alan}"))
    ifadeler.append(F.sum(F.col("value").contains(f'"{alan}": null').cast("int")).alias(f"bos_{alan}"))
kirli = metin.agg(*ifadeler).first().asDict()
toplam_eksik = sum(v for k, v in kirli.items() if k.startswith("eksik_"))
toplam_bos = sum(v for k, v in kirli.items() if k.startswith("bos_"))
for alan in ZORUNLU:
    if kirli[f"eksik_{alan}"] or kirli[f"bos_{alan}"]:
        olcum_yaz("Z10", f"kirli: {alan}", f"{kirli[f'eksik_{alan}']} eksik / {kirli[f'bos_{alan}']} boş", "kayıt", 1, "")
olcum_yaz("Z10", "eksik alanlı kayıt", toplam_eksik, "kayıt", 1, "anahtar JSON'da yok")
olcum_yaz("Z10", "boş değerli kayıt", toplam_bos, "kayıt", 1, "anahtar var, değer null")
tekrar_satir = satir - metin.distinct().count()
olcum_yaz("Z10", "tekrar eden olay (birebir aynı satır)", tekrar_satir, "kayıt", 1, f"toplam {satir:,} satırda")

# ── 3. Parquet: üç kodek ───────────────────────────────────────────────────
ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_zamani")))
ham.cache().count()          # okuma süresi yazma ölçümüne karışmasın

KODEKLER = ["snappy", "zstd", "gzip"]
for kodek in KODEKLER:
    yol = f"s3a://islenmis/kodek/{kodek}/"
    with Sure() as s:
        ham.write.mode("overwrite").option("compression", kodek).partitionBy("tarih").parquet(yol)
    d = [x for x in s3_dosyalar(spark, yol) if x[0].endswith(".parquet")]
    bayt = sum(b for _, b in d)
    olcum_yaz("Z2", f"Parquet boyutu ({kodek})", round(bayt / 1e6, 2), "MB", 1,
              f"{len(d)} dosya · JSON'un %{100*bayt/json_bayt:.1f}'i · sıkıştırma oranı {json_bayt/bayt:.1f}x")
    olcum_yaz("Z2", f"Parquet yazma süresi ({kodek})", round(s.s, 2), "s", 1, "önbellekteki veriden")
ham.unpersist()

# ── 4. Aynı sorgu: JSON vs Parquet ─────────────────────────────────────────
# Sorgu: satış türündeki olaylardan mağaza başına ciro (2 sütun + filtre sütunu okunur)
def sorgu(df):
    return (df.filter(F.col("tur") == "satis")
              .groupBy("magaza_id").agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro"))
              .collect())

kaynaklar = {"JSON": lambda: spark.read.schema(SEMA).json(HAM)}
for kodek in KODEKLER:
    kaynaklar[f"Parquet-{kodek}"] = (lambda k=kodek: spark.read.parquet(f"s3a://islenmis/kodek/{k}/"))

sorgu(kaynaklar["JSON"]())    # ısınma (JVM, S3 bağlantıları) — ölçüme katılmaz
for ad, kaynak in kaynaklar.items():
    sureler = []
    for _ in range(a.tekrar):
        with Sure() as s:
            sorgu(kaynak())
        sureler.append(s.s)
    olcum_yaz("Z2", f"sorgu süresi ({ad})", round(statistics.mean(sureler), 2), "s", a.tekrar,
              f"mağaza başına ciro · min {min(sureler):.2f} / max {max(sureler):.2f} s")

spark.stop()
