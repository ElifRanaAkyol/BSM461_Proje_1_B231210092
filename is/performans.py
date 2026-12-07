# -*- coding: utf-8 -*-
"""Adım 8.4 · Z5 — performans kararı, ölçümlü: broadcast join ↔ sort-merge join.

  docker compose exec spark spark-submit is/performans.py [--tekrar 3] [--bekle 0]

Aynı sorgu (T1: ürün başına satış/iade/ciro + urunler.csv join + kategori toplamı) iki stratejiyle:
  A) sort-merge join   : spark.sql.autoBroadcastJoinThreshold = -1 (broadcast kapalı)
  B) broadcast join    : küçük boyut tablosu (500 satır) her göreve kopyalanır
Ayrıca join'i toplulaştırmadan ÖNCE yapan (olay tablosu büyükken) sürüm de ölçülür; asıl fark orada görünür.
Her sürüm --tekrar kez çalışır; ortalama ve min/max kanit/olcumler.csv'ye yazılır, planlar kanit/explain-perf-*.txt.
"""
import argparse, statistics, sys, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from ortak_is import BOYUT, KANIT, PARQUET, Sure, olcum_yaz, plan_metni

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=3)
ap.add_argument("--bekle", type=int, default=0)
a = ap.parse_args()

spark = SparkSession.builder.appName("performans-join").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.adaptive.enabled", "false")   # AQE planı çalışırken değiştirmesin: iki strateji net ayrılsın

urunler = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "urunler.csv").cache()
urunler.count()


def sorgu():
    """Join olay düzeyinde (3 M satır) — kategori başına iade oranı."""
    olay = spark.read.parquet(PARQUET).filter(F.col("tur").isin("satis", "iade"))
    return (olay.join(urunler, "urun_id")
                .groupBy("kategori")
                .agg(F.sum(F.when(F.col("tur") == "satis", F.col("adet"))).alias("satilan"),
                     F.sum(F.when(F.col("tur") == "iade", F.col("adet"))).alias("iade"),
                     F.sum(F.col("adet") * (F.col("birim_fiyat") - F.col("birim_maliyet"))).alias("brut_kar")))


SECENEK = {"sort-merge join": "-1", "broadcast join": str(10 * 1024 * 1024)}
sorgu().collect()   # ısınma
for ad, esik in SECENEK.items():
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
    q = sorgu()
    with open(f"{KANIT}/explain-perf-{ad.split()[0]}.txt", "w", encoding="utf-8") as f:
        f.write(f"# Performans deneyi · {ad} · autoBroadcastJoinThreshold={esik}\n\n" + plan_metni(q))
    sureler = []
    for _ in range(a.tekrar):
        with Sure() as s:
            sorgu().collect()
        sureler.append(s.s)
    olcum_yaz("Z5", f"performans: {ad}", round(statistics.mean(sureler), 2), "s", a.tekrar,
              f"olay düzeyinde join + kategori toplamı · min {min(sureler):.2f} / max {max(sureler):.2f} s · "
              f"tekiller: {' / '.join(f'{x:.2f}' for x in sureler)}")

# İkinci karar: shuffle bölüm sayısı (varsayılan 200 ↔ bizim 8) — broadcast açıkken
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
for bolum in (200, 8):
    spark.conf.set("spark.sql.shuffle.partitions", str(bolum))
    sureler = []
    for _ in range(a.tekrar):
        with Sure() as s:
            (spark.read.parquet(PARQUET).groupBy("magaza_id", "tarih")
                  .agg(F.sum(F.col("adet") * F.col("birim_fiyat"))).collect())
        sureler.append(s.s)
    olcum_yaz("Z5", f"performans: shuffle.partitions={bolum}", round(statistics.mean(sureler), 2), "s", a.tekrar,
              f"mağaza × gün cirosu · min {min(sureler):.2f} / max {max(sureler):.2f} s")

if a.bekle:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    sorgu().collect()          # Spark UI'da son iş: sort-merge join aşamaları
    print(f"Spark UI açık: http://localhost:4040 — {a.bekle} s"); time.sleep(a.bekle)
spark.stop()
