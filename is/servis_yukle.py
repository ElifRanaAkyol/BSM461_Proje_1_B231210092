# -*- coding: utf-8 -*-
"""Adım 9 · Z6 — toplu hattın sonuçlarını servis deposuna (MongoDB, veritabanı `satis_servis`) yükler.

  docker compose --profile servis up -d
  docker compose exec spark spark-submit is/servis_yukle.py

Koleksiyonlar (veri modeli — gerekçe raporun 9. bölümünde):
  urun_ozet   _id = urun_id                 · 14 günlük satış/iade/ciro + ürün bilgisi GÖMÜLÜ (kategori, marka, maliyet)
  magaza_gun  _id = "magaza_id|tarih"       · günlük ciro + mağaza bilgisi GÖMÜLÜ (şehir, m²)
  ciro_10dk   _id = "magaza_id|pencere"     · 10 dakikalık ciro — akış işiyle AYNI anahtar ve şekil:
                                              toplu hat geçmişi doldurur, akış hattı yeni pencereleri ekler
Yazma: replace + upsert (_id'ye göre) → iş iki kez çalışsa da sonuç aynı (idempotent).
"""
import sys
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from ortak_is import BOYUT, TABLO, olcum_yaz, Sure

spark = SparkSession.builder.appName("servis-yukle").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
VT = "satis_servis"


def yaz(df, kol):
    (df.write.format("mongodb").mode("append")
       .option("connection.uri", "mongodb://mongo:27017").option("database", VT).option("collection", kol)
       .option("operationType", "replace").option("idFieldList", "_id").option("upsertDocument", "true").save())


olay = spark.read.format("delta").load(TABLO)
urunler = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "magazalar.csv")
satis = F.col("tur") == "satis"

urun = (olay.groupBy("urun_id")
            .agg(F.sum(F.when(satis, F.col("adet")).otherwise(0)).alias("satilan_adet"),
                 F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
                 F.sum(F.when(satis, F.col("adet") * F.col("birim_fiyat")).otherwise(0)).alias("ciro"))
            .join(F.broadcast(urunler), "urun_id")
            .select(F.col("urun_id").alias("_id"), "satilan_adet", "iade_adet", F.round("ciro", 2).alias("ciro"),
                    F.struct("kategori", "marka", "birim_maliyet").alias("urun")))

magaza_gun = (olay.filter(satis).groupBy("magaza_id", "tarih")
                  .agg(F.round(F.sum(F.col("adet") * F.col("birim_fiyat")), 2).alias("ciro"), F.count("*").alias("satis_sayisi"))
                  .join(F.broadcast(magazalar), "magaza_id")
                  .select(F.concat_ws("|", F.col("magaza_id").cast("string"), F.col("tarih").cast("string")).alias("_id"),
                          "magaza_id", F.col("tarih").cast("timestamp").alias("tarih"), "ciro", "satis_sayisi",
                          F.struct("sehir", "metrekare").alias("magaza")))

ciro10 = (olay.groupBy(F.window("olay_zamani", "10 minutes"), "magaza_id")
              .agg(F.round(F.sum(F.when(satis, F.col("adet") * F.col("birim_fiyat")).otherwise(0)), 2).alias("ciro"),
                   F.sum(F.when(satis, 1).otherwise(0)).alias("satis_sayisi"), F.count("*").alias("olay_sayisi"))
              .select(F.concat_ws("|", F.col("magaza_id").cast("string"),
                                  F.date_format("window.start", "yyyy-MM-dd'T'HH:mm")).alias("_id"),
                      "magaza_id", F.col("window.start").alias("pencere_bas"), F.col("window.end").alias("pencere_bit"),
                      "ciro", "satis_sayisi", "olay_sayisi", F.lit("toplu").alias("kaynak")))

for ad, df in [("urun_ozet", urun), ("magaza_gun", magaza_gun), ("ciro_10dk", ciro10)]:
    with Sure() as s:
        n = df.count()
        yaz(df, ad)
    olcum_yaz("Z6", f"Mongo yükleme: {ad}", n, "belge", 1, f"{s.s:.1f} s · {VT}.{ad}")
spark.stop()
