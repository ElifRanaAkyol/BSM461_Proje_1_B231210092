# -*- coding: utf-8 -*-
"""Yeniden başlatma deneyinin kontrolü: akışın Delta'ya yazdığı ham olayları sayar.

  docker compose exec spark spark-submit is/akis_kontrol.py --calisma ana
Yazar: satır sayısı, tekil (siparis_id, olay_zamani) sayısı, iki kez yazılmış olay sayısı, Delta sürüm sayısı.
"""
import argparse, sys
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from ortak_is import olcum_yaz

ap = argparse.ArgumentParser()
ap.add_argument("--calisma", default="ana")
a = ap.parse_args()
spark = SparkSession.builder.appName("akis-kontrol").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
yol = f"s3a://tablolar/satis_akis_{a.calisma}"
df = spark.read.format("delta").load(yol)
n = df.count()
tekil = df.select("siparis_id", "olay_zamani").distinct().count()
surum = spark.sql(f"DESCRIBE HISTORY delta.`{yol}`").count()
print(f"Delta {yol}: {n} satır · {tekil} tekil olay · {n - tekil} çift yazılmış · {surum} sürüm (commit)")
olcum_yaz("Z8", f"yeniden başlatma {a.calisma}: Delta'daki ham olay", n, "satır", 1,
          f"tekil {tekil} · çift yazılmış {n - tekil} · {surum} commit")
spark.stop()
