# -*- coding: utf-8 -*-
"""Adım 10 · Z7 — Delta tablosu: ikinci yazma, sürüm geçmişi, zaman yolculuğu ve yarıda kesme deneyi.

Önce is/toplu_is.py bir kez çalışmış olmalı (s3a://tablolar/satis tablosu ve s3a://islenmis/satis Parquet'i).

1) İkinci yazma + DESCRIBE HISTORY + versionAsOf:
   docker compose exec spark spark-submit is/delta_deney.py --islem ikinci-yazma | Out-File -Encoding utf8 kanit\\delta-history.txt

2) Yarıda kesme deneyi (atomik yazma) — iki hedef için ayrı ayrı:
   docker compose exec spark spark-submit is/delta_deney.py --islem hazirla              # iki hedefe de sağlam ilk sürüm
   docker compose exec spark spark-submit is/delta_deney.py --islem kes --hedef delta    # "YAZILIYOR" yazınca Ctrl+C
   docker compose exec spark spark-submit is/delta_deney.py --islem kontrol --hedef delta
   docker compose exec spark spark-submit is/delta_deney.py --islem kes --hedef parquet  # "YAZILIYOR" yazınca Ctrl+C
   docker compose exec spark spark-submit is/delta_deney.py --islem kontrol --hedef parquet
   Her adımın ekranının görüntüsünü alın (kanit/delta-kesme-*.png).
"""
import argparse, time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--islem", required=True, choices=["ikinci-yazma", "hazirla", "kes", "kontrol"])
ap.add_argument("--hedef", default="delta", choices=["delta", "parquet"])
ap.add_argument("--kat", type=int, default=12, help="kesme deneyinde verinin kaç katı yazılsın (yazma uzasın diye)")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"delta-{a.islem}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
TABLO = "s3a://tablolar/satis"
DENEY = {"delta": "s3a://tablolar/satis_deney", "parquet": "s3a://islenmis/satis_deney"}

def oku(hedef):
    return spark.read.format("delta").load(DENEY[hedef]) if hedef == "delta" else spark.read.parquet(DENEY[hedef])

if a.islem == "ikinci-yazma":
    print("== Başlangıç ==")
    spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation").show(truncate=False)
    tablo = spark.read.format("delta").load(TABLO)
    ilk_gun = tablo.agg(F.min("tarih")).first()[0]
    hatali = tablo.where((F.col("tarih") == ilk_gun) & (F.col("magaza_id") == 1))
    n_hatali = hatali.count()
    once = tablo.count()
    print(f"Senaryo: {ilk_gun} günü 1 numaralı mağazanın kasa verisi hatalı geldi → {n_hatali:,} satır siliniyor (DELETE).")
    spark.sql(f"DELETE FROM delta.`{TABLO}` WHERE tarih = DATE'{ilk_gun}' AND magaza_id = 1")
    print(f"Satır sayısı: önce {once:,} → sonra {spark.read.format('delta').load(TABLO).count():,}")
    print("\n== DESCRIBE HISTORY (silmeden sonra) ==")
    gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`")
    gecmis.select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)
    son = gecmis.agg(F.max("version")).first()[0]
    print("== Zaman yolculuğu: versionAsOf ==")
    for v in [son - 1, son]:
        eski = spark.read.format("delta").option("versionAsOf", v).load(TABLO)
        n = eski.where((F.col("tarih") == ilk_gun) & (F.col("magaza_id") == 1)).count()
        print(f"  sürüm {v}: toplam {eski.count():,} satır · silinen gün/mağaza için {n:,} satır")
    print("\nGeri almak isteseydik:  RESTORE TABLE delta.`...` TO VERSION AS OF", son - 1)
    print("(Bu deney tabloyu değiştirdi. Analizi tam veriyle yapmak için toplu_is.py'yi yeniden çalıştırın.)")

elif a.islem == "hazirla":
    kaynak = spark.read.format("delta").load(TABLO)
    kaynak.write.format("delta").mode("overwrite").save(DENEY["delta"])
    kaynak.write.mode("overwrite").parquet(DENEY["parquet"])
    for h in ["delta", "parquet"]:
        print(f"{h:7s} {DENEY[h]}  ·  {oku(h).count():,} satır (sağlam ilk hâl)")

elif a.islem == "kes":
    kaynak = spark.read.format("delta").load(TABLO)
    buyuk = kaynak
    for _ in range(a.kat - 1):
        buyuk = buyuk.unionByName(kaynak)
    print(f"Önce: {oku(a.hedef).count():,} satır")
    print(f"YAZILIYOR → {DENEY[a.hedef]} ({a.kat} kat veri, üzerine yazma). ŞİMDİ Ctrl+C ile kesin!", flush=True)
    t0 = time.time()
    if a.hedef == "delta":
        buyuk.write.format("delta").mode("overwrite").save(DENEY[a.hedef])
    else:
        buyuk.write.mode("overwrite").parquet(DENEY[a.hedef])
    print(f"Yazma {time.time()-t0:.0f} saniyede BİTTİ — kesmeye yetişemediniz. --kat değerini büyütüp tekrar deneyin.")

elif a.islem == "kontrol":
    yol = DENEY[a.hedef]
    jvm = spark.sparkContext._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(yol), spark.sparkContext._jsc.hadoopConfiguration())
    it = fs.listFiles(jvm.org.apache.hadoop.fs.Path(yol), True)
    veri = gecici = 0
    while it.hasNext():
        p = it.next().getPath().toString()
        if "_temporary" in p:
            gecici += 1
        elif p.endswith(".parquet"):
            veri += 1
    print(f"Klasör: {yol}  ·  Parquet dosyası: {veri}  ·  _temporary içinde yarım dosya: {gecici}")
    try:
        if a.hedef == "delta":
            spark.sql(f"DESCRIBE HISTORY delta.`{yol}`").select("version", "timestamp", "operation").show(truncate=False)
        print(f"Okunan satır sayısı: {oku(a.hedef).count():,}")
        print("Beklenen: Delta'da kesilen yazma hiç commit edilmediği için tablo ESKİ sürümüyle tam okunur."
              if a.hedef == "delta" else
              "Parquet'te 'overwrite' önce eski dosyaları siler; kesilen yazmadan sonra klasörde ne kaldığına bakın.")
    except Exception as e:
        print(f"OKUNAMADI: {type(e).__name__}: {str(e).splitlines()[0][:200]}")

spark.stop()
