# -*- coding: utf-8 -*-
"""Adım 10 · Z7 — Delta tablosu: ikinci yazma, DESCRIBE HISTORY, zaman yolculuğu, yarıda kesme deneyi.

  spark-submit is/delta_deney.py surum                 # 2. yazma + geçmiş + versionAsOf
  spark-submit is/delta_deney.py hazirla               # kesme deneyi için çıplak Parquet kopyası (s3a://islenmis/ciplak/)
  spark-submit is/delta_deney.py yaz --hedef delta     # UZUN bir overwrite yazması (yarıda kesilecek)
  spark-submit is/delta_deney.py yaz --hedef parquet
  spark-submit is/delta_deney.py kontrol --hedef delta|parquet --etiket once|sonra

Kesme deneyini baştan sona analiz/kesme_deneyi.sh çalıştırır (işi başlatır, N saniye sonra Ctrl+C gönderir).
"""
import argparse, sys
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F
from ortak_is import HAM, KANIT, KARANTINA, PARQUET, SEMA, TABLO, Sure, olcum_yaz, s3_dosyalar

ap = argparse.ArgumentParser()
ap.add_argument("adim", choices=["surum", "hazirla", "yaz", "kontrol"])
ap.add_argument("--hedef", choices=["delta", "parquet"], default="delta")
ap.add_argument("--etiket", default="")
ap.add_argument("--dosya", default="kesme-deneyi.txt", help="kontrol satırının ekleneceği kanit/ dosyası")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"delta-{a.adim}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
CIPLAK = "s3a://islenmis/ciplak/satis/"
HEDEF = TABLO if a.hedef == "delta" else CIPLAK


def oku(hedef):
    return spark.read.format("delta").load(TABLO) if hedef == "delta" else spark.read.parquet(CIPLAK)


if a.adim == "surum":
    once = spark.read.format("delta").load(TABLO).count()
    # 2. yazma = DÜZELTME: karantinadaki "tur" alanı eksik kayıtların bir kısmı kesin olarak onarılabilir.
    # Satış ve iade 1–5 adet, stok girişi 20–200 adettir (veri sözlüğü) → adet ≥ 20 ise tur = stok_girisi.
    # adet 1–5 olanlarda satış mı iade mi belirsizdir; onlar karantinada kalır.
    kar = spark.read.parquet(KARANTINA)
    onarilan = (kar.filter(F.col("tur").isNull() & (F.col("adet") >= 20)
                           & F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull()
                           & F.col("magaza_id").isNotNull() & F.col("urun_id").isNotNull()
                           & F.col("birim_fiyat").isNotNull())
                   .withColumn("tur", F.lit("stok_girisi")))
    n_onar = onarilan.count()
    hedef_sema = spark.read.format("delta").load(TABLO).columns
    onarilan.select(*hedef_sema).coalesce(1).write.format("delta").mode("append").save(TABLO)
    sonra = spark.read.format("delta").load(TABLO).count()
    son_surum = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").agg(F.max("version")).first()[0]
    olcum_yaz("Z7", "Delta 2. yazma: karantinadan onarılıp eklenen", n_onar, "kayıt", 1,
              f"sürüm {son_surum - 1}: {once:,} satır → sürüm {son_surum}: {sonra:,} satır")
    gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select(
        "version", "timestamp", "operation", "operationParameters", "operationMetrics")
    satirlar = gecmis.collect()
    with open(f"{KANIT}/delta-gecmis.txt", "w", encoding="utf-8") as f:
        f.write(f"DESCRIBE HISTORY delta.`{TABLO}`\n\n")
        for r in satirlar:
            m = r["operationMetrics"] or {}
            f.write(f"sürüm {r['version']} · {r['timestamp']} · {r['operation']} · "
                    f"parametre {dict(r['operationParameters'] or {})} · "
                    f"eklenen satır {m.get('numOutputRows', '-')} · eklenen dosya {m.get('numFiles', m.get('numAddedFiles', '-'))}\n")
        son = max(r["version"] for r in satirlar)
        for v in sorted({0, son}):
            n = spark.read.format("delta").option("versionAsOf", v).load(TABLO).count()
            f.write(f"\nversionAsOf {v}: {n:,} satır")
            olcum_yaz("Z7", f"zaman yolculuğu versionAsOf {v}", n, "satır", 1, "")
        stok_0 = spark.read.format("delta").option("versionAsOf", 0).load(TABLO).filter("tur='stok_girisi'").count()
        stok_s = spark.read.format("delta").load(TABLO).filter("tur='stok_girisi'").count()
        f.write(f"\nstok_girisi satırı: sürüm 0 → {stok_0:,} · son sürüm → {stok_s:,}\n")
    print(open(f"{KANIT}/delta-gecmis.txt", encoding="utf-8").read())

elif a.adim == "hazirla":
    spark.read.parquet(PARQUET).write.mode("overwrite").partitionBy("tarih").parquet(CIPLAK)
    print("çıplak Parquet kopyası hazır:", spark.read.parquet(CIPLAK).count())

elif a.adim == "yaz":
    # Bilerek uzun bir yazma: ham JSON'dan oku, yeniden bölümle, tablonun TAMAMINI üzerine yaz.
    df = (spark.read.schema(SEMA).json(HAM)
          .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
          .withColumn("tarih", F.to_date("olay_zamani"))
          .dropna().dropDuplicates(["siparis_id"])
          .withColumn("fiyat_duzeltildi", F.lit(False))
          .repartition(40))
    df = df.select(*oku(a.hedef).columns)
    print(f"YAZMA BAŞLADI → {HEDEF}", flush=True)
    w = df.write.mode("overwrite").partitionBy("tarih")
    (w.format("delta").save(TABLO) if a.hedef == "delta" else w.parquet(CIPLAK))
    print("YAZMA BİTTİ", flush=True)

elif a.adim == "kontrol":
    dosyalar = s3_dosyalar(spark, HEDEF)
    veri = [d for d in dosyalar if d[0].endswith(".parquet") and "/_delta_log/" not in d[0]]
    gecici = [d for d in dosyalar if "_temporary" in d[0]]
    try:
        n = oku(a.hedef).count()
        durum = f"{n:,} satır okundu"
    except Exception as e:                      # noqa: BLE001 — okunamıyorsa hatayı kaydet
        n = -1
        durum = "OKUNAMADI: " + str(e).splitlines()[0][:160]
    ek = ""
    if a.hedef == "delta":
        g = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "operation").orderBy("version").collect()
        ek = " · sürümler: " + ", ".join(f"{r['version']}:{r['operation']}" for r in g)
    satir = (f"[{a.etiket}] {a.hedef}: {durum} · veri dosyası {len(veri)} · _temporary dosyası {len(gecici)}{ek}")
    print(satir)
    with open(f"{KANIT}/{a.dosya}", "a", encoding="utf-8") as f:
        f.write(satir + "\n")
    olcum_yaz("Z7", f"kesme deneyi {a.hedef} [{a.etiket}]", n, "satır", 1, f"veri dosyası {len(veri)} · _temporary {len(gecici)}")

spark.stop()
