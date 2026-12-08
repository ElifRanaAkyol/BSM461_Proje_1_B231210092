# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Şablon 2 (satış ve stok) · Kafka → Spark Structured Streaming → MongoDB (+ Delta)

  docker compose exec spark spark-submit is/akis.py                       # varsayılanlar (watermark 10 dk, tetik 10 s)
  docker compose exec spark spark-submit is/akis.py --cikti s3            # ayrıca ham olaylar Delta'ya
  docker compose exec spark spark-submit is/akis.py --calisma wm05 --watermark "5 minutes" --konu satislar-wm05

İki akış sorusu (aynı işte iki ayrı sorgu):
  A1 (eşik):   Hangi ürünün stoğu kritik eşiğin (varsayılan 20 adet) altına düştü?
               başlangıç stoğu + Σ(stok_girisi + iade − satis), ürün başına durumlu toplam → Mongo `stok`, `uyarilar`
  A2 (eğilim): Mağaza başına 10 dakikalık ciro ve olay sayısı (sabit/tumbling pencere) → Mongo `ciro_10dk`

Kararlar (gerekçeleri raporun 8. bölümünde):
  • watermark 10 dk: senaryo kartı "olayların %15'i en fazla 10 dk geç" + "kayıp en fazla %1" → 10 dk'dan kısa
    watermark kayıp sınırını aşıyor (ölçüldü). Uyarı süresi (30 s) "update" çıktı kipi ve 10 s'lik tetikle
    karşılanır: pencere kapanmadan her tetiklemede ara sonuç Mongo'ya yazılır.
  • tekrar ayıklama: dropDuplicatesWithinWatermark(siparis_id, olay_zamani) — üretici aynı olayı iki kez gönderiyor.
    A1 (stok) yolunda watermark Kafka varış zamanına konur: geç olay stoktan ASLA düşmez; yalnızca A2 geç veriden etkilenir.
  • Mongo'ya yazma idempotent: belge kimliği (_id) = ürün / mağaza+pencere; aynı yığın iki kez işlenirse aynı belge
    aynı değerle yeniden yazılır (replace + upsert). Checkpoint + idempotent yazma = sonuçta tam bir kez.
"""
import argparse, json, sys, time
sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="satislar")
ap.add_argument("--calisma", default="ana", help="checkpoint ve Mongo veritabanı adı bu etiketle ayrılır")
ap.add_argument("--watermark", default="10 minutes")
ap.add_argument("--pencere", default="10 minutes")
ap.add_argument("--tetik", default="10 seconds")
ap.add_argument("--esik", type=int, default=20, help="kritik stok eşiği (adet)")
ap.add_argument("--tekrar-ayiklama-yok", action="store_true", help="deney: tekrar eden olayları ayıklama")
ap.add_argument("--cikti", default="mongo", choices=["mongo", "s3", "konsol"],
                help="mongo: yalnızca servis deposu · s3: ayrıca ham olaylar Delta'ya · konsol: geliştirme")
ap.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"])
ap.add_argument("--en-fazla-offset", type=int, default=0, help="tetikleme başına en fazla okunacak olay (0: sınırsız)")
a = ap.parse_args()

MONGO = "mongodb://mongo:27017"
VT = f"satis_{a.calisma}"
CP = f"s3a://islenmis/_checkpoint/akis/{a.calisma}"
SEMA = ("olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, "
        "birim_fiyat DOUBLE, tur STRING")

spark = SparkSession.builder.appName(f"akis-satis-{a.calisma}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "6")      # Kafka konusu 6 bölüm; durum deposu da 6 parça

baslangic_stok = F.broadcast(
    spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/satis_baslangic_stok.csv").cache())

# ── 1. Kafka'dan oku ───────────────────────────────────────────────────────
# earliest: iş İLK kez başladığında konudaki her şeyi okur (kayıp yok). Yeniden başlatmada bu ayar
# yok sayılır — Spark kaldığı ofseti checkpoint'ten okur.
okuyucu = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", a.konu)
           .option("startingOffsets", a.baslangic)
           .option("failOnDataLoss", "false"))
if a.en_fazla_offset:
    okuyucu = okuyucu.option("maxOffsetsPerTrigger", a.en_fazla_offset)
ham = okuyucu.load()

olay = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                   F.col("timestamp").alias("kafka_zamani"), "partition", "offset")
           .select("o.*", "kafka_zamani", "partition", "offset")
           .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))

gecerli = (F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull() & F.col("magaza_id").isNotNull()
           & F.col("urun_id").isNotNull() & F.col("adet").isNotNull() & F.col("tur").isNotNull())
# birim_fiyat boşsa satış cirosuna 0 katkı verir ama stok hesabına girer (stok için fiyat gerekmez)
temel = olay.filter(gecerli)
TEKRAR_ANAHTARI = ["siparis_id", "olay_zamani"]   # siparis_id tek başına yetmez: üretici her çalıştırmada 1'den sayar

# A1 (stok) yolu: geç gelen olay da stoğu değiştirir — olay zamanına göre ATILMAMALI.
# Tekrar ayıklama durumu yine de sınırlı kalsın diye watermark'ı KAFKA'YA VARIŞ zamanına koyuyoruz:
# bir olayın iki kopyası Kafka'ya milisaniyeler arayla düşer, 5 dk'lık varış penceresi yeter.
stok_akisi = temel.withWatermark("kafka_zamani", "5 minutes")
# A2 (pencereli ciro) yolu: olay zamanına göre pencere → olay zamanı watermark'ı (geç veri kararı burada)
ciro_akisi = temel.withWatermark("olay_zamani", a.watermark)
if not a.tekrar_ayiklama_yok:
    stok_akisi = stok_akisi.dropDuplicatesWithinWatermark(TEKRAR_ANAHTARI)
    ciro_akisi = ciro_akisi.dropDuplicatesWithinWatermark(TEKRAR_ANAHTARI)
temiz = stok_akisi          # ham olayların Delta'ya yazıldığı yol (kayıpsız)


def mongo_yaz(df, koleksiyon, mod="replace"):
    (df.write.format("mongodb").mode("append")
       .option("connection.uri", MONGO).option("database", VT).option("collection", koleksiyon)
       .option("operationType", mod).option("idFieldList", "_id").option("upsertDocument", "true")
       .save())


# ── 2. A1: stok durumu (durumlu toplam, pencere yok) ───────────────────────
degisim = stok_akisi.withColumn("deg", F.when(F.col("tur") == "satis", -F.col("adet")).otherwise(F.col("adet")))
stok_durum = degisim.groupBy("urun_id").agg(F.sum("deg").alias("net_degisim"),
                                            F.count("*").alias("olay_sayisi"),
                                            F.max("olay_zamani").alias("son_olay"),
                                            # kafka_zamani'yi kullanmak zorunlu: kullanılmazsa Spark 3.5.3 bu sütunu
                                            # budayıp dropDuplicatesWithinWatermark'ı "None.get" hatasıyla düşürüyor
                                            F.max("kafka_zamani").alias("son_varis"))


def stok_yigini(df, yigin_id):
    simdi = F.current_timestamp()
    d = (df.join(baslangic_stok, "urun_id", "left")
           .withColumn("stok", F.coalesce("baslangic_stok", F.lit(0)) + F.col("net_degisim"))
           .withColumn("kritik", F.col("stok") < a.esik)
           .withColumn("_id", F.col("urun_id"))
           .withColumn("guncelleme", simdi).withColumn("yigin", F.lit(yigin_id)))
    d.cache()
    mongo_yaz(d, "stok")
    # uyarı: ürün başına tek belge (aynı yığın tekrar işlense de aynı belge) — eşik altındaki son durum
    kritik = d.filter("kritik").select("_id", "urun_id", "stok", "son_olay", "guncelleme", "yigin")
    if kritik.take(1):
        mongo_yaz(kritik, "uyarilar")
    d.unpersist()


# ── 3. A2: mağaza başına 10 dk'lık ciro (sabit pencere + watermark) ────────
ciro = (ciro_akisi.groupBy(F.window("olay_zamani", a.pencere), "magaza_id")
             .agg(F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.coalesce("birim_fiyat", F.lit(0.0))))
                   .alias("ciro"),
                  F.sum(F.when(F.col("tur") == "satis", 1).otherwise(0)).alias("satis_sayisi"),
                  F.count("*").alias("olay_sayisi")))


def ciro_yigini(df, yigin_id):
    d = (df.withColumn("pencere_bas", F.col("window.start")).withColumn("pencere_bit", F.col("window.end"))
           .drop("window")
           .withColumn("_id", F.concat_ws("|", F.col("magaza_id").cast("string"),
                                          F.date_format("pencere_bas", "yyyy-MM-dd'T'HH:mm")))
           .withColumn("guncelleme", F.current_timestamp()).withColumn("yigin", F.lit(yigin_id)))
    mongo_yaz(d, "ciro_10dk")


# ── 4. Ölçüm: her yığında kaç olay geldi, kaçı kirliydi (ham akıştan) ──────
def metrik_yigini(df, yigin_id):
    r = df.agg(F.count("*").alias("gelen"),
               F.sum(F.when(gecerli, 0).otherwise(1)).alias("kirli"),
               F.min("kafka_zamani").alias("ilk"), F.max("kafka_zamani").alias("son")).first()
    if r["gelen"]:
        mongo_yaz(spark.createDataFrame([(int(yigin_id), int(r["gelen"]), int(r["kirli"] or 0), r["ilk"], r["son"])],
                                        "_id LONG, gelen LONG, kirli LONG, ilk TIMESTAMP, son TIMESTAMP"), "metrik")


sorgular = []
if a.cikti == "konsol":
    sorgular.append(stok_durum.writeStream.outputMode("update").format("console").option("truncate", False)
                    .trigger(processingTime=a.tetik).start())
    sorgular.append(ciro.writeStream.outputMode("update").format("console").option("truncate", False)
                    .trigger(processingTime=a.tetik).start())
else:
    sorgular.append(stok_durum.writeStream.queryName("A1_stok").outputMode("update").foreachBatch(stok_yigini)
                    .option("checkpointLocation", f"{CP}/stok").trigger(processingTime=a.tetik).start())
    sorgular.append(ciro.writeStream.queryName("A2_ciro").outputMode("update").foreachBatch(ciro_yigini)
                    .option("checkpointLocation", f"{CP}/ciro").trigger(processingTime=a.tetik).start())
    sorgular.append(olay.writeStream.queryName("metrik").outputMode("append").foreachBatch(metrik_yigini)
                    .option("checkpointLocation", f"{CP}/metrik").trigger(processingTime=a.tetik).start())
    if a.cikti == "s3":
        # Ham (temiz, tekrarı ayıklanmış) olaylar Delta tablosuna: Delta sink her yığını tek commit olarak yazar ve
        # yığın kimliğini tabloda saklar → yeniden başlatmada aynı yığın ikinci kez YAZILMAZ (tam bir kez).
        sorgular.append(temiz.drop("partition", "offset").writeStream.queryName("ham_delta")
                        .format("delta").outputMode("append")
                        .option("checkpointLocation", f"{CP}/ham_delta")
                        .trigger(processingTime=a.tetik).start(f"s3a://tablolar/satis_akis_{a.calisma}"))

print(f"▶ akış başladı · konu={a.konu} · watermark={a.watermark} · pencere={a.pencere} · tetik={a.tetik} · "
      f"Mongo={VT} · checkpoint={CP}", flush=True)

# İlerlemeyi (gecikme, yığın süresi, watermark) kanit/akis-ilerleme-<calisma>.jsonl dosyasına yaz
with open(f"/kit/kanit/akis-ilerleme-{a.calisma}.jsonl", "a", encoding="utf-8") as f:
    yazilan = {}
    try:
        while any(q.isActive for q in sorgular):
            time.sleep(10)
            for q in sorgular:
                p = q.lastProgress
                if p and yazilan.get(q.name) != p.get("batchId"):
                    yazilan[q.name] = p.get("batchId")
                    f.write(json.dumps({"sorgu": q.name, "yigin": p.get("batchId"), "zaman": p.get("timestamp"),
                                        "girdi": p.get("numInputRows"), "hiz_sn": p.get("processedRowsPerSecond"),
                                        "sure_ms": p.get("durationMs", {}).get("triggerExecution"),
                                        "watermark": p.get("eventTime", {}).get("watermark"),
                                        "gec_atilan": sum(s.get("numRowsDroppedByWatermark", 0)
                                                          for s in p.get("stateOperators", [])),
                                        "durum_satir": sum(s.get("numRowsTotal", 0)
                                                           for s in p.get("stateOperators", []))},
                                       ensure_ascii=False) + "\n")
            f.flush()
    except KeyboardInterrupt:
        print("durduruluyor…")
        for q in sorgular:
            q.stop()
