# -*- coding: utf-8 -*-
"""AKIŞ HATTI · Şablon 2 (satış ve stok) · Grup B231210092
Kafka (satislar) → Spark Structured Streaming → MongoDB (servis deposu) + S3 (sayım, deneyler için)

Akış sorularımız (senaryo kartı: cevap en geç 30 saniyede):
  Soru A  Hangi ürünün stoğu kritik eşiğin altına düştü?
          stok = başlangıç stoğu + stok_girisi + iade − satış  (ürün bazında, akış başından beri)
          → MongoDB satis.stok_canli  (her 10 saniyede güncellenir, _id = urun_id ile üzerine yazılır)
  Soru B  Mağaza başına saatlik ciro
          1 saatlik sabit pencere, olay zamanına göre → MongoDB satis.ciro_saatlik (_id = mağaza|pencere)
  Sayım   1 dakikalık pencerede olay sayısı → s3a://islenmis/akis/satis/sayim/ (Parquet, append)
          Watermark deneyi ve yeniden başlatma deneyi bu çıktıyla ölçülür.

Teslim garantisi (Adım 11.6):
  • Kafka okuma: checkpoint (s3a://islenmis/_checkpoint/satis/<sorgu>/) → yeniden başlayınca kaldığı ofsetten → en az bir kez
  • Üreticinin iki kez gönderdiği olaylar: siparis_id ile ayıklanır (dropDuplicatesWithinWatermark)
  • MongoDB'ye yazma: _id ile "replace" (upsert) → aynı yığın iki kez yazılsa da sonuç değişmez (idempotent)
  • S3 sayım: Spark dosya çıktısı + checkpoint → her pencere tam bir kez
  ⇒ uçtan uca tam bir kez ETKİSİ (yeniden başlatma deneyiyle gösterin)

Çalıştırma (MongoDB açık olmalı: docker compose --profile servis up -d):
  docker compose exec spark spark-submit is/akis_is.py
  docker compose exec spark spark-submit is/akis_is.py --watermark "2 minutes" --sifirla     # watermark deneyi
  docker compose exec spark spark-submit is/akis_is.py --mongo kapali                        # MongoDB'siz, konsola yaz
Her mikro-yığının ilerlemesi kanit/akis-ilerleme.csv dosyasına eklenir (girdi, watermark yüzünden atılan, süre).
Sonuçları özetlemek için: docker compose exec araclar python analiz/akis_rapor.py --gonderilen <üreticinin yazdığı sayı>
"""
import argparse, csv, os, time
from datetime import datetime
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--watermark", default="10 minutes",
                help="geç olay en fazla ne kadar beklensin (kart: %%15'i en fazla 10 dk geç) · varsayılan 10 minutes")
ap.add_argument("--esik", type=int, default=50, help="kritik stok eşiği (Soru A)")
ap.add_argument("--tetik", default="10 seconds", help="mikro-yığın aralığı (kart: uyarı ≤ 30 s)")
ap.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"],
                help="ilk çalıştırmada Kafka'da nereden okunsun (checkpoint varsa checkpoint kazanır)")
ap.add_argument("--mongo", default="acik", choices=["acik", "kapali"], help="kapali: Soru A ve B konsola yazılır")
ap.add_argument("--sifirla", action="store_true", help="checkpoint'leri ve sayım çıktısını silip sıfırdan başla (yeni deney)")
ap.add_argument("--etiket", default="", help="kanit/akis-ilerleme.csv'de bu çalıştırmayı ayırt etmek için (ör. wm10-gec015)")
a = ap.parse_args()

KONU = "satislar"
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"
MONGO = "mongodb://mongo:27017"
CP = "s3a://islenmis/_checkpoint/satis/"
SAYIM = "s3a://islenmis/akis/satis/sayim/"
ILERLEME = "/kit/kanit/akis-ilerleme.csv"

spark = SparkSession.builder.appName("akis-satis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

if a.sifirla:
    jvm = spark.sparkContext._jvm
    for yol in [CP, SAYIM]:
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(yol), spark.sparkContext._jsc.hadoopConfiguration())
        fs.delete(jvm.org.apache.hadoop.fs.Path(yol), True)
    print("Checkpoint'ler ve sayım çıktısı silindi: yeni deney sıfırdan başlıyor.")

# ── 1. Kafka'dan oku ───────────────────────────────────────────────────────
# earliest: konudaki bütün olaylar (stok başından doğru hesaplansın). Checkpoint varsa bu ayar yok sayılır:
# iş yeniden başlayınca checkpoint'teki ofsetten devam eder (Adım 11.5).
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", a.baslangic)
       .option("failOnDataLoss", "false")
       .load())

olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.sha2(F.col("value").cast("string"), 256).alias("ozet"))
              .select("o.*", "ozet")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
              .where("olay_zamani IS NOT NULL")
              # Olay kimliği: siparis_id; kirli kayıtta siparis_id yoksa mesajın kendisinin özeti
              .withColumn("olay_id", F.coalesce(F.col("siparis_id"), F.col("ozet"))))

# Geç olay: watermark. Tekrar eden olay: aynı olay_id watermark süresi içinde ikinci kez gelirse atılır.
tekil = (olaylar.withWatermark("olay_zamani", a.watermark)
                .dropDuplicatesWithinWatermark(["olay_id"]))
# Stok ve ciro için zorunlu alanlar (kirli kayıtlar bu iki soruya katılmaz)
gecerli = tekil.where("urun_id IS NOT NULL AND adet IS NOT NULL AND tur IS NOT NULL")

# ── 2. Soru A: anlık stok ──────────────────────────────────────────────────
degisim = (gecerli.groupBy("urun_id")
           .agg(F.sum(F.when(F.col("tur") == "satis", -F.col("adet")).otherwise(F.col("adet"))).alias("degisim"),
                F.max("olay_zamani").alias("son_olay")))
baslangic = (spark.read.option("header", True).option("inferSchema", True)
             .csv("s3a://ham/satis_baslangic_stok.csv").cache())

def stok_yaz(df, yigin):
    sonuc = (df.join(F.broadcast(baslangic), "urun_id")
               .withColumn("stok", F.col("baslangic_stok") + F.col("degisim"))
               .withColumn("kritik", F.col("stok") < a.esik)
               .withColumn("guncellendi", F.current_timestamp())
               .withColumn("_id", F.col("urun_id")))
    if a.mongo == "kapali":
        print(f"--- Soru A · yığın {yigin} · kritik stoklu ürünler ---")
        sonuc.where("kritik").orderBy("stok").show(10, truncate=False)
        return
    (sonuc.write.format("mongodb").mode("append")
          .option("connection.uri", MONGO).option("database", "satis").option("collection", "stok_canli")
          .option("operationType", "replace").option("idFieldList", "_id").save())

# ── 3. Soru B: mağaza başına saatlik ciro ─────────────────────────────────
tutar = F.col("adet") * F.col("birim_fiyat")
ciro = (gecerli.where("tur IN ('satis', 'iade') AND birim_fiyat IS NOT NULL AND magaza_id IS NOT NULL")
        .groupBy(F.window("olay_zamani", "1 hour"), "magaza_id")
        .agg(F.round(F.sum(F.when(F.col("tur") == "satis", tutar).otherwise(-tutar)), 2).alias("net_ciro"),
             F.count("*").alias("islem_sayisi")))

def ciro_yaz(df, yigin):
    sonuc = (df.select(F.concat_ws("|", F.col("magaza_id").cast("string"),
                                   F.date_format("window.start", "yyyy-MM-dd'T'HH:mm")).alias("_id"),
                       "magaza_id", F.col("window.start").alias("pencere_bas"), F.col("window.end").alias("pencere_bit"),
                       "net_ciro", "islem_sayisi", F.current_timestamp().alias("guncellendi")))
    if a.mongo == "kapali":
        print(f"--- Soru B · yığın {yigin} · saatlik ciro ---")
        sonuc.orderBy(F.desc("pencere_bas"), F.desc("net_ciro")).show(10, truncate=False)
        return
    (sonuc.write.format("mongodb").mode("append")
          .option("connection.uri", MONGO).option("database", "satis").option("collection", "ciro_saatlik")
          .option("operationType", "replace").option("idFieldList", "_id").save())

# ── 4. Sayım: 1 dakikalık pencere, append → S3 ────────────────────────────
# append: bir pencere ancak watermark onu geçince (kapanınca) bir kez yazılır; watermark'tan geç gelen olay sayılmaz.
sayim = (tekil.groupBy(F.window("olay_zamani", "1 minute"))
         .agg(F.count("*").alias("olay_sayisi"))
         .select(F.col("window.start").alias("pencere_bas"), F.col("window.end").alias("pencere_bit"), "olay_sayisi"))

sorgular = [
    degisim.writeStream.queryName("stok").outputMode("update").foreachBatch(stok_yaz)
           .option("checkpointLocation", CP + "stok").trigger(processingTime=a.tetik).start(),
    ciro.writeStream.queryName("ciro").outputMode("update").foreachBatch(ciro_yaz)
        .option("checkpointLocation", CP + "ciro").trigger(processingTime=a.tetik).start(),
    sayim.writeStream.queryName("sayim").outputMode("append").format("parquet")
         .option("path", SAYIM).option("checkpointLocation", CP + "sayim").trigger(processingTime=a.tetik).start(),
]
print(f"Akış başladı · watermark {a.watermark} · tetik {a.tetik} · kritik eşik {a.esik} · MongoDB {a.mongo}")
print("Durdurmak için Ctrl+C. İlerleme: kanit/akis-ilerleme.csv")

# ── 5. İlerlemeyi kaydet (watermark deneyi için) ──────────────────────────
yeni = not os.path.exists(ILERLEME)
gorulen = set()
with open(ILERLEME, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["zaman", "etiket", "watermark", "sorgu", "yigin", "girdi_satir", "watermark_ile_atilan", "durum_satir", "sure_ms"])
    try:
        while any(q.isActive for q in sorgular):
            time.sleep(5)
            for q in sorgular:
                for p in q.recentProgress:
                    anahtar = (p["id"], p["batchId"])
                    if anahtar in gorulen:
                        continue
                    gorulen.add(anahtar)
                    ops = p.get("stateOperators", [])
                    atilan = sum(o.get("numRowsDroppedByWatermark", 0) for o in ops)
                    durum = sum(o.get("numRowsTotal", 0) for o in ops)
                    w.writerow([datetime.now().isoformat(timespec="seconds"), a.etiket, a.watermark, p["name"],
                                p["batchId"], p["numInputRows"], atilan, durum, p["durationMs"].get("triggerExecution", 0)])
                    if p["name"] == "sayim" and p["numInputRows"]:
                        print(f"  [sayim] yığın {p['batchId']}: {p['numInputRows']} olay · watermark yüzünden atılan {atilan}")
            f.flush()
    except KeyboardInterrupt:
        print("Durduruluyor…")
        for q in sorgular:
            q.stop()
spark.stop()
