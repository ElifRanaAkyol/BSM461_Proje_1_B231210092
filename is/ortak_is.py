# -*- coding: utf-8 -*-
"""Spark işlerimizin ortak parçaları: şema, yollar, ölçüm kaydı, plan çıktısı.

Bütün ölçümler kanit/olcumler.csv dosyasına EKLENİR (bir satır = bir ölçüm).
Sütunlar: zaman, bilesen, olcum, deger, birim, tekrar, aciklama
"""
import csv, os, time
from datetime import datetime, timezone

from pyspark.sql import types as T

KIT = "/kit"
KANIT = f"{KIT}/kanit"
OLCUM_CSV = f"{KANIT}/olcumler.csv"

GRUP = os.environ.get("GRUP", "B231210092")
SABLON = "satis"

HAM = "s3a://ham/satis/"
BOYUT = "s3a://ham/boyut/satis/"
STOK_CSV = "s3a://ham/satis_baslangic_stok.csv"
PARQUET = "s3a://islenmis/satis/"
KARANTINA = "s3a://islenmis/karantina/satis/"
OZET = "s3a://islenmis/ozet/satis/"
TABLO = "s3a://tablolar/satis"

# H2: şemayı elle veriyoruz — çıkarım (inferSchema) bütün JSON'u bir kez fazladan okur.
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.IntegerType()),
    T.StructField("urun_id", T.IntegerType()),
    T.StructField("adet", T.IntegerType()),
    T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType()),
])
ZORUNLU = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]


def olcum_yaz(bilesen, olcum, deger, birim, tekrar=1, aciklama=""):
    # Kırılma deneyleri sırasında alınan ölçümler etiketlenir (kanit/.olcum_notu dosyası varsa),
    # böylece normal koşuların ölçümleriyle karışmaz.
    not_yolu = f"{KANIT}/.olcum_notu"
    if os.path.exists(not_yolu):
        aciklama = f"[{open(not_yolu, encoding='utf-8').read().strip()}] {aciklama}"
    yeni = not os.path.exists(OLCUM_CSV)
    os.makedirs(KANIT, exist_ok=True)
    with open(OLCUM_CSV, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["zaman", "bilesen", "olcum", "deger", "birim", "tekrar", "aciklama"])
        w.writerow([datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"), bilesen, olcum,
                    deger if not isinstance(deger, float) else round(deger, 4), birim, tekrar, aciklama])
    print(f"  📏 {bilesen} · {olcum} = {deger} {birim}  ({aciklama})")


def plan_metni(df, mod="formatted"):
    """explain() çıktısını metin olarak döndürür (dosyaya yazmak için)."""
    jvm = df.sparkSession.sparkContext._jvm
    return jvm.org.apache.spark.sql.api.python.PythonSQLUtils.explainString(df._jdf.queryExecution(), mod)


class Sure:
    def __enter__(self):
        self.t0 = time.perf_counter()
        return self

    def __exit__(self, *a):
        self.s = time.perf_counter() - self.t0


def s3_dosyalar(spark, yol):
    """S3A üzerindeki bir klasörün bütün dosyaları: [(yol, bayt)] — Hadoop FileSystem ile listeler."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(conf)
    if not fs.exists(p):
        return []
    it = fs.listFiles(p, True)
    sonuc = []
    while it.hasNext():
        d = it.next()
        sonuc.append((d.getPath().toString(), d.getLen()))
    return sonuc
