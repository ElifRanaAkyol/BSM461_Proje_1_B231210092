# -*- coding: utf-8 -*-
"""Adım 6 · Z2/Z4 — JSON ile Parquet'i ve üç sıkıştırma kodekini karşılaştırır.

Çalıştırma (araclar kapsayıcısında, toplu veri üretildikten sonra):
  docker compose exec araclar python analiz/bicim_olcum.py --kim Sude | Out-File -Encoding utf8 kanit\\bicim-olcum.txt

Ne yapar?
  1. s3://ham/satis/ altındaki JSON dosyalarının sayısını ve toplam boyutunu ölçer.
  2. Aynı veriyi snappy, zstd ve gzip kodekleriyle Parquet olarak s3://islenmis/satis_bicim/<kodek>/ altına yazar.
  3. Her biçimin dosya sayısını ve toplam boyutunu ölçer.
  4. Aynı sorguyu ("tür başına ciro") her biçimde --tekrar kez çalıştırıp ortalama süreyi ölçer.
  5. Sonunda kanit/olcumler.csv'ye eklenecek satırları basar.
"""
import argparse, statistics, sys, time
sys.path.insert(0, "/kit/araclar")
import duckdb
from ortak import s3

ap = argparse.ArgumentParser()
ap.add_argument("--kim", default="?", help="ölçümü yapan kişinin adı (olcumler.csv için)")
ap.add_argument("--tekrar", type=int, default=3, help="her sorgu kaç kez çalıştırılsın")
a = ap.parse_args()

c = duckdb.connect()
c.execute("""LOAD httpfs;
SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1';""")

istemci = s3()

def klasor(kova, onek):
    """Bir S3 önekindeki dosya sayısı ve toplam bayt."""
    n = b = 0
    for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
        for o in sayfa.get("Contents", []):
            n += 1; b += o["Size"]
    return n, b

def sil(kova, onek):
    anahtarlar = [o["Key"] for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek)
                  for o in sayfa.get("Contents", [])]
    for k in range(0, len(anahtarlar), 1000):
        istemci.delete_objects(Bucket="islenmis", Delete={"Objects": [{"Key": x} for x in anahtarlar[k:k + 1000]]})

SORGU = """SELECT tur, count(*) AS olay, round(sum(adet * birim_fiyat), 2) AS tutar
           FROM {kaynak} WHERE tur IS NOT NULL GROUP BY tur ORDER BY tutar DESC"""
JSON_KAYNAK = "read_json_auto('s3://ham/satis/*/*.jsonl', union_by_name=true)"

def sure_olc(kaynak):
    sureler = []
    for _ in range(a.tekrar):
        t0 = time.perf_counter()
        sonuc = c.sql(SORGU.format(kaynak=kaynak)).fetchall()
        sureler.append(time.perf_counter() - t0)
    return statistics.mean(sureler), sureler, sonuc

satirlar = []          # olcumler.csv satırları
def kaydet(olcum, deger, birim, kac, notu):
    satirlar.append(f"6,{a.kim},{olcum},{deger},{birim},{kac},{notu}")

print("== 1. Ham JSON ==")
n_json, b_json = klasor("ham", "satis/tarih=")
print(f"dosya: {n_json}   toplam: {b_json/1e6:.1f} MB   ortalama dosya: {b_json/max(n_json,1)/1e6:.1f} MB")
kaydet("JSON toplam boyut", round(b_json / 1e6, 1), "MB", 1, f"{n_json} dosya")
kaydet("JSON ortalama dosya boyutu", round(b_json / max(n_json, 1) / 1e6, 1), "MB", 1, "s3://ham/satis/tarih=…")

ort, ss, sonuc_json = sure_olc(JSON_KAYNAK)
print(f"JSON sorgu süresi: ortalama {ort:.2f} s   ({', '.join(f'{s:.2f}' for s in ss)})")
kaydet("sorgu süresi JSON (tür başına ciro)", round(ort, 2), "s", a.tekrar, "DuckDB · read_json_auto")

print("\n== 2. Parquet · üç kodek ==")
for kodek in ["snappy", "zstd", "gzip"]:
    onek = f"satis_bicim/{kodek}/"
    sil("islenmis", onek)
    t0 = time.perf_counter()
    c.execute(f"""COPY (SELECT * FROM {JSON_KAYNAK})
                  TO 's3://islenmis/{onek}veri.parquet' (FORMAT parquet, COMPRESSION {kodek}, ROW_GROUP_SIZE 1000000)""")
    yazma = time.perf_counter() - t0
    n, b = klasor("islenmis", onek)
    ort, ss, sonuc = sure_olc(f"read_parquet('s3://islenmis/{onek}*.parquet')")
    ayni = "aynı" if all(x[0] == y[0] and x[1] == y[1] and abs(x[2] - y[2]) <= 1e-6 * abs(y[2]) + 1
                         for x, y in zip(sonuc, sonuc_json)) else "FARKLI!"
    print(f"{kodek:7s}  dosya: {n}  boyut: {b/1e6:7.1f} MB  (JSON'un %{100*b/b_json:.1f}'i)  "
          f"yazma: {yazma:.1f} s  sorgu: ortalama {ort:.3f} s  ({', '.join(f'{s:.3f}' for s in ss)})  sonuç JSON ile {ayni}")
    kaydet(f"Parquet {kodek} boyut", round(b / 1e6, 1), "MB", 1, f"JSON'un %{100*b/b_json:.1f}'i")
    kaydet(f"sorgu süresi Parquet {kodek}", round(ort, 3), "s", a.tekrar, "aynı sorgu · DuckDB")

print("\n== 3. Sonuç (sorgunun kendisi) ==")
for r in sonuc_json:
    print(f"  {r[0]:12s} {r[1]:>10,} olay   {r[2]:>16,.2f} TL")

print("\n== kanit/olcumler.csv'ye eklenecek satırlar ==")
print("\n".join(satirlar))
