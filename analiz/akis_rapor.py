# -*- coding: utf-8 -*-
"""Adım 11.4–11.5 — akış deneylerini özetler: kaç olay geldi, kaçı watermark yüzünden atıldı, kaçı sayıldı.

  docker compose exec araclar python analiz/akis_rapor.py --gonderilen 15000 --etiket wm10-gec015 --kim Rana

--gonderilen: üreticinin en sonda yazdığı "✓ toplam N olay" sayısı (tekrarlar hariç)
Kaynaklar: kanit/akis-ilerleme.csv (akis_is.py yazar) ve s3://islenmis/akis/satis/sayim/ (Parquet)
"""
import argparse, csv, io, sys
sys.path.insert(0, "/kit/araclar")
import pyarrow.parquet as pq
from ortak import s3

ap = argparse.ArgumentParser()
ap.add_argument("--gonderilen", type=int, required=True)
ap.add_argument("--etiket", default="", help="akis_is.py'ye verdiğiniz --etiket (boşsa hepsi)")
ap.add_argument("--kim", default="?")
a = ap.parse_args()

girdi = atilan = 0
with open("/kit/kanit/akis-ilerleme.csv", encoding="utf-8") as f:
    for r in csv.DictReader(f):
        if r["sorgu"] == "sayim" and (not a.etiket or r["etiket"] == a.etiket):
            girdi += int(r["girdi_satir"]); atilan += int(r["watermark_ile_atilan"])

istemci = s3()
pencere, sayilan = {}, 0
for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket="islenmis", Prefix="akis/satis/sayim/"):
    for o in sayfa.get("Contents", []):
        if o["Key"].endswith(".parquet"):
            for r in pq.read_table(io.BytesIO(istemci.get_object(Bucket="islenmis", Key=o["Key"])["Body"].read())).to_pylist():
                pencere[r["pencere_bas"]] = pencere.get(r["pencere_bas"], 0) + 1
                sayilan += r["olay_sayisi"]
iki_kez = sum(1 for v in pencere.values() if v > 1)

print(f"Üreticinin gönderdiği (tekrarlar hariç) : {a.gonderilen:,}")
print(f"Kafka'dan okunan (tekrarlar dahil)      : {girdi:,}")
print(f"Watermark yüzünden atılan (geç olay)    : {atilan:,}  → gönderilenin %{100*atilan/max(a.gonderilen,1):.2f}'i")
print(f"Kapanmış pencerelerde sayılan           : {sayilan:,}  ({len(pencere)} pencere)")
print(f"İki kez yazılmış pencere                : {iki_kez}   (yeniden başlatma deneyinde 0 olmalı)")
print("Not: son ~watermark süresindeki pencereler henüz kapanmadığı için sayılan < gönderilen olabilir;")
print("     üretici durduktan sonra yeni olay gelmezse watermark ilerlemez ve o pencereler yazılmaz.")
e = a.etiket or "hepsi"
print("\n== kanit/olcumler.csv'ye eklenecek satırlar ==")
print(f"11,{a.kim},gönderilen olay · {e},{a.gonderilen},olay,1,üretici çıktısı")
print(f"11,{a.kim},Kafka'dan okunan · {e},{girdi},olay,1,tekrarlar dahil")
print(f"11,{a.kim},watermark ile atılan · {e},{atilan},olay,1,%{100*atilan/max(a.gonderilen,1):.2f}")
print(f"11,{a.kim},sayılan olay · {e},{sayilan},olay,1,{len(pencere)} kapanmış pencere")
