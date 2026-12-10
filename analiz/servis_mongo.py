# -*- coding: utf-8 -*-
"""Adım 9 · Z6 — toplu sonuçları MongoDB'ye yükler, erişim desenlerini ölçer (indekssiz ↔ indeksli).

Önce:  docker compose --profile servis up -d        (MongoDB)
       docker compose exec spark spark-submit is/toplu_is.py --kim Sude   (s3://islenmis/satis_sonuc/ dolar)
Sonra: docker compose exec araclar python analiz/servis_mongo.py --kim Sude | Out-File -Encoding utf8 kanit\\servis-mongo.txt

Koleksiyonlar (veri modeli: her soru tek koleksiyondan, tek belge ya da tek aralık okumayla cevaplanır → gömme yok, join yok):
  stok          {_id: urun_id, baslangic_stok, degisim, stok}                       ← akış işi de buraya yazar
  satis_gunluk  {_id: "m-u-tarih", magaza_id, urun_id, tarih, satilan_adet, iade_adet, giris_adet}
  ciro_gunluk   {_id: "m-tarih", magaza_id, sehir, tarih, net_ciro, iade_orani}

Erişim desenleri (senaryo kartı: servis sorgusu p99 ≤ 200 ms):
  E1  Bir ürünün anlık stoğu                         anahtar: urun_id                 → _id ile tek belge
  E2  Stoğu eşiğin altındaki ürünler                 anahtar: stok aralığı            → indeks {stok: 1}
  E3  Bir mağazada bir ürünün son 7 günlük satışı    anahtar: magaza_id + urun_id     → indeks {magaza_id, urun_id, tarih}
  E4  Bir mağazanın son 14 günlük cirosu             anahtar: magaza_id               → indeks {magaza_id, tarih}
Her desen önce İNDEKSSİZ, sonra İNDEKSLİ --sorgu kez çalıştırılır; p50/p99 ve explain() (COLLSCAN ↔ IXSCAN) yazılır.
"""
import argparse, io, random, statistics, sys, time
sys.path.insert(0, "/kit/araclar")
import pyarrow.parquet as pq
from pymongo import MongoClient, ASCENDING, DESCENDING
from ortak import MONGO_ADRES, s3

ap = argparse.ArgumentParser()
ap.add_argument("--kim", default="?")
ap.add_argument("--sorgu", type=int, default=1000, help="her desen kaç kez sorgulansın")
ap.add_argument("--esik", type=int, default=None, help="kritik stok eşiği (E2); verilmezse stoğu en düşük %10'luk dilimin sınırı")
a = ap.parse_args()

istemci = s3()
def parquet_oku(onek):
    """s3://islenmis/satis_sonuc/<onek>/ altındaki Parquet dosyalarını okuyup sözlük listesi döndürür."""
    satirlar = []
    for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket="islenmis", Prefix=f"satis_sonuc/{onek}/"):
        for o in sayfa.get("Contents", []):
            if o["Key"].endswith(".parquet"):
                govde = istemci.get_object(Bucket="islenmis", Key=o["Key"])["Body"].read()
                satirlar += pq.read_table(io.BytesIO(govde)).to_pylist()
    return satirlar

db = MongoClient(MONGO_ADRES)["satis"]
olcumler = []
def kaydet(olcum, deger, birim, kac, notu):
    olcumler.append(f"9,{a.kim},{olcum},{deger},{birim},{kac},{notu}")

from decimal import Decimal
from datetime import date as _date
def sayi(x):
    """Parquet'ten gelen Decimal → float, tarih → 'YYYY-AA-GG' (MongoDB ikisini de doğrudan saklamaz)."""
    if isinstance(x, Decimal):
        return float(x)
    if isinstance(x, _date):
        return x.isoformat()
    return x

# ── 1. Yükle ──────────────────────────────────────────────────────────────
t0 = time.time()
for ad in ["stok", "satis_gunluk", "ciro_gunluk"]:
    db[ad].drop()
stok = [{"_id": r["urun_id"], **{k: sayi(v) for k, v in r.items()}} for r in parquet_oku("stok_son")]
gunluk = [{"_id": f'{r["magaza_id"]}-{r["urun_id"]}-{r["tarih"]}', **{k: sayi(v) for k, v in r.items()}}
          for r in parquet_oku("magaza_urun_gun")]
ciro = [{"_id": f'{r["magaza_id"]}-{r["tarih"]}', **{k: sayi(v) for k, v in r.items()}}
        for r in parquet_oku("gunluk_magaza")]
db.stok.insert_many(stok); db.satis_gunluk.insert_many(gunluk); db.ciro_gunluk.insert_many(ciro)
print(f"Yüklendi ({time.time()-t0:.1f} s): stok {len(stok):,} · satis_gunluk {len(gunluk):,} · ciro_gunluk {len(ciro):,} belge")
kaydet("MongoDB satis_gunluk belge sayısı", len(gunluk), "belge", 1, "mağaza×ürün×gün")

if a.esik is None:
    stoklar = sorted(x["stok"] for x in stok)
    a.esik = int(stoklar[len(stoklar) // 10])
    print(f"Kritik stok eşiği (en düşük %10): {a.esik} adet  · en düşük stok {stoklar[0]} · ortanca {stoklar[len(stoklar)//2]}")
son_gun = max(g["tarih"] for g in gunluk)
from datetime import date, timedelta
yedi_gun_once = str(date.fromisoformat(son_gun) - timedelta(days=6))
magazalar = sorted({g["magaza_id"] for g in gunluk})
r = random.Random(92)

DESENLER = {
    "E1 ürün stoğu": lambda: db.stok.find_one({"_id": r.randint(1, 500)}),
    "E2 kritik stoklu ürünler": lambda: list(db.stok.find({"stok": {"$lt": a.esik}}).sort("stok", 1)),
    "E3 mağaza×ürün son 7 gün": lambda: list(db.satis_gunluk.find(
        {"magaza_id": r.choice(magazalar), "urun_id": r.randint(1, 500), "tarih": {"$gte": yedi_gun_once}}).sort("tarih", -1)),
    "E4 mağaza son 14 gün ciro": lambda: list(db.ciro_gunluk.find({"magaza_id": r.choice(magazalar)}).sort("tarih", -1)),
}
FILTRE = {   # explain için tek bir örnek sorgu
    "E2 kritik stoklu ürünler": (db.stok, {"stok": {"$lt": a.esik}}),
    "E3 mağaza×ürün son 7 gün": (db.satis_gunluk, {"magaza_id": magazalar[0], "urun_id": 1, "tarih": {"$gte": yedi_gun_once}}),
    "E4 mağaza son 14 gün ciro": (db.ciro_gunluk, {"magaza_id": magazalar[0]}),
}

def plan(koleksiyon, filtre):
    e = koleksiyon.find(filtre).explain()
    p = e["queryPlanner"]["winningPlan"]
    asamalar = []
    while p:
        asamalar.append(p.get("stage"))
        p = p.get("inputStage")
    return " ← ".join(asamalar), e["executionStats"]["totalDocsExamined"] if "executionStats" in e else "?"

def olc(etiket):
    print(f"\n== {etiket} ==")
    for ad, f in DESENLER.items():
        sureler = []
        for _ in range(a.sorgu):
            t = time.perf_counter(); f(); sureler.append((time.perf_counter() - t) * 1000)
        sureler.sort()
        p50, p99 = sureler[len(sureler) // 2], sureler[int(len(sureler) * 0.99) - 1]
        ek = ""
        if ad in FILTRE:
            k, flt = FILTRE[ad]
            asama, _ = plan(k, flt)
            ek = f" · plan: {asama}"
        print(f"  {ad:28s} p50 {p50:6.2f} ms · p99 {p99:6.2f} ms{ek}")
        kaydet(f"{ad} p99 · {etiket}", round(p99, 2), "ms", a.sorgu, f"p50 {p50:.2f} ms")

olc("indekssiz")
db.stok.create_index([("stok", ASCENDING)])
db.satis_gunluk.create_index([("magaza_id", ASCENDING), ("urun_id", ASCENDING), ("tarih", DESCENDING)])
db.ciro_gunluk.create_index([("magaza_id", ASCENDING), ("tarih", DESCENDING)])
olc("indeksli")

# explain ayrıntısı: kaç belge incelendi?
print("\n== explain: incelenen belge sayısı (E3) ==")
k, flt = FILTRE["E3 mağaza×ürün son 7 gün"]
st = db.command("explain", {"find": k.name, "filter": flt}, verbosity="executionStats")["executionStats"]
print(f"  indeksli: {st['totalDocsExamined']} belge incelendi · {st['nReturned']} belge döndü")
st2 = db.command("explain", {"find": k.name, "filter": flt, "hint": {"$natural": 1}}, verbosity="executionStats")["executionStats"]
print(f"  indekssiz (zorla COLLSCAN): {st2['totalDocsExamined']:,} belge incelendi · {st2['nReturned']} belge döndü")
kaydet("E3 incelenen belge · indeksli", st["totalDocsExamined"], "belge", 1, "explain executionStats")
kaydet("E3 incelenen belge · indekssiz", st2["totalDocsExamined"], "belge", 1, "COLLSCAN")

print(f"\nKritik stok eşiği {a.esik} altındaki ürünler: {db.stok.count_documents({'stok': {'$lt': a.esik}})}")
print("\n== kanit/olcumler.csv'ye eklenecek satırlar ==")
print("\n".join(olcumler))
