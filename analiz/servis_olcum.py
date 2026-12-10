# -*- coding: utf-8 -*-
"""Adım 9 · Z6 — servis deposu erişim desenlerinin gecikmesini ölçer (p50 / p99), dizinli ve dizinsiz.

  docker compose exec araclar python analiz/servis_olcum.py [--n 1000] [--akis-vt satis_ana]

Erişim desenleri (senaryo kartı: servis sorgusu p99 ≤ 200 ms):
  E1  ürün kartı: bir ürünün 14 günlük özeti           find_one(_id)                       (çok sık: her ürün sayfası)
  E2  mağaza paneli: bir mağazanın son 24 saatlik
      10 dk'lık cirosu                                 find(magaza_id, pencere_bas ≥ t)    (her 30 s, 20 mağaza)
  E3  en çok satan 10 ürün                             find().sort(satilan_adet).limit(10)  (pano, dakikada bir)
  E4  kritik stoktaki ürünler (akış sonucu)            find(kritik=true)                   (pano, her 30 s)
E2 ve E3 önce dizinsiz, sonra dizinle ölçülür; dizin kararının ölçümü budur.
"""
import argparse, csv, os, random, statistics, time
from datetime import datetime, timedelta, timezone
from pymongo import ASCENDING, DESCENDING, MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=1000)
ap.add_argument("--akis-vt", default="satis_ana")
a = ap.parse_args()

istemci = MongoClient(os.environ.get("MONGO_ADRES", "mongodb://mongo:27017"))
vt = istemci["satis_servis"]
akis = istemci[a.akis_vt]
r = random.Random(461)
son_pencere = vt.ciro_10dk.find_one(sort=[("pencere_bas", DESCENDING)])["pencere_bas"]
satirlar = []


def olc(ad, fn, n=a.n, aciklama=""):
    fn()  # ısınma
    sureler = []
    for _ in range(n):
        t0 = time.perf_counter()
        fn()
        sureler.append((time.perf_counter() - t0) * 1000)
    sureler.sort()
    p50, p99 = statistics.median(sureler), sureler[int(0.99 * len(sureler)) - 1]
    satirlar.append({"desen": ad, "n": n, "p50_ms": round(p50, 2), "p99_ms": round(p99, 2),
                     "max_ms": round(sureler[-1], 2), "aciklama": aciklama})
    print(f"{ad:55s} p50 {p50:7.2f} ms · p99 {p99:7.2f} ms · n={n}")


def e2():
    m = r.randint(1, 20)
    return list(vt.ciro_10dk.find({"magaza_id": m, "pencere_bas": {"$gte": son_pencere - timedelta(hours=24)}},
                                  {"ciro": 1, "pencere_bas": 1}).sort("pencere_bas", ASCENDING))


def e3():
    return list(vt.urun_ozet.find({}, {"satilan_adet": 1}).sort("satilan_adet", DESCENDING).limit(10))


for kol in ("ciro_10dk", "urun_ozet"):
    for ad in list(vt[kol].index_information()):
        if ad != "_id_":
            vt[kol].drop_index(ad)

olc("E1 ürün özeti · _id ile", lambda: vt.urun_ozet.find_one({"_id": r.randint(1, 500)}), aciklama="_id dizini")
olc("E2 mağaza son 24 saat · DİZİNSİZ", e2, n=200, aciklama=f"{vt.ciro_10dk.estimated_document_count()} belge tam tarama")
vt.ciro_10dk.create_index([("magaza_id", ASCENDING), ("pencere_bas", ASCENDING)])
olc("E2 mağaza son 24 saat · dizin (magaza_id, pencere_bas)", e2, aciklama="bileşik dizin")
olc("E3 en çok satan 10 · DİZİNSİZ", e3, aciklama="500 belgede bellekte sıralama")
vt.urun_ozet.create_index([("satilan_adet", DESCENDING)])
olc("E3 en çok satan 10 · dizin (satilan_adet)", e3, aciklama="dizin üzerinden ilk 10")
if akis.stok.estimated_document_count():
    akis.stok.create_index([("kritik", ASCENDING)])
    olc("E4 kritik stok listesi (akış sonucu)", lambda: list(akis.stok.find({"kritik": True}, {"stok": 1})),
        aciklama=f"{a.akis_vt}.stok")

plan = vt.ciro_10dk.find({"magaza_id": 4, "pencere_bas": {"$gte": son_pencere - timedelta(hours=24)}}).explain()
kazanan = plan["queryPlanner"]["winningPlan"]
with open("/kit/kanit/mongo-explain-E2.txt", "w", encoding="utf-8") as f:
    f.write(f"E2 sorgu planı (dizinle) — executionStats yok, kazanan plan:\n{kazanan}\n")

with open("/kit/analiz/cikti/servis_gecikme.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(satirlar[0]))
    w.writeheader()
    w.writerows(satirlar)
with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    z = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    for s in satirlar:
        w.writerow([z, "Z6", f"servis p99 · {s['desen']}", s["p99_ms"], "ms", s["n"],
                    f"p50 {s['p50_ms']} ms · max {s['max_ms']} ms · {s['aciklama']}"])
