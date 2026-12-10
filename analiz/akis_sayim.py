# -*- coding: utf-8 -*-
"""Akış deneylerinin sayımı — üreticinin "gönderilen" sayısını Mongo'daki sonuçla karşılaştırır.

  docker compose exec araclar python analiz/akis_sayim.py --calisma wm30-gec05 --uretici-log kanit/akis-wm30-gec05-uretici.log

Yazdıkları (kanit/olcumler.csv):
  gönderilen (üretici, tekrarsız) · Kafka'dan gelen mesaj (tekrarlar dahil) · kirli · A2'de sayılan olay
  · A2'ye girmeyen (geç kalıp atılan) oran · A1 (stok) yolunda sayılan olay · Spark'ın "watermark'la atılan" sayacı
"""
import argparse, csv, json, os, re
from datetime import datetime, timezone
from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--calisma", required=True)
ap.add_argument("--uretici-log", required=True)
ap.add_argument("--aciklama", default="")
a = ap.parse_args()

metin = open(a.uretici_log, encoding="utf-8").read()
gonderilen = int(re.findall(r"toplam ([\d.]+) olay", metin)[-1].replace(".", ""))
vt = MongoClient(os.environ.get("MONGO_ADRES", "mongodb://mongo:27017"))[f"satis_{a.calisma}"]


def topla(kol, alan):
    r = list(vt[kol].aggregate([{"$group": {"_id": None, "t": {"$sum": f"${alan}"}}}]))
    return r[0]["t"] if r else 0


gelen = topla("metrik", "gelen")
kirli = topla("metrik", "kirli")
a2 = topla("ciro_10dk", "olay_sayisi")
a1 = topla("stok", "olay_sayisi")
beklenen = gonderilen - kirli             # sayılması gereken temiz olay
a2_kayip = beklenen - a2
a1_kayip = beklenen - a1
kritik = vt["uyarilar"].count_documents({})

dusen = 0
yol = f"/kit/kanit/akis-ilerleme-{a.calisma}.jsonl"
if os.path.exists(yol):
    son = {}
    for s in open(yol, encoding="utf-8"):
        d = json.loads(s)
        son[(d["sorgu"], d["yigin"])] = d.get("gec_atilan", 0) or 0
    dusen = sum(v for (q, _), v in son.items() if q == "A2_ciro")

sonuc = {"calisma": a.calisma, "gonderilen": gonderilen, "kafka_gelen": gelen, "tekrar_mesaj": gelen - gonderilen,
         "kirli": kirli, "beklenen_temiz": beklenen, "A2_sayilan": a2, "A2_girmeyen": a2_kayip,
         "A2_girmeyen_yuzde": round(100 * a2_kayip / beklenen, 3) if beklenen else None,
         "A1_sayilan": a1, "A1_girmeyen": a1_kayip, "spark_watermark_atilan": dusen, "kritik_urun": kritik,
         "aciklama": a.aciklama}
print(json.dumps(sonuc, ensure_ascii=False, indent=1))

yol = "/kit/analiz/cikti/akis_deneyleri.csv"
yeni = not os.path.exists(yol)
with open(yol, "a", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(sonuc))
    if yeni:
        w.writeheader()
    w.writerow(sonuc)

olcum = "/kit/kanit/olcumler.csv"
with open(olcum, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    z = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    w.writerow([z, "Z8", f"akış {a.calisma}: A2'ye girmeyen (geç atılan)", sonuc["A2_girmeyen_yuzde"], "%", 1,
                f"gönderilen {gonderilen} · kirli {kirli} · A2 sayılan {a2} · girmeyen {a2_kayip} · "
                f"Spark sayacı {dusen} · {a.aciklama}"])
    w.writerow([z, "Z8", f"akış {a.calisma}: A1 (stok) yoluna girmeyen", a1_kayip, "olay", 1,
                f"A1 sayılan {a1} / beklenen {beklenen}"])
    w.writerow([z, "Z8", f"akış {a.calisma}: Kafka'daki tekrar mesaj", gelen - gonderilen, "mesaj", 1,
                f"Kafka'dan gelen {gelen} − gönderilen {gonderilen}"])
