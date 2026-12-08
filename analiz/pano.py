# -*- coding: utf-8 -*-
"""Z9 — canlı satış ve stok panosu (Şablon 2: pano). Veriyi MongoDB'den (akış ve toplu sonuçları) okur,
her --aralik saniyede bir PNG ve kendini yenileyen bir HTML sayfası üretir.

  docker compose exec araclar python analiz/pano.py --vt satis_ana              # sürekli (Ctrl+C ile dur)
  docker compose exec araclar python analiz/pano.py --vt satis_ana --bir-kez    # tek kare (rapor için)
  Tarayıcıda: analiz/pano/pano.html (dosyayı açın; 30 s'de bir kendini yeniler)

Panolar:
  1. Kritik eşiğin altındaki ürünler ve güncel stokları         (A1 · Mongo <vt>.uyarilar / stok)
  2. Mağaza başına son tamamlanan 10 dk'lık pencerenin cirosu    (A2 · <vt>.ciro_10dk)
  3. Akışa saniyede düşen olay (yığın başına, Kafka'dan gelen)    (<vt>.metrik)
  4. 14 günlük toplu sonuç: en çok satan 10 ürün                 (satis_servis.urun_ozet)
"""
import argparse, os, time
from datetime import datetime, timedelta, timezone
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pymongo import DESCENDING, MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--vt", default="satis_ana")
ap.add_argument("--aralik", type=int, default=10)
ap.add_argument("--bir-kez", action="store_true")
ap.add_argument("--cikti", default="/kit/analiz/pano")
a = ap.parse_args()
os.makedirs(a.cikti, exist_ok=True)
MAVI, TURUNCU, GRI, METIN = "#257de0", "#f47230", "#b5b5b5", "#191919"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.grid": True, "grid.color": "#ececec", "axes.axisbelow": True})
m = MongoClient(os.environ.get("MONGO_ADRES", "mongodb://mongo:27017"))
vt, servis = m[a.vt], m["satis_servis"]


def ciz():
    fig, ax = plt.subplots(2, 2, figsize=(12, 7.2))
    simdi = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    kritik = list(vt.stok.find({"kritik": True}).sort("stok", 1).limit(12))
    a1 = ax[0][0]
    if kritik:
        a1.barh([f"ürün {d['urun_id']}" for d in kritik][::-1], [d["stok"] for d in kritik][::-1], color=TURUNCU, height=0.6)
        for y, d in enumerate(kritik[::-1]):
            a1.text(max(d["stok"], 0) + 0.5, y, f"{d['stok']} adet", va="center", fontsize=8, color=METIN)
    a1.axvline(20, color=METIN, linestyle=(0, (3, 3)), linewidth=1)
    a1.set_title(f"1 · Kritik stok (< 20 adet): {vt.stok.count_documents({'kritik': True})} ürün "
                 f"/ {vt.stok.estimated_document_count()} izlenen", loc="left", fontsize=10)
    a1.grid(axis="y", visible=False)

    son = vt.ciro_10dk.find_one(sort=[("pencere_bas", DESCENDING)])
    a2 = ax[0][1]
    if son:
        # son pencere henüz dolmamış olabilir: bir önceki (tamamlanmış) pencereyi göster
        pencereler = sorted(vt.ciro_10dk.distinct("pencere_bas"))
        hedef = pencereler[-2] if len(pencereler) > 1 else pencereler[-1]
        satir = sorted(vt.ciro_10dk.find({"pencere_bas": hedef}), key=lambda d: d["magaza_id"])
        a2.bar([str(d["magaza_id"]) for d in satir], [d["ciro"] / 1e3 for d in satir], color=MAVI, width=0.66)
        a2.set_title(f"2 · Mağaza cirosu, pencere {hedef:%H:%M}–{hedef + timedelta(minutes=10):%H:%M} "
                     f"UTC (bin TL)", loc="left", fontsize=10)
        a2.set_xlabel("mağaza")
    a2.grid(axis="x", visible=False)

    a3 = ax[1][0]
    met = list(vt.metrik.find().sort("_id", DESCENDING).limit(40))[::-1]
    if met:
        a3.plot([d["_id"] for d in met], [d["gelen"] for d in met], color=MAVI, linewidth=2, marker="o", markersize=3)
        a3.set_title("3 · Yığın başına Kafka'dan gelen olay (tetik 30 s)", loc="left", fontsize=10)
        a3.set_xlabel("yığın no")
    a4 = ax[1][1]
    ilk = list(servis.urun_ozet.find().sort("satilan_adet", DESCENDING).limit(10))
    if ilk:
        a4.barh([f"#{d['_id']} {d['urun']['kategori']}" for d in ilk][::-1], [d["satilan_adet"] / 1e3 for d in ilk][::-1],
                color=GRI, height=0.6)
        a4.set_title("4 · Toplu: 14 günde en çok satan 10 ürün (bin adet)", loc="left", fontsize=10)
        a4.grid(axis="y", visible=False)
    fig.suptitle(f"Satış ve stok panosu · grup B231210092 · kaynak MongoDB {a.vt} + satis_servis · {simdi}",
                 x=0.01, ha="left", fontsize=11, color=METIN)
    fig.tight_layout()
    fig.savefig(f"{a.cikti}/pano.png", dpi=130)
    plt.close(fig)
    with open(f"{a.cikti}/pano.html", "w", encoding="utf-8") as f:
        f.write(f'<!DOCTYPE html><html lang="tr"><head><meta charset="utf-8"><meta http-equiv="refresh" content="{a.aralik}">'
                f'<title>Satış ve stok panosu</title></head><body style="margin:0;font-family:sans-serif">'
                f'<img src="pano.png?t={time.time():.0f}" style="max-width:100%"></body></html>')
    print("pano güncellendi:", simdi)


while True:
    ciz()
    if a.bir_kez:
        break
    time.sleep(a.aralik)
