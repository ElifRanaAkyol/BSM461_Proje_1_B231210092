# -*- coding: utf-8 -*-
"""Adım 12 · Z9 — canlı satış ve stok panosu (Şablon 2: Python ile düzenli güncellenen pano).

Akış işi (is/akis_is.py) MongoDB'ye yazarken bu betik her --aralik saniyede MongoDB'yi okuyup
kanit/pano/pano.html dosyasını yeniden üretir. Dosyayı tarayıcıda açın: sayfa kendini her 10 saniyede yeniler.

  docker compose exec araclar python analiz/pano.py                 # Ctrl+C ile durur
  docker compose exec araclar python analiz/pano.py --bir-kez       # tek sefer üret (ekran görüntüsü için)

Pano neyi gösteriyor?
  1. Kritik stoklu ürünler (Soru A)       → satis.stok_canli  (stok < eşik)
  2. Mağaza başına son saatin cirosu (Soru B) → satis.ciro_saatlik (en yeni pencere)
  3. Verinin tazeliği: en son güncelleme zamanı ve panonun ürettiği an (uyarı süresi kartta 30 s)
Ek bağımlılık yok: grafikler elle üretilen SVG çubuklarıdır.
"""
import argparse, html, os, sys, time
from datetime import datetime, timezone
sys.path.insert(0, "/kit/araclar")
from pymongo import MongoClient, DESCENDING
from ortak import MONGO_ADRES

ap = argparse.ArgumentParser()
ap.add_argument("--aralik", type=int, default=10)
ap.add_argument("--bir-kez", action="store_true")
a = ap.parse_args()

db = MongoClient(MONGO_ADRES)["satis"]
CIKTI = "/kit/kanit/pano/pano.html"
os.makedirs(os.path.dirname(CIKTI), exist_ok=True)

def cubuklar(satirlar, etiket, deger, renk, birim=""):
    if not satirlar:
        return "<p><i>Henüz veri yok — akış işi çalışıyor mu?</i></p>"
    en = max(abs(r[deger]) for r in satirlar) or 1
    y = 24
    parca = []
    for i, r in enumerate(satirlar):
        g = 420 * abs(r[deger]) / en
        parca.append(f'<text x="0" y="{i*y+16}" font-size="13">{html.escape(str(r[etiket]))}</text>'
                     f'<rect x="130" y="{i*y+4}" width="{g:.0f}" height="16" fill="{renk}"/>'
                     f'<text x="{135+g:.0f}" y="{i*y+16}" font-size="12">{r[deger]:,.0f}{birim}</text>')
    return f'<svg width="680" height="{len(satirlar)*y+8}">{"".join(parca)}</svg>'

def uret():
    simdi = datetime.now(timezone.utc)
    kritik = list(db.stok_canli.find({"kritik": True}).sort("stok", 1).limit(15))
    for r in kritik:
        r["ad"] = f"ürün {r['urun_id']}"
    son = db.ciro_saatlik.find_one(sort=[("pencere_bas", DESCENDING)])
    ciro = []
    if son:
        ciro = list(db.ciro_saatlik.find({"pencere_bas": son["pencere_bas"]}).sort("net_ciro", DESCENDING))
        for r in ciro:
            r["ad"] = f"mağaza {r['magaza_id']}"
    guncel = db.stok_canli.find_one(sort=[("guncellendi", DESCENDING)])
    tazelik = ""
    if guncel:
        g = guncel["guncellendi"].replace(tzinfo=timezone.utc)
        tazelik = f"en son akış güncellemesi: {g:%H:%M:%S} UTC · {(simdi - g).total_seconds():.0f} sn önce"
    pencere = f"{son['pencere_bas']:%Y-%m-%d %H:%M} – {son['pencere_bit']:%H:%M} UTC" if son else "—"
    sayfa = f"""<!DOCTYPE html><html lang="tr"><head><meta charset="utf-8"><meta http-equiv="refresh" content="10">
<title>Satış ve stok panosu · B231210092</title>
<style>body{{font-family:system-ui,sans-serif;margin:24px;color:#222}} h2{{margin-top:28px}} .k{{color:#666;font-size:13px}}</style></head><body>
<h1>Satış ve stok panosu</h1>
<p class="k">Grup B231210092 · Şablon 2 · pano üretildi: {simdi:%H:%M:%S} UTC · {tazelik}</p>
<h2>1. Kritik stoklu ürünler ({db.stok_canli.count_documents({"kritik": True})} ürün)</h2>
<p class="k">Kaynak: MongoDB satis.stok_canli · stok = başlangıç + giriş + iade − satış</p>
{cubuklar(kritik, "ad", "stok", "#d9534f", " adet")}
<h2>2. Son saatin cirosu, mağaza başına</h2>
<p class="k">Kaynak: MongoDB satis.ciro_saatlik · pencere: {pencere}</p>
{cubuklar(ciro, "ad", "net_ciro", "#2b7bb9", " TL")}
</body></html>"""
    gecici = CIKTI + ".tmp"
    with open(gecici, "w", encoding="utf-8") as f:
        f.write(sayfa)
    os.replace(gecici, CIKTI)          # yarım dosya görünmesin: önce yaz, sonra tek hamlede değiştir
    print(f"{simdi:%H:%M:%S} pano güncellendi · kritik {len(kritik)} · ciro satırı {len(ciro)}")

try:
    while True:
        uret()
        if a.bir_kez:
            break
        time.sleep(a.aralik)
except KeyboardInterrupt:
    pass
print(f"Pano dosyası: kanit/pano/pano.html (tarayıcıda açın)")
