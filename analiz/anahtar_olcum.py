# -*- coding: utf-8 -*-
"""Adım 7 · Z3 — bölüm anahtarı adaylarını karşılaştırır, sıcak noktayı ve tekrarları ölçer.

Çalıştırma:
  docker compose exec araclar python analiz/anahtar_olcum.py --kim Sude | Out-File -Encoding utf8 kanit\\anahtar-olcum.txt

Her aday anahtar için:
  • en büyük anahtarın toplamdaki payı
  • veriyi anahtarın hash'ine göre N bölüme dağıtınca en dolu bölüm ÷ ortalama (> 1,5 ise sıcak nokta, H3)
Sonra en kötü aday için tuzlama (anahtara 0..T-1 arası bir ek) uygulanmış hâlini ölçer (önce / sonra).
Son olarak tekrar eden olayları sayar ve stoka etkisini gösterir.
"""
import argparse, sys
sys.path.insert(0, "/kit/araclar")
import duckdb

ap = argparse.ArgumentParser()
ap.add_argument("--kim", default="?")
ap.add_argument("--bolum", type=int, default=8, help="kaç bölüme dağıtılsın (yönerge: 8)")
ap.add_argument("--tuz", type=int, default=8, help="tuzlamada kaç ek kullanılsın")
a = ap.parse_args()

c = duckdb.connect()
c.execute("""LOAD httpfs;
SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';
SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1';""")
# Parquet varsa onu oku (hızlı); yoksa ham JSON
try:
    c.execute("CREATE VIEW v AS SELECT * FROM read_parquet('s3://islenmis/satis_bicim/zstd/*.parquet')")
    c.sql("SELECT 1 FROM v LIMIT 1").fetchall()
    kaynak = "Parquet (zstd)"
except Exception:
    c.execute("CREATE OR REPLACE VIEW v AS SELECT * FROM read_json_auto('s3://ham/satis/*/*.jsonl', union_by_name=true)")
    kaynak = "ham JSON"
c.execute("CREATE TEMP TABLE t AS SELECT *, CAST(olay_zamani AS DATE) AS tarih FROM v")
toplam = c.sql("SELECT count(*) FROM t").fetchone()[0]
print(f"kaynak: {kaynak} · toplam satır: {toplam:,}\n")

satirlar = []
def kaydet(olcum, deger, birim, notu):
    satirlar.append(f"7,{a.kim},{olcum},{deger},{birim},1,{notu}")

ADAYLAR = {
    "urun_id": "CAST(urun_id AS VARCHAR)",
    "magaza_id": "CAST(magaza_id AS VARCHAR)",
    "tarih": "CAST(tarih AS VARCHAR)",
    "magaza_id+urun_id": "CAST(magaza_id AS VARCHAR) || '-' || CAST(urun_id AS VARCHAR)",
    "siparis_id": "siparis_id",
}

def denge(ifade):
    """(en büyük anahtar payı %, farklı anahtar sayısı, en dolu ÷ ortalama bölüm)"""
    pay, farkli = c.sql(f"""SELECT max(n) * 100.0 / sum(n), count(*) FROM
                           (SELECT {ifade} AS k, count(*) n FROM t GROUP BY 1)""").fetchone()
    oran = c.sql(f"""SELECT max(n) / avg(n) FROM
                     (SELECT hash({ifade}) % {a.bolum} AS b, count(*) n FROM t GROUP BY 1)""").fetchone()[0]
    return pay, farkli, oran

print(f"{'aday':20s} {'farklı':>8s} {'en büyük pay':>13s} {'en dolu÷ort (' + str(a.bolum) + ' bölüm)':>26s}  karar")
sonuc = {}
for ad, ifade in ADAYLAR.items():
    pay, farkli, oran = denge(ifade)
    sonuc[ad] = oran
    karar = "SICAK NOKTA (>1,5)" if oran > 1.5 else "dengeli"
    print(f"{ad:20s} {farkli:>8,} {pay:>12.2f}% {oran:>26.2f}  {karar}")
    kaydet(f"en büyük anahtar payı · {ad}", round(pay, 2), "%", f"{farkli} farklı anahtar")
    kaydet(f"en dolu ÷ ortalama · {ad}", round(oran, 2), "oran", f"{a.bolum} bölüm · hash")

print("\nEn çok olay üreten 5 ürün ve 5 mağaza:")
print(c.sql("SELECT urun_id, count(*) AS olay, round(count(*)*100.0/(SELECT count(*) FROM t),2) AS yuzde FROM t GROUP BY 1 ORDER BY 2 DESC LIMIT 5"))
print(c.sql("SELECT magaza_id, count(*) AS olay, round(count(*)*100.0/(SELECT count(*) FROM t),2) AS yuzde FROM t GROUP BY 1 ORDER BY 2 DESC LIMIT 5"))

# ── Tuzlama: en dengesiz anlamlı aday (siparis_id ve tarih hariç) ─────────────
aday = max(["urun_id", "magaza_id", "magaza_id+urun_id"], key=lambda k: sonuc[k])
ifade = ADAYLAR[aday]
once = sonuc[aday]
tuzlu = f"{ifade} || '#' || CAST(hash(siparis_id) % {a.tuz} AS VARCHAR)"
_, _, sonra = denge(tuzlu)
print(f"\nTuzlama · {aday}: önce en dolu÷ort = {once:.2f}  →  sonra ({a.tuz} ek) = {sonra:.2f}")
print("  Bedeli: aynı anahtarın satırları artık birden çok bölümde; toplamak için ikinci bir toplama adımı gerekir.")
kaydet(f"tuzlama öncesi en dolu ÷ ortalama · {aday}", round(once, 2), "oran", f"{a.bolum} bölüm")
kaydet(f"tuzlama sonrası en dolu ÷ ortalama · {aday}", round(sonra, 2), "oran", f"{a.tuz} ek · {a.bolum} bölüm")

# ── Tekrar eden olaylar (idempotentlik) ─────────────────────────────────────
tekrar = c.sql("SELECT count(*) - count(DISTINCT (olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur)) FROM t").fetchone()[0]
print(f"\nTekrar eden olay (birebir aynı satır): {tekrar:,}  (toplamın %{100*tekrar/toplam:.3f}'i)")
etki = c.sql("""
  WITH hepsi AS (SELECT urun_id, sum(CASE tur WHEN 'satis' THEN -adet ELSE adet END) d FROM t
                 WHERE urun_id IS NOT NULL AND adet IS NOT NULL AND tur IS NOT NULL GROUP BY 1),
       tekil AS (SELECT urun_id, sum(CASE tur WHEN 'satis' THEN -adet ELSE adet END) d FROM
                 (SELECT DISTINCT * FROM t) WHERE urun_id IS NOT NULL AND adet IS NOT NULL AND tur IS NOT NULL GROUP BY 1)
  SELECT count(*) FILTER (WHERE h.d <> k.d), coalesce(max(abs(h.d - k.d)), 0) FROM hepsi h JOIN tekil k USING (urun_id)""").fetchone()
print(f"Tekrarlar ayıklanmasaydı stok değişimi yanlış çıkan ürün: {etki[0]} · en büyük hata: {etki[1]} adet")
kaydet("tekrar eden olay sayısı", tekrar, "olay", f"toplamın %{100*tekrar/toplam:.3f}'i")
kaydet("tekrar yüzünden stoku yanlış çıkan ürün", etki[0], "ürün", f"en büyük hata {etki[1]} adet")

print("\n== kanit/olcumler.csv'ye eklenecek satırlar ==")
print("\n".join(satirlar))
