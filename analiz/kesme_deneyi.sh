#!/usr/bin/env bash
# Adım 10.4 · Z7 — atomik yazma deneyi: aynı uzun overwrite yazmasını Delta'ya ve çıplak Parquet'e yapıp
# yarıda Ctrl+C (SIGINT) ile keser; önce ve sonra tablonun okunabildiğini ve satır sayısını kaydeder.
#
#   bash analiz/kesme_deneyi.sh [kesme_saniyesi]      (varsayılan 25 s — yazma bu bilgisayarda ≈40 s sürüyor)
#
# Çıktı: kanit/kesme-deneyi.txt, kanit/olcumler.csv
set -u
cd "$(dirname "$0")/.."
KES=${1:-25}
: > kanit/kesme-deneyi.txt
echo "# Atomik yazma deneyi · $(date -u '+%Y-%m-%d %H:%M UTC') · kesme: yazma başladıktan ${KES} s sonra SIGINT (Ctrl+C)" >> kanit/kesme-deneyi.txt
docker compose exec -T spark spark-submit is/delta_deney.py hazirla
for hedef in delta parquet; do
  docker compose exec -T spark spark-submit is/delta_deney.py kontrol --hedef $hedef --etiket "önce"
  docker compose exec -T spark spark-submit is/delta_deney.py yaz --hedef $hedef > /tmp/kesme-$hedef.log 2>&1 &
  until grep -q "YAZMA BAŞLADI" /tmp/kesme-$hedef.log 2>/dev/null; do sleep 1; done
  sleep "$KES"
  # Ctrl+C: kapsayıcıdaki spark-submit sürecine SIGINT
  docker compose exec -T spark bash -c "pkill -INT -f 'delta_deney.py yaz'" || true
  wait
  if grep -q "YAZMA BİTTİ" /tmp/kesme-$hedef.log; then
    echo "[uyarı] $hedef yazması kesilmeden bitti — daha kısa bir süre deneyin" | tee -a kanit/kesme-deneyi.txt
  else
    echo "[$hedef] yazma ${KES}. saniyede kesildi; son satırlar:" >> kanit/kesme-deneyi.txt
    grep -E "Exception|Error|Interrupt" /tmp/kesme-$hedef.log | grep -v "^\s*at " | cut -c1-200 | head -3 | sed 's/^/    /' >> kanit/kesme-deneyi.txt
  fi
  docker compose exec -T spark spark-submit is/delta_deney.py kontrol --hedef $hedef --etiket "sonra"
done
cat kanit/kesme-deneyi.txt
