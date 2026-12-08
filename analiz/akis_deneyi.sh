#!/usr/bin/env bash
# Akış deneyi: yeni bir konu açar, akış işini başlatır, üreticiyi belli süre çalıştırır, işin yetişmesini
# bekler, işi durdurur ve sonucu sayar (analiz/akis_sayim.py).
#
#   bash analiz/akis_deneyi.sh <calisma> <watermark> <gec_orani> [hiz=100] [sure_s=180] [ek akis.py seçenekleri…]
#   ör. bash analiz/akis_deneyi.sh wm30-gec05 "30 minutes" 0.05
#       bash analiz/akis_deneyi.sh wm10-gec30 "10 minutes" 0.3
set -u
cd "$(dirname "$0")/.."
GRUP=${GRUP:-B231210092}
CAL=$1; WM=$2; GEC=$3; HIZ=${4:-100}; SURE=${5:-180}; shift 5 2>/dev/null || shift $#
KONU="satislar-$CAL"
K="docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"

$K --delete --topic "$KONU" >/dev/null 2>&1; sleep 2
$K --create --topic "$KONU" --partitions 6 --replication-factor 1 >/dev/null
docker compose exec -T araclar python -c "
from pymongo import MongoClient; MongoClient('mongodb://mongo:27017').drop_database('satis_$CAL')"
docker compose exec -T spark bash -c "rm -f /kit/kanit/akis-ilerleme-$CAL.jsonl"
docker compose exec -T araclar python -c "
import sys; sys.path.insert(0,'/kit/araclar'); from ortak import s3
c=s3(); ks=[o['Key'] for p in c.get_paginator('list_objects_v2').paginate(Bucket='islenmis',Prefix='_checkpoint/akis/$CAL/') for o in p.get('Contents',[])]
[c.delete_object(Bucket='islenmis',Key=k) for k in ks]"

docker compose exec -T spark spark-submit is/akis.py --calisma "$CAL" --konu "$KONU" --watermark "$WM" "$@" \
  > "kanit/akis-$CAL-is.log" 2>&1 &
until grep -q "akış başladı" "kanit/akis-$CAL-is.log" 2>/dev/null; do sleep 2; done
sleep 20
echo "▶ üretici: hız $HIZ/s · $SURE s · geç oranı $GEC"
docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon satis --konu "$KONU" \
  --hiz "$HIZ" --sure "$SURE" --gec-orani "$GEC" > "kanit/akis-$CAL-uretici.log" 2>&1
echo "▶ üretici bitti; işin yetişmesi bekleniyor (90 s)"
sleep 90
docker compose exec -T spark bash -c "pkill -INT -f 'akis.py --calisma $CAL '" ; wait
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$KONU" \
  > "kanit/akis-$CAL-bolumler.txt"
docker compose exec -T araclar python analiz/akis_sayim.py --calisma "$CAL" \
  --uretici-log "kanit/akis-$CAL-uretici.log" --aciklama "watermark $WM · geç oranı $GEC · hız $HIZ/s · $SURE s"
