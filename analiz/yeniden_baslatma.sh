#!/usr/bin/env bash
# Adım 11.5 · Z8 — yeniden başlatma deneyi. Akış işi (--cikti s3: Mongo + Delta) çalışırken ÇÖKERTİLİR
# (SIGKILL — Ctrl+C'den sert: kapanış kodu çalışmaz), 30 s sonra aynı checkpoint'le yeniden başlatılır.
# Sonunda üreticinin gönderdiği olay sayısı ile Delta'daki ve Mongo'daki sayımlar karşılaştırılır.
#
#   bash analiz/yeniden_baslatma.sh [hiz=200] [sure=300] [cokme_s=100]
# Çıktı: kanit/yeniden-baslatma.txt, kanit/akis-ana-*.log, kanit/olcumler.csv
set -u
cd "$(dirname "$0")/.."
GRUP=${GRUP:-B231210092}; HIZ=${1:-200}; SURE=${2:-300}; COKME=${3:-100}
CAL=ana; KONU=satislar
K="docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
$K --delete --topic $KONU >/dev/null 2>&1; sleep 2
$K --create --topic $KONU --partitions 6 --replication-factor 1
docker compose exec -T araclar python -c "
from pymongo import MongoClient; MongoClient('mongodb://mongo:27017').drop_database('satis_$CAL')
import sys; sys.path.insert(0,'/kit/araclar'); from ortak import s3
c=s3()
for b,p in [('islenmis','_checkpoint/akis/$CAL/'),('tablolar','satis_akis_$CAL/')]:
    ks=[o['Key'] for pg in c.get_paginator('list_objects_v2').paginate(Bucket=b,Prefix=p) for o in pg.get('Contents',[])]
    [c.delete_object(Bucket=b,Key=k) for k in ks]"
rm -f kanit/akis-ilerleme-$CAL.jsonl
R=kanit/yeniden-baslatma.txt
echo "# Yeniden başlatma deneyi · $(date -u '+%Y-%m-%d %H:%M:%S UTC') · hız $HIZ olay/s · $SURE s · ${COKME}. saniyede SIGKILL" > $R

baslat() { docker compose exec -T spark spark-submit is/akis.py --calisma $CAL --konu $KONU --cikti s3 >> kanit/akis-$CAL-is.log 2>&1 & }
: > kanit/akis-$CAL-is.log
baslat
until grep -q "akış başladı" kanit/akis-$CAL-is.log; do sleep 2; done
sleep 15
docker compose exec -T araclar python araclar/uretici.py --grup $GRUP --sablon satis --konu $KONU --hiz $HIZ --sure $SURE \
  > kanit/akis-$CAL-uretici.log 2>&1 &
URETICI=$!
sleep "$COKME"
echo "$(date -u +%T) akış işi SIGKILL ile öldürüldü (çökme)" | tee -a $R
docker compose exec -T spark bash -c "pkill -KILL -f 'akis.py --calisma $CAL '"
sleep 30
echo "$(date -u +%T) akış işi aynı checkpoint ile yeniden başlatıldı" | tee -a $R
baslat
wait $URETICI
echo "$(date -u +%T) üretici bitti; 120 s yetişme bekleniyor" | tee -a $R
sleep 120
docker compose exec -T spark bash -c "pkill -INT -f 'akis.py --calisma $CAL '"; sleep 15
grep -E "toplam" kanit/akis-$CAL-uretici.log | tail -1 | tee -a $R
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $KONU \
  > kanit/akis-$CAL-bolumler.txt
docker compose exec -T spark spark-submit is/akis_kontrol.py --calisma $CAL 2>&1 | grep -E "Delta|📏" | tee -a $R
docker compose exec -T araclar python analiz/akis_sayim.py --calisma $CAL --uretici-log kanit/akis-$CAL-uretici.log \
  --aciklama "yeniden başlatma deneyi · ${COKME}. s'de SIGKILL" | tee -a $R
