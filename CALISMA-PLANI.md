# Çalışma planı · kim hangi komutu çalıştıracak?

Teslim: **11 Aralık 2026 Cuma 23.59**. Bütün komutlar deponun kök klasöründe, PowerShell'de.
Her komutun çıktısı `kanit\` klasörüne kaydedilir. **Her adımın sonunda çıktının son kısmını ("kanit/olcumler.csv'ye eklenecek satırlar") Claude'a yapıştırın**; olcumler.csv satırlarını ve rapor metnini o yazar.

> Ölçümler sizin bilgisayarınızda alınmalı ve `--kim` kısmına ölçeni çalıştıran kişinin adı yazılmalı. Başkasının ölçtüğü ya da uydurma sayı o bileşenden sıfır demektir (yönerge 9.4).

## 0. Herkes · bir kez (10 dk)

1. Claude'un verdiği dosyaları depoya kopyalayın (aynı klasör yapısıyla), sonra:
   ```powershell
   git pull
   docker compose build
   docker compose --profile servis up -d
   docker compose ps
   ```
   `kafka` ve `s3` **healthy**, `mongo` **Up** olmalı.
2. `spark-defaults.conf` değiştiği için ilk Spark işinde MongoDB bağlayıcısı indirilir (1–2 dk, bir kez).

## 1. Sude · Adım 6, 7, 8, 10 (toplam ~1 saat)

Önce verinin olduğundan emin olun (yoksa üretin, ~45 sn):
```powershell
docker compose exec araclar python araclar/uretici.py --grup B231210092 --sablon satis --toplu 3000000 --gun 14
```

**Adım 6 · biçim ve kodek** (~2 dk)
```powershell
docker compose exec araclar python analiz/bicim_olcum.py --kim Sude | Out-File -Encoding utf8 kanit\bicim-olcum.txt
```

**Adım 7 · bölüm anahtarı** (~30 sn)
```powershell
docker compose exec araclar python analiz/anahtar_olcum.py --kim Sude | Out-File -Encoding utf8 kanit\anahtar-olcum.txt
```

**Adım 8 · toplu iş, önce/sonra** (her biri ~2–3 dk). Sırayla:
```powershell
docker compose exec spark spark-submit is/toplu_is.py --kim Sude --join sortmerge | Out-File -Encoding utf8 kanit\toplu-sortmerge.txt
docker compose exec spark spark-submit is/toplu_is.py --kim Sude --join broadcast | Out-File -Encoding utf8 kanit\toplu-broadcast-kucukdosya.txt
docker compose exec spark spark-submit is/toplu_is.py --kim Sude --join broadcast --birlestir | Out-File -Encoding utf8 kanit\toplu-broadcast.txt
```
- 1. komut "önce" (sort-merge join), 3. komut "sonra" (broadcast join). 2. ve 3. komut ayrıca küçük dosya karşılaştırmasıdır (98 küçük dosya ↔ gün başına 1 dosya).
- `kanit\explain-1.txt` ve `kanit\explain-1-sortmerge.txt` kendiliğinden oluşur.

**Spark UI ekran görüntüsü** (Out-File KULLANMADAN, çünkü Enter'a basmanız gerekecek):
```powershell
docker compose exec spark spark-submit is/toplu_is.py --kim Sude --yazma-atla --bekle
```
"Spark UI açık" yazınca tarayıcıda http://localhost:4040 → **Jobs** ve **Stages** sayfalarının, bir aşamaya tıklayıp **görev süresi dağılımının** (Summary Metrics) ekran görüntüsünü alın → `kanit\spark-ui-1.png`, `kanit\spark-ui-2.png`. Sonra terminalde Enter.

**Adım 10 · Delta** (~5 dk)
```powershell
docker compose exec spark spark-submit is/delta_deney.py --islem ikinci-yazma | Out-File -Encoding utf8 kanit\delta-history.txt
docker compose exec spark spark-submit is/delta_deney.py --islem hazirla
docker compose exec spark spark-submit is/delta_deney.py --islem kes --hedef delta
```
"YAZILIYOR" yazısını görünce **Ctrl+C**. Sonra:
```powershell
docker compose exec spark spark-submit is/delta_deney.py --islem kontrol --hedef delta
docker compose exec spark spark-submit is/delta_deney.py --islem kes --hedef parquet
```
yine "YAZILIYOR"da **Ctrl+C**, sonra:
```powershell
docker compose exec spark spark-submit is/delta_deney.py --islem kontrol --hedef parquet
```
Kesme ve kontrol ekranlarının görüntüsü → `kanit\delta-kesme-delta.png`, `kanit\delta-kesme-parquet.png`.
Son olarak tabloyu tam veriye döndürün: `docker compose exec spark spark-submit is/toplu_is.py --kim Sude --birlestir`

**R grafikleri** (R kurulu olan biri):
```powershell
Rscript analiz/grafikler.R | Out-File -Encoding utf8 kanit\grafik-bulgular.txt
```
→ `analiz\sekil1.png`, `analiz\sekil2.png`

Pushla: `git add analiz kanit is; git commit -m "Adım 6-10 ölçümleri"; git pull --rebase; git push`

## 2. Rana · Adım 9, 11, 12, 14 (toplam ~1,5 saat)

**Adım 9 · servis deposu** (Sude'nin toplu işinden sonra; ~1 dk)
```powershell
docker compose exec araclar python analiz/servis_mongo.py --kim Rana | Out-File -Encoding utf8 kanit\servis-mongo.txt
```

**Adım 11 · konu tasarımı** (12 bölüm; gerekçe raporda)
```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic satislar
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 12
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic satislar | Out-File -Encoding utf8 kanit\konu.txt
```

**Watermark deneyi** · dört çalıştırma, her biri ~5 dk. Her çalıştırmadan ÖNCE konuyu silip yeniden açın (yukarıdaki ilk iki komut) ki eski olaylar karışmasın.

| Etiket | Akış işi (terminal 1) | Üretici (terminal 2) |
|---|---|---|
| wm10-gec015 | `docker compose exec spark spark-submit is/akis_is.py --sifirla --etiket wm10-gec015` | `docker compose exec araclar python araclar/uretici.py --grup B231210092 --sablon satis --hiz 50 --sure 180` |
| wm10-gec030 | `... is/akis_is.py --sifirla --etiket wm10-gec030` | `... --hiz 50 --sure 180 --gec-orani 0.3` |
| wm2-gec015 | `... is/akis_is.py --sifirla --watermark "2 minutes" --etiket wm2-gec015` | `... --hiz 50 --sure 180` |
| wm2-gec030 | `... is/akis_is.py --sifirla --watermark "2 minutes" --etiket wm2-gec030` | `... --hiz 50 --sure 180 --gec-orani 0.3` |

Akış işi "Akış başladı" yazdıktan sonra üreticiyi başlatın. Üretici bitince ("✓ toplam N olay") 30 sn bekleyip akış işini **Ctrl+C** ile durdurun. Sonra N sayısıyla:
```powershell
docker compose exec araclar python analiz/akis_rapor.py --gonderilen N --etiket wm10-gec015 --kim Rana | Out-File -Encoding utf8 kanit\akis-wm10-gec015.txt
```

**Yeniden başlatma deneyi** (~8 dk): konuyu sıfırlayın, akış işini `--sifirla --etiket yeniden` ile başlatın, üreticiyi `--hiz 50 --sure 240` ile başlatın; 1–2 dk sonra akış işini Ctrl+C ile durdurun, 20 sn bekleyip **`--sifirla` OLMADAN** yeniden başlatın: `docker compose exec spark spark-submit is/akis_is.py --etiket yeniden`. Üretici bitince 30 sn bekleyip durdurun ve `akis_rapor.py --gonderilen N --etiket yeniden` çalıştırın → `kanit\yeniden-baslatma.txt`. "İki kez yazılmış pencere: 0" ve MongoDB'deki stok değerleri bu deneyin kanıtıdır.

**Adım 12 · pano**: akış işi ve üretici çalışırken üçüncü terminalde `docker compose exec araclar python analiz/pano.py`; `kanit\pano\pano.html` dosyasını tarayıcıda açın, ekran görüntüsü → `kanit\pano.png`.

**Adım 14 · kırılma** (en az biri gerçekten denenecek; hepsi ~20 dk):
1. **Kafka durur:** akış + üretici çalışırken `docker compose stop kafka` → 60 sn bekleyin, iki terminalin ekran görüntüsü → `docker compose start kafka` → 60 sn sonra yine ekran görüntüsü. Üretici ne yazdı, akış işi ne yaptı, kaldığı yerden devam etti mi?
2. **Tepe yük:** kartta tepe = 4×. Akış çalışırken `--hiz 2000` ile üretici; `kanit\akis-ilerleme.csv`'deki `sure_ms` 10.000'i (tetik aralığı) geçiyor mu? Geçiyorsa iş yetişemiyor demektir.
3. **Geç veri %50:** konuyu sıfırlayıp `is/akis_is.py --sifirla --etiket gec050` ve üretici `--hiz 50 --sure 180 --gec-orani 0.5`; sonra `akis_rapor.py --etiket gec050`. Aynısını `--watermark "2 minutes"` ile tekrarlayın.
4. (İsteğe bağlı) **S3 durur:** Sude'nin toplu işi yazarken `docker compose stop s3`. Ne hata verdi? Sonra `docker compose start s3` ve `delta_deney.py --islem kontrol`.
Ekran görüntüleri → `kanit\kirilma-*.png`, notlar → `kanit\kirilma-deneyi.txt`.

Pushla.

## 3. Ayşe · Adım 15–17

1. `rapor\mimari-taslak.drawio`'yu açın, "?" yerlerine Sude ve Rana'nın sonuçlarını yazın (bölüm sayısı 12, watermark, pencere 1 saat, MongoDB 7.0, Kibana yerine Python pano). PNG → `kanit\mimari.png`.
2. Rapor taslağını (Claude Doc) sayılarla doldurun; her sayı `kanit\olcumler.csv`'de olmalı.
3. Teslimden önce: yönerge Adım 17 (sıfırdan çalıştırma denemesini kodu en az yazan üye yapsın), `git tag teslim`, `git push origin teslim`, `git rev-parse teslim` → kapağa.
