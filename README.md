# BSM461 Dönem Projesi · Grup B231210092 · Şube 1A

**Şablon 2: Gerçek zamanlı satış ve stok takibi**
Üyeler: Ayşe · Sude · Rana
Kit: [sumeyyekaynak/bsm461-proje-kit](https://github.com/sumeyyekaynak/bsm461-proje-kit) üzerine kuruldu.

Bu depo, bir mağaza zincirinin satış, iade ve stok girişi olaylarını işleyen bir veri hattıdır:

- **Akış hattı:** Kafka (`satislar`) → Spark Structured Streaming → MongoDB (anlık stok, saatlik ciro) → pano
- **Toplu hat:** S3 (ham JSON) → Spark (temizleme, join, toplama) → Parquet + Delta → MongoDB → R grafikleri

---

## Kitten farklar (yönerge Bölüm 7)

| Dosya | Değişiklik | Neden |
|---|---|---|
| `docker-compose.yml` | `s3` servisinin komutuna `-ip.bind=0.0.0.0` eklendi | Windows'ta SeaweedFS yalnızca konteynerin kendi adresini dinliyordu, sağlık denetimi (`localhost:9333`) bağlanamıyordu ve `s3` "unhealthy" kalıyordu |
| `spark-defaults.conf` | `spark.jars.packages` listesine `org.mongodb.spark:mongo-spark-connector_2.12:10.4.0` eklendi | Akış işi sonuçlarını MongoDB'ye yazıyor (Adım 11). İlk çalıştırmada bir kez indirilir |
| `is/toplu_is.py` | İskelet, Şablon 2'nin iki toplu sorusuna göre yeniden yazıldı | Adım 8 |
| `is/akis_is.py` | Yeni: iki akış sorusu + sayım | Adım 11 (kitin `akis_iskelet.py`'si değiştirilmeden duruyor) |
| `is/delta_deney.py`, `analiz/*` | Yeni ölçüm ve deney betikleri | Adım 6, 7, 9, 10, 12 |

Üretici (`araclar/uretici.py`) değiştirilmedi.

---

## Sıfırdan çalıştırma

Gereken: Docker Desktop (Docker'a en az 5 GB bellek), isteğe bağlı R (grafikler için).
Komutlar deponun kök klasöründe çalıştırılır (Windows'ta PowerShell).

### 1. Kiti başlat ve doğrula

```bash
docker compose build
docker compose --profile servis up -d          # Kafka, S3, Spark, araçlar + MongoDB
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```

### 2. Senaryo kartı ve geçmiş veri (aynı grup kodu her seferinde aynı veriyi üretir)

```bash
docker compose exec araclar python araclar/senaryo.py --grup B231210092 --sablon satis
docker compose exec araclar python araclar/uretici.py --grup B231210092 --sablon satis --toplu 3000000 --gun 14
```

### 3. Toplu hat

```bash
docker compose exec araclar python analiz/bicim_olcum.py          # JSON ↔ Parquet, snappy/zstd/gzip
docker compose exec araclar python analiz/anahtar_olcum.py        # bölüm anahtarı, sıcak nokta, tekrar
docker compose exec spark spark-submit is/toplu_is.py --birlestir # temizle → Parquet + Delta → join → iki soru
docker compose exec spark spark-submit is/delta_deney.py --islem ikinci-yazma
docker compose exec spark spark-submit is/toplu_is.py --birlestir # (deney tabloyu değiştirdi; tam veriye dön)
docker compose exec araclar python analiz/servis_mongo.py         # MongoDB'ye yükle, erişim desenlerini ölç
Rscript analiz/grafikler.R                                        # analiz/sekil1.png, sekil2.png
```

### 4. Akış hattı (üç terminal)

```bash
# konu: 12 bölüm, anahtar urun_id (gerekçe: rapor 8. bölüm)
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 12

# terminal 1 · akış işi
docker compose exec spark spark-submit is/akis_is.py
# terminal 2 · üretici
docker compose exec araclar python araclar/uretici.py --grup B231210092 --sablon satis --hiz 50
# terminal 3 · pano → kanit/pano/pano.html dosyasını tarayıcıda açın
docker compose exec araclar python analiz/pano.py
```

### 5. Durdurmak

```bash
docker compose --profile servis down        # veri durur
docker compose --profile servis down -v     # BÜTÜN veriyi siler
```

---

## Depo düzeni

```
is/          toplu_is.py · akis_is.py · delta_deney.py (+ kitin iskeletleri)
analiz/      bicim_olcum.py · anahtar_olcum.py · servis_mongo.py · akis_rapor.py · pano.py · grafikler.R · veri/*.csv
araclar/     kitin araçları (değiştirilmedi)
kanit/       senaryo.txt · olcumler.csv · explain-*.txt · spark-ui-*.png · kirilma-deneyi.* · pano/ · ...
rapor/       mimari şema (draw.io) ve garanti tablosu
```

Ham veri depoya konmaz: 2. adımdaki üretici komutu aynı veriyi yeniden üretir.
