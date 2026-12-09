# Garanti tablosu (Z0) · Şablon 2: satış ve stok

Ders notuna göre (H3 §garanti tablosu, H10 kapanış) tablo **ok ok** yazılır. Her ok için üç soru sorulur: ① kaç kopya? ② sıra garantisi var mı? ③ ağ bölünürse ya da bileşen çökerse ne olur? Kopya sayısı "kitte / üretimde" diye iki değerle yazılır.

| Ok | ① Kaç kopya (kitte / üretimde) | ② Sıra garantisi | ③ Bölünmede / çökmede ne olur | Teslim garantisi ve önlem |
|---|---|---|---|---|
| Olay kaynağı → Toplama | 1 / 1 (yeniden deneme var) | ❌ | Gönderilemeyen olay yeniden denenir; denemede kopya oluşabilir | Alıcı idempotent olmalı (siparis_id ile ayıklama) |
| Toplama → Kuyruk (Kafka) | 1 / 3 | ✅ yalnızca bölüm içinde, urun_id anahtarına göre | Kafka erişilemezse üretici yazamaz, bekler ya da hata verir. Kitte tek broker: disk giderse olaylar gider | acks=all + idempotent üretici. Üretimde min.insync.replicas=2 |
| Toplama → Ham depolama (S3) | 1 / 3 (nesne deposu kendi içinde kopyalar) | Tarih bölümlü (tarih=…), olay sırası yok | S3 erişilemezse yazma durur; ham veri kuyruğa bağlı değil | Dosyalar yalnızca eklenir, değiştirilmez |
| Kuyruk → Akış işleme | — (okuma kopya üretmez) | ✅ bölüm içinde | Tüketici çökerse checkpoint'teki ofsetten geri sarar, kaldığı yerden devam eder | En az bir kez. Watermark'tan (?) geç gelen olay düşer (kayıp sınırı ≤ %1) |
| Akış işleme → Servis deposu (MongoDB) | 1 / 3 | ❌ | Bölünmede A seçilirse eski stok servis edilir; stok için C önerilir | Upsert anahtarı (magaza_id, urun_id, pencere) → tekrar yazma sonucu değiştirmez → uçtan uca tam bir kez etkisi |
| Ham depolama → Toplu işleme | — | Gerekmez (toplu iş bütün veriyi okur) | Kaybolan görev tarifinden yeniden hesaplanır | Dönüşümler belirlenimci olmalı (rastgele sayı / saat yok) |
| Toplu işleme → Delta tablosu / Servis deposu | 1 / 3 | ❌ | Yazma yarıda kalırsa Delta tabloyu değiştirmez; iş yeniden çalıştırılır | Delta atomik teslim + MERGE (siparis_id ile kopya ayıklama) |
| Servis deposu → Sunum | — | ❌ | Pano çökerse veri kaybı olmaz | Yalnızca okur |

"?" olan yerler (bölüm sayısı, pencere, watermark) Adım 8, 9 ve 11'de ölçülünce doldurulacak.

Kit sadeleştirmesi raporda açıkça yazılmalı: tek Kafka broker, her bölümün tek kopyası, tek S3 düğümü, güvenlik kapalı. Üretimde her kopya sayısı 3, Kafka'da min.insync.replicas=2 olurdu.
