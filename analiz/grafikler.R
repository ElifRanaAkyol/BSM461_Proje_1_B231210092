# Adım 8.6 · Z10 — iki toplu sorunun grafikleri (R + ggplot2)
# Girdi: is/toplu_is.py'nin yazdığı analiz/veri/*.csv
# Çalıştırma (deponun kök klasöründe, R kurulu bilgisayarınızda):
#   Rscript analiz/grafikler.R
# (ggplot2 yoksa bir kez:  install.packages("ggplot2") )
# Çıktı: analiz/sekil1.png, analiz/sekil2.png  ve ekranda bulgu cümleleri için sayılar

library(ggplot2)

urun     <- read.csv("analiz/veri/soru1_urun.csv", fileEncoding = "UTF-8")
kategori <- read.csv("analiz/veri/soru1_kategori.csv", fileEncoding = "UTF-8")
gunluk   <- read.csv("analiz/veri/soru2_gunluk.csv", fileEncoding = "UTF-8")
gunluk$tarih <- as.Date(gunluk$tarih)

# ── Şekil 1 · Soru 1: en çok satan 10 ürün ve iade oranları ──────────────
on <- head(urun[order(-urun$satilan_adet), ], 10)
on$etiket <- paste0("ürün ", on$urun_id, " (", on$kategori, ")")
on$etiket <- factor(on$etiket, levels = rev(on$etiket))
s1 <- ggplot(on, aes(x = etiket, y = satilan_adet / 1000)) +
  geom_col(fill = "#2b7bb9") +
  geom_text(aes(label = sprintf("iade %%%.1f", 100 * iade_orani)), hjust = -0.1, size = 3.2) +
  coord_flip() +
  expand_limits(y = max(on$satilan_adet / 1000) * 1.25) +
  labs(title = "Şekil 1. En çok satan 10 ürün (14 gün)",
       subtitle = "Çubuk: satılan adet (bin) · etiket: iade oranı",
       x = NULL, y = "Satılan adet (bin)") +
  theme_minimal(base_size = 11)
ggsave("analiz/sekil1.png", s1, width = 8, height = 4.5, dpi = 150)

# ── Şekil 2 · Soru 2: şehir bazında günlük net ciro ─────────────────────
sehir <- aggregate(net_ciro ~ tarih + sehir, data = gunluk, FUN = sum)
s2 <- ggplot(sehir, aes(x = tarih, y = net_ciro / 1e6, colour = sehir)) +
  geom_line(linewidth = 0.9) + geom_point(size = 1.6) +
  scale_x_date(date_breaks = "1 day", date_labels = "%d.%m") +
  labs(title = "Şekil 2. Şehir bazında günlük net ciro (14 gün)",
       subtitle = "Net ciro = satış − iade · magazalar.csv ile join",
       x = "Gün", y = "Net ciro (milyon TL)", colour = "Şehir") +
  theme_minimal(base_size = 11) +
  theme(axis.text.x = element_text(angle = 45, hjust = 1))
ggsave("analiz/sekil2.png", s2, width = 9, height = 4.8, dpi = 150)

# ── Bulgu cümleleri için sayılar (ölçtüğünüz değerler; rapora bunlardan yazın) ──
cat("\n== Şekil 1 için ==\n")
toplam <- sum(urun$satilan_adet)
cat(sprintf("En çok satan ürün %d: %s adet, toplam satışın %%%.1f'i\n",
            on$urun_id[1], format(on$satilan_adet[1], big.mark = "."), 100 * on$satilan_adet[1] / toplam))
cat(sprintf("İlk 10 ürün toplam satışın %%%.1f'i\n", 100 * sum(on$satilan_adet) / toplam))
cat(sprintf("İade oranı: en düşük %%%.2f · en yüksek %%%.2f (500 ürün)\n",
            100 * min(urun$iade_orani, na.rm = TRUE), 100 * max(urun$iade_orani, na.rm = TRUE)))
print(kategori[, c("kategori", "satilan_adet", "iade_orani", "net_ciro", "brut_kar")])

cat("\n== Şekil 2 için ==\n")
gun <- aggregate(net_ciro ~ tarih, data = gunluk, FUN = sum)
gun$gun_adi <- weekdays(gun$tarih)
print(gun[order(-gun$net_ciro), ])
sehir_top <- aggregate(net_ciro ~ sehir, data = gunluk, FUN = sum)
print(sehir_top[order(-sehir_top$net_ciro), ])
cat("\nGrafikler: analiz/sekil1.png, analiz/sekil2.png\n")
