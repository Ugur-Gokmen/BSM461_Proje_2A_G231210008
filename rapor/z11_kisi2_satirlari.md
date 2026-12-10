# Bölüm 11 — "Bu sistem nerede kırılır?" (Kişi 2 payı)

Grup G231210008, Şablon 1. Ölçüm tarihi 2026-12-09. Ortam: tek makine (16 çekirdek, Docker 7,64 GiB), tek Kafka broker'ı (`web-loglari` 16 bölüm, kopya 1), Spark 3.5.3 `local[*]`. Senaryo kartı: ortalama 6.000 olay/s, tepe 48.000 olay/s, uyarı en geç 120 s, geç veri %15 (en fazla 10 dk), kayıp sınırı 0. **K1, K2 ve K3b tek koşudur; K1b 3 tekrardır.** S3 ve Elasticsearch deneyleri diğer üyelerin payıdır.

Tablo 11.1 — Kişi 2 kırılma noktaları

| kırılma noktası | tetikleyen | ne gördük | ne yaparız |
|---|---|---|---|
| **K1 · Spark akışı Kafka kesintisinde ölüyor** | Kafka 146,1 s erişilemez | durdurmadan yaklaşık 62 s sonra `TimeoutException`, üç sorgu da hatayla durdu, Kafka dönünce de kendiliğinden dönmedi; checkpoint ile elle yeniden başlatınca kayıp 0, tekrar 0 (toparlanma 74,7 s); ilk ön alarm patlamadan **376,1 s** sonra (sınır 120 s) | süpervizör (yeniden başlatma) + "sorgu durdu" alarmı; ≥3 broker, RF=3 |
| **K1b · Üretici sessizce olay kaybediyor** | Kafka kapalıyken üretici süreci bitiyor | 3/3 tekrarda üretici "toplam 4.000 olay" yazıp **çıkış kodu 0** ile bitti; Kafka'da 0 mesaj, yani 4.000 olay kayıp | `flush()` dönüşünü ve teslim geri çağrısını denetle, teslim edilemeyende hata koduyla çık; yerel kalıcı tampon |
| **K2 · Tepe yük** | giriş hızı Spark'ın sürdürülebilir hızını aşıyor | 18.494 olay/s'de sınırda (S2 yığın ort. 32,38 s, tetik 30 s); **36.675 olay/s'de kesin kırılma**: S1 yığın 73,21 s, S2 80,23 s, lag en çok 3.993.910 offset, ilk ön alarm 166,1 s (sınır 120 s); ilk tıkanan bileşen **Spark CPU** (%1.462 / %1.600); OOM ve sorgu ölümü yok | `local[*]` yerine ayrı yürütücülü küme; üç sorgunun aynı konuyu üç kez okumasını azalt; üreticiyi ayrı makineye al; lag ve "yığın süresi > tetik" alarmı |
| **K3b · Gecikme watermark'ı aşıyor** | geç oran 0,5, gecikme ≤ 15 dk, W = 11 dk | 5.496 olay (%9,18) çıktıda yok, hata verilmedi; **alarm kararı bozulmadı** (12/12, yanlış 0); 5.310 (pencere, yol) sayımı yer gerçeğinden farklı | W'yi gerçek gecikme dağılımından seç; watermark'ı aşanları ayrı yola yaz; `numRowsDroppedByWatermark` için alarm |

Kaynak: `kanit/kirilma-deneyi-kafka.log`, `kanit/kirilma-deneyi-tepe.csv`, `kanit/kirilma-deneyi-gecveri.csv`, `kanit/olcumler.csv` (bileşen Z11).

**İlk kırılan kademe.** Senaryo ortalaması sağlam: 5.331 ve 7.358 olay/s'de yığın süreleri tetiğin altında (16,42–17,98 s) ve lag 0. Kırılma 18.494 olay/s'de başlar, 36.675 olay/s'de kesindir. Giriş, Spark'ın sürdürülebilir işlem hızının (≈19 bin satır/s) yaklaşık 1,9 katıydı. **Senaryonun 48.000 olay/s tepesi hiç denenmedi:** tek makinede en çok 36.675 olay/s'ye ulaşıldı ve üreticiler Spark ile aynı CPU'yu paylaştı; bu yüzden ölçülen eşik gerçek eşiğin alt sınırıdır.

**Ölçülmeyenler.** 48.000 olay/s kademesi, ayrı üretici makineleri, `minPartitions` 32 ↔ 0 karşılaştırması ve geç oranı 0,5 ile kart sınırında (10 dk) K3a koşusu ölçülmedi. K3b'de beklenen kayıp hesapla %13,8 idi, ölçülen %9,18; fark açıklanmadı.
