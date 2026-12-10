# Bölüm 11 — "Bu sistem nerede kırılır?" (Kişi 2 payı)

Grup G231210008, Şablon 1. Ölçüm tarihi 2026-12-09 (ek tekrarlar 2026-12-10/11 gecesi). Ortam: tek makine (16 çekirdek, Docker 7,64 GiB), tek Kafka broker'ı (`web-loglari` 16 bölüm, kopya 1), Spark 3.5.3 `local[*]`. Senaryo kartı: ortalama 6.000 olay/s, tepe 48.000 olay/s, uyarı en geç 120 s, geç veri %15 (en fazla 10 dk), kayıp sınırı 0. **K1, K1b, K3b, K3a, `k2-t1b` ve `k2-t3` üç koşudur; `k2-t1` ve `k2-t2` tek koşudur.** S3 ve Elasticsearch deneyleri diğer üyelerin payıdır.

Tablo 11.1 — Kişi 2 kırılma noktaları

| kırılma noktası | tetikleyen | ne gördük | ne yaparız |
|---|---|---|---|
| **K1 · Spark akışı Kafka kesintisinde ölüyor** | Kafka 138,7–146,1 s erişilemez (3 koşu) | durdurmadan 61–96 s sonra Kafka zaman aşımı, üç sorgu da hatayla durdu, Kafka dönünce de kendiliğinden dönmedi (3/3); checkpoint ile elle yeniden başlatınca kayıp 0, tekrar 0 (toparlanma 45,4–74,7 s, ort. 55,4 s); ilk ön alarm patlamadan **341,4–376,1 s** sonra (ort. 353,6 s; sınır 120 s) | süpervizör (yeniden başlatma) + "sorgu durdu" alarmı; ≥3 broker, RF=3 |
| **K1b · Üretici sessizce olay kaybediyor** | Kafka kapalıyken üretici süreci bitiyor | 3/3 tekrarda üretici "toplam 4.000 olay" yazıp **çıkış kodu 0** ile bitti; Kafka'da 0 mesaj, yani 4.000 olay kayıp | `flush()` dönüşünü ve teslim geri çağrısını denetle, teslim edilemeyende hata koduyla çık; yerel kalıcı tampon |
| **K2 · Tepe yük** | giriş hızı Spark'ın sürdürülebilir hızını aşıyor | 7.358–7.562 olay/s'de sağlam (3 koşu: yığın 15,01–17,98 s, lag 0); 18.494 olay/s'de sınırda (tek koşu: S2 yığın ort. 32,38 s, tetik 30 s); **36.675–41.556 olay/s'de kesin kırılma** (3 koşu): S1 yığın 58,27–73,21 s (ort. 63,50 s), lag en çok 3.889.779–3.993.910 offset, gecikme üst sınırı 127,32–151,28 s, ilk ön alarm 155,4–166,1 s (sınır 120 s); ilk tıkanan bileşen **Spark CPU** (%1.387–1.462 / %1.600); OOM ve sorgu ölümü yok | `local[*]` yerine ayrı yürütücülü küme; üç sorgunun aynı konuyu üç kez okumasını azalt; üreticiyi ayrı makineye al; lag ve "yığın süresi > tetik" alarmı |
| **K3b · Gecikme watermark'ı aşıyor** | geç oran 0,5, gecikme ≤ 15 dk, W = 11 dk | 3 koşuda 5.485–5.496 olay (ort. 5.490; %9,17) çıktıda yok, hata verilmedi; **alarm kararı bozulmadı** (kaçan 0, yanlış 0; 3/3); aynı oranda gecikme ≤ 10 dk olunca (K3a, W içinde) 3/3 koşuda kaçan olay **0** | W'yi gerçek gecikme dağılımından seç; watermark'ı aşanları ayrı yola yaz; `numRowsDroppedByWatermark` için alarm |

Kaynak: `kanit/kirilma-deneyi-kafka.log`, `kanit/kirilma-deneyi-tepe.csv`, `kanit/kirilma-deneyi-gecveri.csv`, `kanit/olcumler.csv` (bileşen Z11).

**İlk kırılan kademe.** Senaryo ortalaması sağlam: 5.331–7.562 olay/s'de yığın süreleri tetiğin altında (S1 yığın 15,01–17,98 s) ve lag 0. Kırılma 18.494 olay/s'de başlar (tek koşu), 36.675–41.556 olay/s'de kesindir (3 koşu). Giriş, Spark'ın sürdürülebilir işlem hızının (≈19 bin satır/s) yaklaşık 1,9 katıydı. **Senaryonun 48.000 olay/s tepesi hiç denenmedi:** tek makinede en çok 41.556 olay/s'ye ulaşıldı ve üreticiler Spark ile aynı CPU'yu paylaştı; bu yüzden ölçülen eşik gerçek eşiğin alt sınırıdır.

**`minPartitions` 0 ↔ 32.** `k2-t3` yükünde (6 × 11.000) aynı yük ve sırayla ölçüldü: S1 ortalama yığın 60,53 s (0) ↔ 61,90 s (32), hız 40.729 ↔ 40.438 olay/s; mp 32'nin dört koşusu 58,27–73,21 s aralığında olduğundan **fark koşudan koşuya değişimin içinde kaldı**, ikisi de kırıldı. **Ölçülmeyenler.** 48.000 olay/s kademesi ve ayrı üretici makineleri. K3b'de beklenen kayıp hesapla %13,8 idi, ölçülen %9,17; fark açıklanmadı.
