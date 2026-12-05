# Z8 — Akış işi: iki soru, pencere, watermark, sink (rapor Bölüm 8 taslağı, 2. kısım)

Grup G231210008, Şablon 1. Tarih: 2026-12-05 (saatler UTC).
Kod: `is/akis_iskelet.py`, `is/akis_esik_hesapla.py`, `is/akis_kontrol.py`.
Kaynaklar: `kanit/akis-esik-hesabi.log`, `kanit/akis-islevsel-test.log`, `kanit/senaryo.txt`.
Senaryo: 6.000 olay/s (tepe 48.000), uyarı en geç 120 s, olayların %15'i en fazla 10 dk geç, kayıp sınırı 0.

Buradaki süreler tek makinede, **200 olay/s** ile, 3 dakikalık tek koşulardan alınmıştır. İşlevsel testtir; ölçüm deneyi değildir ve senaryo yükünü temsil etmez.

## İki akış sorusu

| | S1 — 5xx alarmı | S2 — en yavaş yollar |
|---|---|---|
| pencere | kayan 5 dk, 1 dk adım | sabit (tumbling) 5 dk |
| gruplama | yol | yol |
| ölçüler | istek, 5xx sayısı, 5xx oranı, alarm | istek, ortalama ve p95 `sure_ms`, ortalama `bayt` |
| koşul | `istek ≥ 30` ve `oran > 0,166667` | `istek ≥ 30`; p95'e göre ilk 10 |

- S1'de kayan pencere: sabit pencerede sınıra denk gelen bir patlama ikiye bölünür. 1 dk adım, sonucu dakikada bir tazeler. Bedeli: her olay 5 pencereye girer.
- S2'de sabit pencere: sıralama "son 5 dakikanın tablosu"dur; örtüşen pencereler aynı listeyi tekrarlar ve durumu büyütür.
- `percentile_approx(..., 0.95, 1000)`: sıra hatası en fazla %0,1.
- `min_istek = 30` tasarım seçimidir. Sonucu: az istekli yollar alarm ve sıralama dışında kalır (aşağıda "eşik").

## Ana çelişki: kayıp 0 + 10 dk geç veri ↔ 120 s uyarı

- **Watermark 11 dk.** Kart en fazla 10 dk gecikme diyor; 1 dk pay (2 tetik) eklendi. Watermark bir önceki yığının en büyük olay zamanından hesaplanır; sıcak bölümün okuma kayması bazı olayları daha geride bırakabilir. Tekilleştirme de olay düzeyinde eler, bu yüzden pay gereklidir. Payın yeterliliği henüz sınanmadı (**P5**).
- **outputMode update + processingTime 30 s.** Sonuç pencere kapanmadan her mikro-yığında yazılır; geç olay geldikçe aynı (pencere, yol) satırı güncellenir; watermark pencere sonunu geçince sabitlenir.
- **Verilen ödün: erken sonuç geçicidir.** Alarm sonradan geri çekilebilir ve bir pencerenin kesin sonucu pencere sonundan ancak watermark süresi kadar sonra oluşur.
- Reddedilen alternatif: `append` + kısa watermark, ya geç olayları atar (kayıp 0 çiğnenir) ya da 11 dk watermark ile sonucu pencere bittikten 11 dk sonra verir (120 s çiğnenir).
- Tetik 30 s: en kötü gecikme ≈ tetik + yığın süresi; 120 s'lik sınırda yığın süresine 90 s kalır. Daha kısa tetik daha çok Delta commit'i ve küçük dosya üretir.

### Ölçülen süreler (s3 koşusu, 200 olay/s, `kanit/akis-islevsel-test.log`)

| sorgu | mikro-yığın ort. / en çok (s) | gecikme üst sınırı ort. / en çok (s) |
|---|---|---|
| akis_alarm (S1) | 11,28 / 17,16 | 40,29 / 41,52 |
| akis_yavas_yol (S2) | 13,11 / 20,64 | 41,85 / 42,77 |
| olaylar | 4,69 / 7,11 | 34,28 / 35,46 |

- Üst sınır = bir yığının bitişi − bir önceki yığının başlangıcı (ardışık, ikisi de girdili yığınlar). Üretici tarafındaki bekleme (`linger.ms=20`) dahil değildir.
- Doğrudan ölçüm: 14:50:00 küçük patlamasını içeren pencerelerde ilk alarm Delta tablosunda **41,4 s** sonra yazılmış oldu (tek koşu).
- Konsol koşusunda (Delta yazımı yok) S1 yığını ort. 6,17 s, en çok 8,57 s.
- 120 s sınırı bu yükte sağlandı. 6.000 ve 48.000 olay/s için **ölçülmedi** (P8). S1 `foreachBatch` süresi ort. 10,23 s'dir; bu süre Kafka okumayı, durum güncellemesini ve Delta yazımını birlikte içerir, ayrı ayrı ölçülmedi.

## Kirli kayıt ve tekilleştirme

- Ayrıştırma `spark_log_semasi`, temizlik `spark_temiz_kosul`. Her yığında toplam ve kirli sayısı `observe` ile ilerleme dosyasına yazılır.
- `olay_kimligi = sha2(concat_ws('|', 8 alan), 256)` (P2 ile aynı), ardından `dropDuplicatesWithinWatermark`.
- Spark 3.5.3 bu zinciri (tekilleştirme → pencereli toplulaştırma) update modunda kabul etti (duman testi).
- s3 koşusu: girdi 36.057 = tekil 35.921 + tekrar 57 + kirli 79. Konsol koşusu: 36.063 = 35.930 + 63 + 70.
- Durum sınırı: bir kimlik, watermark `olay_zamani + 11 dk`'yı geçince silinir; en büyük olay zamanına göre yaklaşık 22 dk tutulur. **Hesap:** 6.000 olay/s × 1.320 s ≈ 7,92 milyon kimlik. Ölçülen: 35.921 satır, 5.229.728 bayt; test 3 dk sürdüğü için hiçbir kayıt henüz silinmedi, yani sınır deneyle gösterilmedi. RocksDB belleği satır sayısıyla doğrusal olmadığından bellek tahmini yapılmadı.
- Durum deposu RocksDB: sürücü belleği 1 GB. Durum deposu sağlayıcısı ve `shuffle.partitions=8` checkpoint oluştuktan sonra değiştirilemez.

## KVKK

- S1 ve S2 çıktıları IP içermez.
- Olay akışında `ip` yoktur, yalnızca `ip_maskeli` (/24, `spark_kvkk_maskele`). Denetim: `ip` sütunu yok, `/24` olmayan değer 0.
- **`olay_kimligi` hiçbir çıktıya yazılmaz.** Özet ham IP'yi içerir; satırın diğer alanları ve /24 maske bilinirse son oktet için yalnızca 256 deneme yeter ve tam IP geri bulunur. Kimlik yalnızca iş içinde (durum ve checkpoint) kalır; checkpoint erişimi de bu yüzden kısıtlanmalıdır.
- Ham IP Kafka'da ve `s3://ham/` altında durmaktadır; bu notun kapsamı dışındadır.

## Kaynak ayarları

- `startingOffsets=latest`: yalnızca ilk başlangıçta geçerli. Yeniden başlatmada checkpoint'teki offset kullanılır.
- `failOnDataLoss=true`: offset kaybolursa iş sessizce atlamaz, durur (kayıp 0).
- `maxOffsetsPerTrigger = 1.440.000` (48.000 olay/s × 30 s, hesap): tepede bir yığın bir tetiklik veri alır; birikmiş yük parçalar hâlinde işlenir. Etkisi ölçülmedi (P8).
- `minPartitions = 32`: konu 16 bölümlü, Spark 16 çekirdekli ve en dolu bölüm ortalamanın 5,238 katı (`kanit/kafka-olcum.log`). 16'dan büyük değer sıcak bölümü birkaç göreve böler. Bölüm içi sıra bozulur; sorularımızda sorun değildir: sayım, toplam ve yüzdelik sıradan bağımsız birleşir, gruplama olay zamanı ve yol iledir, tekilleştirme içerik kimliğiyle yapılır. **Etkisi ölçülmedi** (`--min-bolum 0` ile P6/P8).
- `spark.kafka.consumer.cache.capacity=128`: konsol koşusunda 64 adet "Pool exceeds its soft max size" uyarısı çıktı; ayardan sonraki koşuda 0.

## Sink ve teslim garantisi

| sorgu | hedef | yazma |
|---|---|---|
| S1 | `s3a://tablolar/akis_alarm/` (Delta) | MERGE, anahtar (pencere_baslangic, pencere_bitis, yol) |
| S2 | `s3a://tablolar/akis_yol_gecikme/` → `s3a://tablolar/akis_yavas_yol/` | MERGE, ardından etkilenen pencerelerde `replaceWhere` |
| olaylar | `s3a://islenmis/akis/log/` (Parquet) | dosya sink'i, append |

- Checkpoint'ler `s3a://islenmis/_checkpoint/log/<sorgu>/`.
- Dosya sink'i update modunu desteklemediği için S1/S2 `foreachBatch` + Delta kullanır.
- Tasarım iddiası: offset ve durum checkpoint'te, sink idempotent (aynı batchId yeniden işlense de anahtar başına tek satır, aynı sayımlar) ya da kendi işlem günlüğü olan dosya sink'i → uçtan uca **tam-bir-kez etkisi**. **P6'da kanıtlanacak** (yeniden başlatma deneyi henüz yok).
- Sınırlar: `guncelleme_zamani` yeniden işlemede değişir; p95 yaklaşık değerdir; S2'nin iki tablosu tek işlemde güncellenmez (arada okuyan biri eski ilk 10'u görebilir).
- Yapılan denetim: üç Delta tablosunda anahtar tekrarı 0; olay Parquet'inden yeniden sayım ile S1 ve S2 tablolarındaki `istek` 2.494 (5 dk pencere, yol) anahtarının tümünde aynı; `akis_yavas_yol`, `akis_yol_gecikme`'den yeniden hesaplanan ilk 10 ile aynı.
- S2'nin en yavaş iki yolu `/api/arama` ve `/sepet` çıktı; bunlar üreticinin bu grup için yavaşlattığı yollardır.
- Konsol dalı yalnızca denemeler içindir: checkpoint her koşuda yeni bir `/tmp` klasörüdür. Konsoldaki S2 sıralaması yalnızca o yığında güncellenen yollar arasındadır.

## S1 eşiği

Senaryo kartında 5xx eşiği yok. Yöntem (`kanit/akis-esik-hesabi.log`):

1. 14 günlük `s3://ham/log/`, temizlenmiş ve tekilleştirilmiş: 2.988.062 olay, 5xx oranı %6,611.
2. Her UTC gününde 5xx oranı en yüksek saat "olay saati" sayıldı. 14 günün her birinde bu saatin oranı 0,2342–0,2517, ikinci saatinki en fazla 0,0751. (İlk denemede gün TR saatine göre alınmıştı; iki güne iki patlama düşüp iki gün boş kaldığı için bırakıldı. Çıktısı logun ekinde.)
3. Olay saati dışındaki (yol, kayan 5 dk) pencerelerinde, `istek ≥ 30` koşuluyla (n = 141.421) 5xx oranının **p99'u = 0,166667**.

| min_istek | pencere | p99 |
|---|---|---|
| 10 | 180.664 | 0,194444 |
| **30** | **141.421** | **0,166667** |
| 100 | 22 | 0,101111 |

- Olay saati çıkarılmasaydı p99 = 0,50 olurdu.
- Olay saati pencerelerinin %29,651'i, normal pencerelerin %0,957'si eşiği aşıyor. **Hesap:** patlama saatin ilk 15 dakikasındaysa saatle kesişen 64 pencerenin 19'u patlamaya değer (%29,7); ölçülen oranla uyumlu.
- Olay saatinde en az bir alarm üreten gün 11 / 14. Kalan üç günün hangileri olduğu çıktıda yok; olası neden, olay saati 1.284–2.576 istek olan günlerde hiçbir yolun 30 isteğe ulaşmaması (doğrulanmadı).
- Toplu veride `istek ≥ 30` koşulunu yalnızca 1.011 yoldan 11'i sağlıyor. Canlı trafikte hacim çok daha yüksek olduğundan oranlar daha az oynar; eşik bu yüzden muhafazakârdır. Canlı hacimle yeniden hesaplanmalıdır.
- Büyük patlamanın akışta yakalanması **sınanmadı** (bugünkü patlama 14:00–14:15 UTC'de kaçırıldı).

### Küçük patlamalar (her 10 dakikanın ilk dakikası)

Kapanmış 5 dakikalık pencereler (toplu veri, olay saati hariç):

| pencere | medyan oran | eşiği aşan |
|---|---|---|
| `:X0` dakikasını içeren | 0,075 | %1,870 |
| içermeyen | 0,037 | %0,049 |

Kapanmış pencerede küçük patlamalar eşiği büyük ölçüde **aşmaz**. Bu bilinçli bir tercihtir: yalnızca büyük kesintiler alarm üretsin, küçük dalgalanmalar gürültü sayılsın.

**Ancak akışın erken sonuçlarında bu tercih tutmuyor.** Pencerenin yalnızca patlama dakikası gelmişken oran yüksektir: 1 dakikalık yol oranlarında (`istek ≥ 10`) `:X0` dakikalarının %66,729'u eşiği aşıyor (diğer dakikalarda %3,385). İşlevsel testte 14:50 dakikasını içeren pencerelerde 29 (pencere, yol) satırı alarm verdi, 11'i sonradan geri çekildi. Üretici 14:51:35'te durdu ve watermark 14:40:34'te kaldı; kalan 18 satırın hiçbiri kesinleşmiş sonuç değildir.

Açık karar (henüz uygulanmadı): (a) erken alarmı "ön alarm", watermark sonrası sonucu "kesin alarm" diye ayırmak; (b) pencerede belirli bir olay zamanı süresi dolmadan alarm vermemek (120 s sınırıyla birlikte sınanmalı); (c) geçici alarmı kabul edip panoda göstermek.

Ayrıca: iş yeni başladığında, başlangıçtan eski pencerelerde yalnızca geç gelen olaylar vardır; testte 14:36–14:43 arasındaki pencerelerin alarmları bu tür kısmi veriden çıktı.

## Küçük dosya sorunu (Z4)

3 dakikalık s3 koşusunda olay akışı **56 Parquet dosyası** yazdı: toplam 927.257 bayt, ortalama **16.558 bayt** (en küçük 5.661, en büyük 19.765). Her mikro-yığın, shuffle bölümü sayısı (8) kadar küçük dosya üretiyor. Küçük dosyalar listeleme ve açma maliyetini artırır, okumayı yavaşlatır. Üretimde: olay sorgusunun tetiğini uyarı sorgusundan ayırıp büyütmek (ör. dakikalar), yazmadan önce bölüm sayısını azaltmak ve periyodik birleştirme (compaction) çalıştırmak gerekir. Delta tablolarında bu `OPTIMIZE` ile yapılır. Dosya sink'inin çıktısı ise yerinde birleştirilmemelidir, çünkü `_spark_metadata` günlüğü eski dosyaları gösterir; olay akışını Delta'ya yazmak ya da birleştirilmiş kopyayı ayrı bir yola üretmek gerekir. Delta tablolarının dosya sayısı ölçülmedi. Bu öneriler denenmedi.

## Bellek

Docker'da OOM yok (`OOMKilled=false`). `bsm461-spark` için örneklenen en yüksek kullanım 3,325 GiB (sınır 7,637 GiB). s3 koşusunda bir kez Parquet yazıcısının heap payı uyarısı (`MemoryManager`) çıktı. `--driver-memory` değiştirilmedi.

## Açık noktalar

- P5: watermark payı ve `numRowsDroppedByWatermark` (bu testte 0; 3 dk'lık koşu bunu sınamaya yetmez).
- P6: yeniden başlatma ve teslim garantisi.
- P8: 6.000 / 48.000 olay/s'de yığın süresi, tekilleştirme durumu, `minPartitions` ve `maxOffsetsPerTrigger` etkisi.
- Erken alarmların nasıl sunulacağı; büyük patlamanın akışta doğrulanması.
