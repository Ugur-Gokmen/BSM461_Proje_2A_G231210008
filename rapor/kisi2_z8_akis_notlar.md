# Z8 — Akış işi: iki soru, pencere, watermark, sink (rapor Bölüm 8 taslağı, 2. kısım)

Grup G231210008, Şablon 1. Tarih: 2026-12-05 (P4), 2026-12-06 (P5), 2026-12-07/08 (P6); saatler UTC.
Kod: `is/akis_iskelet.py`, `is/akis_esik_hesapla.py`, `is/akis_kontrol.py`, `is/akis_referans.py`.
Kaynaklar: `kanit/akis-esik-hesabi.log`, `kanit/akis-islevsel-test.log`, `kanit/akis-on-kesin-alarm.log`, `kanit/watermark-deneyi.csv`, `kanit/watermark-deneyi.log`, `kanit/restart-deneyi.csv`, `kanit/restart-deneyi.log`, `kanit/olcumler.csv`, `kanit/senaryo.txt`.
Senaryo: 6.000 olay/s (tepe 48.000), uyarı en geç 120 s, olayların %15'i en fazla 10 dk geç, kayıp sınırı 0.

Tüm süreler tek makinede, **200 olay/s** ile alınmıştır; senaryo yükünü (6.000 / 48.000 olay/s) temsil etmez. "Ölçülen süreler" bölümü 3 dakikalık tek bir işlevsel testtir (P4); "Ön / kesin alarm" ve "Watermark deneyi" bölümleri P5'tir (5 dakikalık ana üretim + düşük hızlı kuyruk, 3 tekrar).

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

- **Watermark 11 dk.** Kart en fazla 10 dk gecikme diyor; 1 dk pay (2 tetik) eklendi. Watermark bir önceki yığının en büyük olay zamanından hesaplanır; sıcak bölümün okuma kayması bazı olayları daha geride bırakabilir. Tekilleştirme de olay düzeyinde eler, bu yüzden pay gereklidir. Payın yeterliliği P5'te sınandı (aşağıda "Watermark deneyi"): W=11 dk ile 200 olay/s'de kayıp 0, W=2 dk ile kayıp var.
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
- `maxOffsetsPerTrigger = 1.440.000` (48.000 olay/s × 30 s, hesap): tepede bir yığın bir tetiklik veri alır; birikmiş yük parçalar hâlinde işlenir. Küçük bir sınırın (12.000) toparlanmaya etkisi yeniden başlatma deneyinde ölçüldü; senaryo yükündeki etkisi ölçülmedi (P8).
- `minPartitions = 32`: konu 16 bölümlü, Spark 16 çekirdekli ve en dolu bölüm ortalamanın 5,238 katı (`kanit/kafka-olcum.log`). 16'dan büyük değer sıcak bölümü birkaç göreve böler. Bölüm içi sıra bozulur; sorularımızda sorun değildir: sayım, toplam ve yüzdelik sıradan bağımsız birleşir, gruplama olay zamanı ve yol iledir, tekilleştirme içerik kimliğiyle yapılır. **Etkisi tepe yük koşusunda ölçüldü** (`--min-bolum 0` ile P8). Tepe yükte (k2-t3, 6 × 11.000 olay/s) 0 ve 32 karşılaştırıldı: ayırt edilebilir fark çıkmadı (ayrıntı: `rapor/kisi2_z11_kirilma_notlar.md`).
- `spark.kafka.consumer.cache.capacity=128`: konsol koşusunda 64 adet "Pool exceeds its soft max size" uyarısı çıktı; ayardan sonraki koşuda 0.

## Sink ve teslim garantisi

| sorgu | hedef | yazma |
|---|---|---|
| S1 | `s3a://tablolar/akis_alarm/` (Delta) | MERGE, anahtar (pencere_baslangic, pencere_bitis, yol) |
| S2 | `s3a://tablolar/akis_yol_gecikme/` → `s3a://tablolar/akis_yavas_yol/` | MERGE, ardından etkilenen pencerelerde `replaceWhere` |
| olaylar | `s3a://islenmis/akis/log/` (Parquet) | dosya sink'i, append |

- Checkpoint'ler `s3a://islenmis/_checkpoint/log/<sorgu>/`.
- Dosya sink'i update modunu desteklemediği için S1/S2 `foreachBatch` + Delta kullanır.
- Tasarım iddiası: offset ve durum checkpoint'te, sink idempotent (aynı batchId yeniden işlense de anahtar başına tek satır, aynı sayımlar) ya da kendi işlem günlüğü olan dosya sink'i → uçtan uca **tam-bir-kez etkisi**. Yeniden başlatma deneyiyle sınandı (aşağıda "Yeniden başlatma ve teslim garantisi"; kapsamı ve sınırları orada).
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

Karar durumu: (a) erken alarmı "ön alarm", watermark sonrası sonucu "kesin alarm" diye ayırmak **uygulandı ve sınandı** (aşağıda "Ön / kesin alarm"). (b) Pencerede belirli bir olay zamanı süresi dolmadan alarm vermemek **uygulanmadı**; denenirse 120 s sınırıyla birlikte sınanmalıdır. (c) Geçici alarmı panoda göstermek: `alarm_durumu` sütunu ön ve kesin alarmı ayırdığı için pano ikisini ayrı etiketleyebilir; ön alarmların ölçülen geri çekilme oranı (aşağıda) bunun gerekçesidir. Panoda hangisinin gösterileceği ekip kararıdır.

Ayrıca: iş yeni başladığında, başlangıçtan eski pencerelerde yalnızca geç gelen olaylar vardır; testte 14:36–14:43 arasındaki pencerelerin alarmları bu tür kısmi veriden çıktı.

## Ön / kesin alarm (P5)

`akis_alarm.alarm_durumu` update modunun geçici sonucunu kesin sonuçtan ayırır:

| durum | anlamı |
|---|---|
| `on` | alarm koşulu bir yığında doğdu; pencere henüz kesinleşmedi (geçici) |
| `kesin` | pencere kesinleşti (bitişi ≤ watermark) ve koşul hâlâ sağlanıyor |
| `geri_cekildi` | pencere kesinleşti, daha önce ön alarm verilmişti, koşul artık sağlanmıyor |
| boş | hiç alarm verilmedi |

- **Watermark kaynağı:** S1 checkpoint'indeki `offsets/<batchId>` dosyasının `batchWatermarkMs` alanı. Spark bunu yığın çalışmadan önce yazar; yığın yeniden çalışırsa aynı değeri verir. Bu değer ilerleme kaydındaki watermark ile aynı çıktı (A koşusunda 07:56:06.000).
- **Kesinleştirme:** her yığında, MERGE'den sonra, tek `UPDATE`: `kesinlesme_zamani IS NULL AND pencere_bitis <= watermark`. Veri içermeyen yığında da çalışır, çünkü watermark yeni veri gelmeyen yığında da ilerler: A koşusunun son yığını (k=38) hiç satır içermediği hâlde 1.011 satırı kesinleştirdi. Dayanak: k yığınında geç veri eşiği önceki watermark, durum atma eşiği wm_k'dır; k'dan sonra bitişi ≤ wm_k olan pencereye güncelleme gelemez. Bu, her koşuda `batch_id > kesinlesme_batch_id` olan satır sayısı 0 çıkarak denetlendi.
- Bir kez verilen durum MERGE ile ezilmez (`coalesce(hedef, yeni)`).

**Doğrulama koşusu** (`kanit/akis-on-kesin-alarm.log`). **Alarm eşiği bu koşuda TEST değeri 0,06'dır**, gerçek eşik 0,166667 değildir; amaç mekanizmayı çok sayıda alarm satırıyla sınamaktır. W=11 dk, 200 olay/s × 1.080 s (216.000 olay gönderildi).

| ölçüt (pencere bitişi > üretim başlangıcı) | değer |
|---|---|
| ön alarm verilen (pencere, yol) | 4.926 |
| hâlâ `on` (pencere henüz kesinleşmedi) | 3.255 |
| `kesin` | 1.424 |
| `geri_cekildi` | 247 |
| geri çekilme oranı = geri ÷ (kesin + geri), **hesap** | %14,8 |

- Denetimler (hepsi 0): kesinleşmiş ama bitişi > watermark; kesinleşmemiş ama bitişi ≤ watermark; kesinleştikten sonra güncellenen satır. Olay Parquet'inden S1'in yeniden hesaplanması 11.981 kesinleşmiş satırda tabloyla birebir aynı (sayım farkı 0, `alarm_durumu` farkı 0). Referans: kaçan olay 0.
- İlk ön alarm: 07:50:00 patlaması 12,0 s, 08:00:00 patlaması 12,1 s sonra Delta'ya yazıldı. Eşik düşük (0,06) olduğu için gerçek eşikten (aşağıda ~38 s) daha erken çıkar; bu değer gerçek eşik için sonuç sayılmaz.
- Kesinleşme gecikmesi (07:50 patlamasını içeren 5 pencere, `kesinlesme_zamani − pencere_bitis`): ortalama 728,6 s (727,2–730,2). 08:00 patlamasının pencereleri koşu bittiğinde henüz kesinleşmemişti (watermark 07:56'da).
- **Yeniden çalıştırma (idempotentlik) kanıtı, sınırlı:** iş durdu, tablonun anlık görüntüsü alındı, S1 checkpoint'indeki son `commits/38` silindi, iş yeniden başlatıldı; yığın 38 aynı watermark değeriyle (`1796543766000`) yeniden çalıştı ve 0 satır kesinleştirdi (ilk çalışmada 1.011). `guncelleme_zamani` hariç 16 sütunda tablo anlık görüntüyle birebir aynı (önce−sonra 0, sonra−önce 0), anahtar tekrarı 0. **Sınır:** yığın 38 veri içermiyordu, yani bu test kesinleştirme `UPDATE`'inin yeniden çalışmasını sınadı; MERGE'in veri içeren bir yığında yeniden çalışması bu testte sınanmadı; sonradan yeniden başlatma deneyinde (R2) sınandı.

**Gerçek eşikle (0,166667) üç tekrarlı koşular** (aşağıdaki deneyin W=11 koşuları; üretim başlangıcından sonraki pencereler, `kanit/watermark-deneyi.log`):

| geç oranı | tur | ön alarm verilen | hâlâ `on` | kesin | geri çekildi | geri çekilme oranı (hesap) |
|---|---|---|---|---|---|---|
| 0,15 (kart) | 1 | 101 | 8 | 52 | 41 | %44,1 |
| | 2 | 104 | 8 | 53 | 43 | %44,8 |
| | 3 | 98 | 8 | 52 | 38 | %42,2 |
| 0,30 | 1 | 88 | 11 | 53 | 24 | %31,2 |
| | 2 | 87 | 12 | 51 | 24 | %32,0 |
| | 3 | 86 | 11 | 51 | 24 | %32,0 |

- Kart oranında üç turun ortalama geri çekilme oranı %43,7, 0,30'da %31,7 (hesap). Kesinleşmiş ön alarmların %31–45'i sonradan geri çekildi (6 koşu); ön alarm bu yüzden panoda "ön" etiketiyle gösterilmeli, kesin sonuçtan ayrılmalıdır. 0,30'da oranın düşük çıkma nedeni **araştırılmadı**.
- Bu sayılar küçük patlamaların (her 10 dk'nın ilk dakikası) sonucudur. **Büyük patlama** (günde bir, 15 dk, 5xx %80) bu koşularda yoktu; akışta ön/kesin davranışı sınanmadı.

## Watermark deneyi (P5)

Soru: W büyüdükçe kayıp azalır, kesin sonuç gecikir (tavizi) — ölçülen büyüklükler nedir? Kaynak: `kanit/watermark-deneyi.csv` (koşu başına satır), `kanit/watermark-deneyi.log` (komutlar, offset'ler, referans ve kontrol çıktıları), 3 tekrarlı gruplar `kanit/olcumler.csv`'de (`Z8,watermark_deneyi`).

**Yöntem.** Her koşuda akış işi yeni bir deney etiketiyle (kendi tabloları, olay klasörü ve checkpoint'i) başlar. 5 dk boyunca `--hiz 200` ana üretim, ardından `--hiz 10` düşük hızlı kuyruk: watermark yalnızca yeni veriyle ilerlediğinden, kuyruk olmasa W=11 iken ana üretimin pencereleri kesinleşmezdi. Ana üretim her koşuda `:X8:30`'da başlar (`:X0` patlaması aynı fazda). Kuyruk, `:X0 + 5 dk + W + 90 s`'ye kadar sürer. Sonunda üç sorgunun da Kafka bitiş offset'ine ulaşması beklenir, 75 s (≥ 2 tetik) sonra iş durdurulur. **Yer gerçeği** `is/akis_referans.py`: aynı offset aralığı akıştan bağımsız toplu okunur, aynı kirli/temiz kuralı ve aynı `olay_kimligi` ile sayılır. Her koşuda offset farkı = okunan mesaj ve farklı ham mesaj = üreticinin gönderdiği sayısı doğrulandı (8 koşunun ve A koşusunun hepsinde iki uyum da `True`). Koşu sırası: W11-kart-1, W11-g30-1, W11-kart-2, W11-g30-2, W11-kart-3, W11-g30-3, W2-kart-1, W2-g30-1 (iki grup iç içe, zaman kayması dağılsın diye).

Grup adları: `kart` = geç oranı 0,15 (senaryo kartı); `g30` = 0,30 (kart dışı duyarlılık). Geç gecikme 30 s ile 10 dk arası düzgün dağılır (`araclar/uretici.py:288`).

| koşu | W (dk) | geç oranı | gönderildi | offset farkı | tekil temiz | akışta yazılan | kaçan | kaçan % | `dropped_by_watermark` | ilk ön alarm (s) | kesinleşme (s) | S1 yığın ort. (s) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| W11-kart-1 | 11 | 0,15 | 68.360 | 68.476 | 68.202 | 68.202 | 0 | 0 | 0 | 39,3 | 729,3 | 10,81 |
| W11-kart-2 | 11 | 0,15 | 68.350 | 68.465 | 68.192 | 68.192 | 0 | 0 | 0 | 36,7 | 728,5 | 13,18 |
| W11-kart-3 | 11 | 0,15 | 68.350 | 68.466 | 68.192 | 68.192 | 0 | 0 | 0 | 38,2 | 728,7 | 11,48 |
| W11-g30-1 | 11 | 0,30 | 68.360 | 68.484 | 68.210 | 68.210 | 0 | 0 | 0 | 38,8 | 728,8 | 11,09 |
| W11-g30-2 | 11 | 0,30 | 68.350 | 68.477 | 68.202 | 68.202 | 0 | 0 | 0 | 40,4 | 728,5 | 11,05 |
| W11-g30-3 | 11 | 0,30 | 68.350 | 68.476 | 68.202 | 68.202 | 0 | 0 | 0 | 39,5 | 728,0 | 11,07 |
| W2-kart-1 | 2 | 0,15 | 62.960 | 63.067 | 62.816 | 56.908 | 5.908 | 9,405 | 5.921 | 38,5 | 189,1 | 11,66 |
| W2-kart-2 | 2 | 0,15 | 62.960 | 63.068 | 62.816 | 56.905 | 5.911 | 9,410 | 5.925 | 41,8 | 187,8 | 10,95 |
| W2-kart-3 | 2 | 0,15 | 62.950 | 63.057 | 62.806 | 56.895 | 5.911 | 9,412 | 5.924 | 39,4 | 187,7 | 11,25 |
| W2-g30-1 | 2 | 0,30 | 62.950 | 63.068 | 62.813 | 51.137 | 11.676 | 18,589 | 11.697 | 41,5 | 188,8 | 11,64 |
| W2-g30-2 | 2 | 0,30 | 62.960 | 63.076 | 62.822 | 51.141 | 11.681 | 18,594 | 11.701 | 40,4 | 188,3 | 10,69 |
| W2-g30-3 | 2 | 0,30 | 62.960 | 63.076 | 62.821 | 51.128 | 11.693 | 18,613 | 11.713 | 38,4 | 188,1 | 11,35 |

Üç tekrarın ortalaması (W=11): kart oranında kaçan 0 olay, ilk ön alarm 38,1 s, kesinleşme 728,8 s, S1 yığını 11,82 s, gecikme üst sınırı (en çok) ortalaması 45,89 s; 0,30'da kaçan 0 olay, ilk ön alarm 39,6 s, kesinleşme 728,4 s, S1 yığını 11,07 s, gecikme üst sınırı 43,60 s. W=2 (3 tekrar): kart oranında kaçan ortalama 5.910 olay (%9,409), ilk ön alarm 39,9 s, kesinleşme 188,2 s, S1 yığını 11,29 s; 0,30'da kaçan 11.683 olay (%18,599), ilk ön alarm 40,1 s, kesinleşme 188,4 s, S1 yığını 11,23 s.

**Sayılar neden birbirinden farklı** (tablodaki dört sayı):

- *gönderildi*: üreticinin bildirdiği olay sayısı; tekrar gönderimler dahil değil.
- *offset farkı*: Kafka'ya gerçekten yazılan mesaj; gönderildi + tekrar gönderimler (W11-kart-1'de 68.476 − 68.360 = 116).
- *tekil temiz*: farklı ham mesaj − kirli kayıt (W11-kart-1'de 68.360 − 158 = 68.202). Akışın en çok yazabileceği satır sayısı.
- *akışta yazılan*: olay Parquet'indeki satır. Kirli kayıtlar ve tekrarlar yüzünden gönderilenden küçüktür. Çıktının tekil temiz sayıyı aşması ancak bir olayın tekrarı, ilk kopyasının tekilleştirme durumundan silinmesinden sonra gelirse mümkündür; bu koşularda **gözlenmedi** (akışta yazılan ≤ tekil temiz).
- Kaçan = tekil temiz − akışta yazılan. W=11'de 6 koşuda da 0.

**Bulgular.**

- **W=11 dk, 200 olay/s'de kayıp 0** (kart ve 0,30 geç oranında, 3'er tekrar). Senaryonun "hiçbir olay kaybolmamalı" koşulu bu yükte sağlandı. En küçük yeterli W aranmadı (yalnızca 2 ve 11 denendi).
- **W=2 dk'da kayıp var:** kart oranında %9,405–9,412 (5.908–5.911 olay), 0,30'da %18,589–18,613 (11.676–11.693 olay), 3'er tekrar. Kayıp geç oranıyla orantılı çıktı (ortalamalar 18,599 ÷ 9,409 = 1,98; geç oranı oranı 2,0, hesap).
- **Hesap (kayıp beklentisi; ilk koşular W2-kart-1 ve W2-g30-1 üzerinden):** geç olayların gecikmesi 30–600 s düzgün dağılırsa ve watermark tam W kadar geride olsaydı, W=2 dk için kayıp = oran × (600 − 120) ÷ 570 = %12,6 (kart) ve %25,3 (0,30) olurdu. Ölçülen kayıp bunun yaklaşık 0,74 katıdır. Ölçülen kayıp, etkin tolerans ≈ 243 s (kart) ve ≈ 247 s (0,30) varsayımıyla tutar, yani W'nin (120 s) yaklaşık 125 s üstünde. Bu fark **açıklanmadı**; olası etkenler (denenmedi): watermark'ın bir önceki yığının en büyük olay zamanından hesaplanması ve tetik aralığı.
- **Kesin sonuç gecikmesi W + 68–69 s** (hesap: 728,8 − 660 ≈ 69 ve 187,7–189,1 − 120 ≈ 68–69). Yani kesin sonuç 120 s'lik uyarı süresini W=11'de (728,8 s) de, W=2'de (187,7–189,1 s) de aşar. Hesap: kesin sonucun 120 s'de gelmesi için W en çok ≈ 120 − 69 = 51 s olmalı. Bu W=2 dk'dan da küçüktür; kaybın en az W=2'deki kadar (%9,4–18,6) olması beklenir (W < 2 dk **ölçülmedi**). **Ön alarm** ise W'ye bağlı değil: ilk ön alarm 36,7–41,8 s (12 koşuda), 120 s sınırının içinde.
- **Operatör düzeyinde `numRowsDroppedByWatermark`:** tekilleştirme operatöründe W=2'de 5.921 / 11.697; S1'in toplulaştırma operatöründe (`stateStoreSave`) **ilk 8 koşuda 0** (sonraki 4 W=2 koşusunda bu operatör sayısı ayrıca çıkarılmadı). Geç olaylar toplulaştırmadan önce, tekilleştirmede elenir. S1 ve olaylar sorgusunun tekilleştirme sayıları aynı (5.921 / 11.697). Düşen sayı ham satırı sayar: kaçan olaydan 13 ve 21 fazla (5.921 − 5.908; 11.697 − 11.676). **Hesap:** tekrar oranı 0,002 × kaçan = 11,8 ve 23,4; fark, geç olayların tekrar gönderimlerinin de elenmesiyle uyumlu (doğrulanmadı). Yani `numRowsDroppedByWatermark` ham satır sayısıdır, benzersiz olay sayısı değildir.
- **W büyüdükçe durum büyür** (ilk W=2 koşusu ile W11-kart-1 karşılaştırması): tekilleştirme durumu en çok 46.797 satır / 19,2 MB (W=2) ve 65.282 satır / 54,8 MB (W=11). W=2'de kaybolan olaylar durumu da küçültür (0,30'da 40.047 satır, 16,8 MB).
- **Yığın süresi** W'den bağımsız göründü: S1 ortalaması 10,8–13,2 s (W=11), 10,7–11,7 s (W=2). Tek makine, 200 olay/s.

**Sınırlar.**

- Yük 200 olay/s'dir; kartın 6.000 ortalama / 48.000 tepe olay/s'si sınanmadı. Yüksek hızda kayıp ve yığın süresi değişebilir (P8).
- W için yalnızca 2 ve 11 dk denendi; W=2 grupları 3'er tekrardır; dağılım dar (kaçan oranı en çok 0,025 puan oynadı, hesap).
- Düşük hızlı kuyruk (10 olay/s) deneysel bir araçtır: watermark'ı ilerletmek için var; gerçek trafikte süreklilik bunu sağlar.
- Tohum grup kodundan geldiği için her koşuda aynıdır; yine de kirli ve tekrar sayıları koşular arasında birebir aynı değil (tekrar 107–127 arasında, tabloda tek tek). Nedeni araştırılmadı; geç oranı ve kuyruk süresi rastgele sayı dizisini kaydırıyor olabilir.
- Gerçek ana üretim hızı 198,7–199,3 olay/s ölçüldü (gönderilen ÷ duvar saati süresi; başlatma süresi dahil, yani alt sınır).
- Küçük patlamalar (her 10 dk'nın ilk dakikası) ölçüldü; büyük patlama koşularda yoktu.

## Yeniden başlatma ve teslim garantisi

Soru (yönerge Adım 11.5–11.6): iş yarıda durup yeniden başlayınca olay kayboluyor mu, iki kez sayılıyor mu? Kaynak: `kanit/restart-deneyi.csv` (koşu başına satır), `kanit/restart-deneyi.log` (komutlar, offset'ler, checkpoint ve işlem günlüğü içerikleri, referans ve kontrol çıktıları), `kanit/olcumler.csv` (`Z8,restart_deneyi`). Koşular 2026-12-07 ve 2026-12-08.

**Yöntem.** Her koşu kendi deney etiketiyle ve boş checkpoint'le başlar. Üretici `--hiz 200` ile çalışırken yaklaşık 150 s sonra iş durdurulur ya da öldürülür, yaklaşık 2 dk sonra yeniden başlatılır; üretici bitince üç sorgunun Kafka bitiş offset'ine ulaşması beklenir. **Yer gerçeği** `is/akis_referans.py`: aynı offset aralığı akıştan bağımsız okunur; çıktı satırları Kafka bölüm + offset ile eşlenir. *Kayıp* = çıktıda hiç bulunmayan tekil temiz olay; *tekrar* = aynı olayın fazladan satırları. W kadar beklenmedi: olay akışı hemen yazar, S1/S2 update modunda her yığında yazar; sayım eşitliği kesinleşmeye bağlı değildir. On koşunun hiçbirinde watermark yüzünden düşen satır olmadı ve hepsinde farklı ham mesaj = üreticinin gönderdiği sayıydı.

| koşu | durdurma ve yeniden başlatma | birikme (mesaj) | toparlanma (s) | tekil temiz | yazılan | kayıp | tekrar | sonuç |
|---|---|---|---|---|---|---|---|---|
| R1-1 (etiket R1-1b) | SIGTERM, tetikler arasında; aynı checkpoint | 27.663 | 31,2 | 95.801 | 95.801 | 0 | 0 | tam bir kez |
| R1-2 | aynı | 28.463 | 31,2 | 95.794 | 95.794 | 0 | 0 | tam bir kez |
| R1-3 | aynı | 26.644 | 31,7 | 95.814 | 95.814 | 0 | 0 | tam bir kez |
| R2-1 | `kill -9`, S1 MERGE'i bitmiş, commit yazılmamış; aynı checkpoint | 32.269 | 44,4 | 95.813 | 95.813 | 0 | 0 | tam bir kez |
| R2-2 | aynı | 32.266 | 40,2 | 95.801 | 95.801 | 0 | 0 | tam bir kez |
| R2-3 | aynı | 32.464 | 40,0 | 95.816 | 95.816 | 0 | 0 | tam bir kez |
| R3 (3 tekrar; ilk koşu) | SIGTERM; **boş checkpoint**, `latest` | 26.658 | — | 95.792 | 66.657 | **29.135** | 0 | en fazla bir kez |
| R1-sınır (tek koşu) | R1 gibi; yeniden başlatmada `maxOffsetsPerTrigger=12.000` | 28.865 | 76,9 | 119.750 | 119.750 | 0 | 0 | tam bir kez |
| R4 (3 tekrar; ilk koşu etiketi R4b) | `kill -9`; olay yazımı **idempotent olmayan** düz ekleme | 26.859 | 31,5 | 95.800 | 101.790 | 0 | **5.990** | en az bir kez |
| R5 (3 tekrar; ilk koşu) | `kill -9`, dosya sink'i yazarken; aynı checkpoint | 32.070 | 55,1 | 95.793 | 95.793 | 0 | 0 | tam bir kez |

- *Birikme* = yeniden başlatma anındaki Kafka başı − S1'in son commit'li offset'i. *Toparlanma* = yeniden başlatma komutundan, o andaki Kafka başına ulaşan ilk S1 yığınının bitişine kadar (JVM açılışı dahil).
- Üç tekrarın ortalaması: R1'de birikme 27.590 mesaj, toparlanma 31,4 s; R2'de 32.333 mesaj, 41,5 s. R2 daha uzun sürer, çünkü önce yarım kalan yığın aynı offset'lerle yeniden çalışır, birikme ikinci yığında erir.
- R1-sınır: sınır 12.000 olunca birikme yaklaşık 12.000'lik dört yığında işlendi ve toparlanma 76,9 s sürdü; varsayılan sınırla (1.440.000) birikmenin tamamı tek yığında işlenir (R1). Bu birikme boyutunda sınır toparlanmayı yavaşlatır. Sınırın bellek için gerekli olacağı büyük birikmeler ölçülmedi.

### Üç garanti

| garanti | çökmeden sonra ne olur? | bizde ölçülen | ne zaman kabul edilir? |
|---|---|---|---|
| En fazla bir kez (at-most-once) | yarıda kalanlar ve kesintide gelenler kaybolur | R3 (3 tekrar): kayıp 29.135–29.951 olay (ilk koşuda 95.792 olaydan 29.135, %30,4, hesap), tekrar 0 | kaybın önemsiz olduğu yerler; **bizim kartımızda kabul edilemez** (kayıp 0) |
| En az bir kez (at-least-once) | bazı olaylar iki kez işlenir | R4 (3 tekrar): kayıp 0, 5.985–5.990 satır tekrar (öldürülen yığının tamamı) | tekrarın zararsız ya da ayıklanabilir olduğu yerler |
| Tam bir kez (exactly-once) | her olay sonuca bir kez yansır | R1, R2 ve R5 (3'er tekrar) ile R1-sınır: kayıp 0, tekrar 0 | kaybın da tekrarın da zararlı olduğu yerler |

**Bizim hattımız:** Kafka'ya yazılmış olaydan S1, S2 ve olay çıktılarına kadar, sınanan arıza türlerinde (süreci durdurma ve öldürme) **tam bir kez etkisi**. Olaylar yeniden *işlenebilir*, ama sonuca bir kez yansır.

### Mekanizma ve kanıtı

1. **Checkpoint (offset + durum).** Aynı checkpoint ile başlayan 9 koşunun üç sorgusunda da (27 / 27) ilk yığının başlangıç offset'i, son commit'li bitiş offset'ine bölüm bölüm eşitti; `startingOffsets=latest` yok sayıldı. Durdurmayı aşan pencerelerdeki S1 sayıları Kafka'dan yapılan bağımsız sayımla aynıydı (uyuşmayan anahtar 0), yani toplulaştırma durumu da geri yüklendi.
2. **Idempotent MERGE (S1) ve `replaceWhere` (S2).** R2'nin üç tekrarında da aynı batchId aynı offset'lerle yeniden çalıştı (`offsets/k` değişmedi, `commits/k` ancak yeniden çalışmadan sonra oluştu). Veri içeren yığında ikinci MERGE 0 satır ekledi, yalnızca güncelledi (kaynak satır 4.965 / 4.959 / 5.040, iki denemede aynı). Delta'nın önceki ve sonraki sürümü karşılaştırıldı: yığının satırları aynı, tablo satır sayısı değişmedi (`guncelleme_zamani`, `alarm_durumu` ve kesinleşme sütunları karşılaştırma dışı). Anahtar tekrarı on koşuda 0. Bu, P5'te yalnızca boş yığınla sınanabilmişti.
3. **Dosya sink'inin `_spark_metadata` günlüğü (olaylar).** R5'te yığın 6 yazılırken süreç öldürüldü: `offsets/6` var, `commits/6` ve `_spark_metadata/6` yok, klasörde günlükte kaydı olmayan **7 yetim Parquet dosyası** oluşmuştu. Yeniden başlatmada yığın 6 yeni dosyalarla yazıldı; yetim dosyalar diskte kaldı. Spark'ın klasörü günlük üzerinden okuması 95.793 satır verdi (= tekil temiz). Aynı klasör günlük atlanarak (`tarih=*` deseni) okununca 101.025 satır çıktı: **5.232 fazladan satır**. Bu klasörü dosya deseniyle ya da günlüğü bilmeyen bir araçla okuyan kişi tekrar görür. (Yazma penceresini genişletmek için yalnızca bu koşuda bir görev deney bayrağıyla bekletildi.)
4. **`dropDuplicatesWithinWatermark`.** Üreticinin tekrar gönderimleri (örneğin R1-1'de 194 mesaj) hiçbir koşuda çıktıya sızmadı. İlk kopyası durdurmadan önce, ikincisi sonra gelen bir tekrarın olup olmadığı ayrıca denetlenmedi.

**Karşıtlıkların öğrettiği.**

- **R3:** boş checkpoint `latest`'i okuduğu andaki baştan başlar: 29.261 mesaj atlandı (komut anındaki birikmeden 2.603 fazla, hesap: iş açılırken gelenler). S1 tablosunda 10.128 (pencere, yol) anahtarı Kafka'daki gerçekten farklıydı; buna karşın her parçanın S1 tablosu kendi Parquet'iyle tam tutarlıydı. **İç tutarlılık denetimi kaybı göremez**; kayıp ancak kaynaktan sayılarak bulunur. R3'ün yeniden başlayan parçası ayrı etikete (ayrı tablolar ve klasör) yazıldı; checkpoint'i silip aynı çıktı klasörüne yazma durumu sınanmadı.
- **R4:** checkpoint tek başına yetmez. Olaylar, yalnızca bu koşu için deney bayrağıyla `foreachBatch` içinde düz ekleme ile yazıldı (yazımdan sonra 15 s bekletilip öldürüldü). Yeniden çalışan yığın 5.990 satırı ikinci kez ekledi. Delta tabloları idempotent oldukları için doğru kaldı (Kafka gerçeğiyle uyuşmayan 0), ama tekrarlı Parquet'ten yapılan yeniden sayım 5.205 S1 anahtarında tabloyla uyuşmadı.

### Sınırlar

- Tek makine, tek Kafka broker'ı (kopya sayısı 1), 200 olay/s. 6.000 / 48.000 olay/s'de yeniden başlatma sınanmadı.
- Sınanan arıza yalnızca akış sürecinin durması ya da öldürülmesidir. Makine, disk, Kafka ya da S3 arızası; checkpoint kaybı dışındaki bozulmalar sınanmadı.
- SIGTERM yalnızca tetikler arasında gönderildi; yığın ortasında durdurma `kill -9` koşularıyla (R2, R4, R5) kapsandı.
- "Uçtan uca" iddiası **Kafka'ya yazılmış olaylardan** başlar. Üretici teslimi ayrıca doğrulamıyor (P3 notu); bu koşularda broker arızası olmadı ve gönderilen sayı Kafka'daki farklı mesaj sayısıyla tuttu, ama bu bir üretici garantisi değildir.
- S2'nin iki tablosu tek işlemde güncellenmez; p95 yaklaşık değerdir.
- R3, R4 ve R5 üçer tekrardır (aralıklar: R3 kayıp 29.135–29.951, R4 tekrar 5.985–5.990, R5 kayıp ve tekrar 0). Tablodaki satırlar ilk koşuyu gösterir. R1-sınır tek koşudur; R3'te toparlanma süresi ölçülmedi.

## Küçük dosya sorunu (Z4)

3 dakikalık s3 koşusunda olay akışı **56 Parquet dosyası** yazdı: toplam 927.257 bayt, ortalama **16.558 bayt** (en küçük 5.661, en büyük 19.765). Her mikro-yığın, shuffle bölümü sayısı (8) kadar küçük dosya üretiyor. Küçük dosyalar listeleme ve açma maliyetini artırır, okumayı yavaşlatır. Üretimde: olay sorgusunun tetiğini uyarı sorgusundan ayırıp büyütmek (ör. dakikalar), yazmadan önce bölüm sayısını azaltmak ve periyodik birleştirme (compaction) çalıştırmak gerekir. Delta tablolarında bu `OPTIMIZE` ile yapılır. Dosya sink'inin çıktısı ise yerinde birleştirilmemelidir, çünkü `_spark_metadata` günlüğü eski dosyaları gösterir; olay akışını Delta'ya yazmak ya da birleştirilmiş kopyayı ayrı bir yola üretmek gerekir. Delta tablolarının dosya sayısı ölçülmedi. Bu öneriler denenmedi.

## Bellek

Docker'da OOM yok (`OOMKilled=false`). `bsm461-spark` için örneklenen en yüksek kullanım 3,325 GiB (sınır 7,637 GiB). s3 koşusunda bir kez Parquet yazıcısının heap payı uyarısı (`MemoryManager`) çıktı. `--driver-memory` değiştirilmedi.

## Büyük patlama testi

Amaç: günde bir kez gelen büyük 5xx patlamasının (TR 20:00–20:15, UTC 17:00–17:15; durum 500/503 olayların %80'i) akışta canlı yakalanması. Koşu: 9 Aralık 2026, tek koşu, 200 olay/s (UTC 16:54:45–17:30:01), ardından 10 olay/s kuyruk (17:37:42'ye kadar), W=11 dk, eşik 0,166667, tetik 30 s, etiket `buyuk-patlama`. Ham çıktı: `kanit/akis-buyuk-patlama.log`; ölçüm betiği `is/akis_patlama_olcum.py`; ekran görüntüsü kaydedilmedi; kanıt `kanit/akis-buyuk-patlama.log`.

| ölçüt | değer |
|---|---|
| Patlama başlangıcından ilk ön alarmın damgasına (`ilk_alarm_zamani`) | 35,5 s |
| Patlama başlangıcından ilk ön alarmlı yığının Delta yazımının bitişine | 42,4 s (yığın 12) |
| Patlama içinde ön alarm veren (pencere, yol) | 7.540 |
| Alarm veren farklı yol | 511 |
| Kesin alarma dönüşen | 7.456 |
| Geri çekilen | 84 (83'ü 17:14 penceresi, 1'i 17:13 penceresi) |
| Kesinleşme gecikmesi (`kesinlesme_zamani − pencere_bitis`) | ortalama 728,6 s; en az 727, en çok 731 |

Yorum:
- Senaryo kartındaki uyarı süresi en geç 120 s; ön alarm 42,4 s içinde tabloya yazıldı (tek koşu). Bu süre bir tetik aralığı (30 s) ile yığın süresini (bu koşuda ortalama 11,8 s) içerir. Ön alarm kesin değildir: kesinleşme W=11 dk beklemesi nedeniyle pencere bitişinden yaklaşık 12 dk sonra olur.
- Ön alarmların hepsi (7.456) kesinleşmeden önce görüldü; aynı yığında doğrudan kesinleşen yok.
- Geri çekilmeler büyük çoğunlukla patlamanın son dakikasındaki pencerede: 5 dakikalık kayan pencere 17:14–17:19, yalnızca bir patlama dakikası içerir; ilk yığında oran yüksek, sonraki dakikaların normal trafiği oranı düşürür. Aynı pencerede /sepet (0,2043) ve /urunler (0,1951) eşik üstünde kalıp kesinleşti.
- Patlama dışı (17:15 sonrası başlayan pencereler; 17:20 ve 17:30 küçük patlamaları dahil) 2.104 ön alarmlı satırın 154'ü geri çekildi, 13'ü akış durduğunda hâlâ "ön" idi (kesinleşmemiş pencereler).
- Açık nokta: son kontrolde "kesinleşmiş ama bitişi > watermark" 1.010 çıktı (0 beklenir). Yığın 85'in ilerleme kaydı yok ve tablodaki en büyük kesinleşmiş bitiş 17:25:00; olası neden SIGTERM'in yığın 85'in kesinleştirme UPDATE'i ile commit'i arasına düşmesi (doğrulanmadı). Patlama pencerelerini etkilemez.
- Sınır: tek koşu; 200 olay/s'de ölçüldü, 6.000 / 48.000 olay/s'de değil.

## Servis ve arama katmanına aktarım (P7)

Amaç: akış çıktılarını (alarm, yavaş yol, olaylar) Kişi 3'ün sözleşmesine (`arama_pano/SOZLESME.md`) göre Elasticsearch ve MongoDB'ye taşımak. Ham çıktı: `kanit/es-mongo-entegrasyon.log`; sayılar `kanit/olcumler.csv` (`Z8,es_mongo_entegrasyon`). Tüm koşular tek koşudur (200 olay/s; ana koşu 8 dk + yaklaşık 13 dk 10 olay/s kuyruk, etiket `p7`; gecikme koşusu 4 dk, etiket `p7g`).

**Tasarım ve bedeli.** Akış işi S3'e yazar (Delta ve Parquet); `araclar` kapsayıcısındaki `is/akis_es_mongo_yukleyici.py` (15 s aralıkla döngü) S3'ten okuyup ES ve MongoDB'ye yazar. Spark içinden yazmak yerine bu seçildi: Spark kapsayıcısına ES ve Mongo bağlayıcı paketi kurulmadı, akış işine dokunulmadı, S3 çıktısı tek doğruluk kaynağı kaldı. Bedeli: ek bir süreç (tek yükleyici, tek makine) ve ek gecikme (aşağıda). Alarm ve yavaş yol tabloları Delta `_delta_log`'dan, olaylar yalnızca dosya sink'inin `_spark_metadata` günlüğünden okunur.

**Eşleşen sayılar (etiket `p7`, kaynak `kanit/es-mongo-entegrasyon.log`).**

| kaynak | ES | Mongo | fark |
|---|---|---|---|
| olaylar: Parquet (`_spark_metadata`) 103.511 satır | 103.511 | — | 0 |
| `akis_alarm` (Delta) 23.873 satır | 23.873 | 23.873 | 0 |
| `akis_yavas_yol` (Delta) 60 satır, 6 pencere | 60 | 6 belge (pencere başına 1) | 0 |

Zincir: Kafka 103.939 mesaj = kirli elenen 229 + tekrar elenen 199 + tekil 103.511. Alan alan karşılaştırma (istek, 5xx, aşama, durum): ES ve Mongo'da eksik 0, uyuşmayan 0. `toplam_bayt` (`akis_yavas_yol`'da yok; `round(ort_bayt × istek)` ile türetildi) olay satırlarından yeniden toplanarak doğrulandı: 60/60. `hatali-web-loglari` 0; ES'te `ip` alanlı belge 0, `olay_kimligi` alanlı 0, `ip_maskeli` /24 olmayan 0. `olay_id` /24 maskeli IP'den hesaplandığı hâlde çakışma 0 (103.511 farklı kimlik). Ön/kesin aşamalar ES ve Mongo'da görüldü: `kesin` 59, `geri_cekildi` 70, `on` 11 (kuyruk sayesinde; kuyruksuz W=11 ile kesinleşme görünmez).

**Idempotentlik.** Her yazım sözleşmedeki `_id` ile yapılır (ES `index` eylemi, Mongo `ReplaceOne` upsert). `--tam --tek-sefer` iki kez çalıştırıldı (üç yerine iki, zaman kısıtı): ES olay, alarm, yavaş yol ve Mongo sayıları iki turda da değişmedi (103.511 / 23.873 / 60 ve 23.873 / 6). Tam yükleme süresi 23,36 s ve 22,58 s (ortalama 22,97 s).

**Ek gecikme (etiket `p7g`, tek koşu, tam yükleme yapılmadan).**

| ölçüt | değer |
|---|---|
| Ön alarm: yığının MERGE bitişi → ES'te ilk görülme (n=59) | ortalama 10,03 s; medyan 11,70; p95 12,16; en az 4,71; en çok 12,16 |
| Olay: Kafka zamanı → `es_alinma_zamani` (n=47.895) | ortalama 27,05 s; p50 27,11; p95 44,03; p99 47,86; en çok 49,31 |

Olay gecikmesi esas olarak dosya sink'inin 30 s tetiği ile yükleyicinin 15 s aralığından gelir. Alarm gecikmesi yükleyici aralığına bağlıdır (en çok 12,16 s ölçüldü). Alarm indeksinde `es_alinma_zamani` olmadığından alarm gecikmesi ES'i her saniye yoklayan bir gözlemciyle ölçüldü. Kart sınırı olan 120 s uyarı süresine bu ek gecikme eklenir: ilk ön alarm 42,4 s içinde tabloya yazıldıysa (büyük patlama testi) ES'te yaklaşık 12 s sonra görünür; bu iki ölçüm farklı koşulardan olduğu için toplanıp tek sayı olarak sunulmadı.

**Strict mapping ve şablon.** `log-alarmlar` şablonu `alarm_asamasi` ve `kesinlesme_zamani` olmadan strict olduğundan yeni alanlı belge `strict_dynamic_mapping_exception` ile reddedildi; sözleşme eki ve `kur_es_mongo.py` sonrası kabul edildi (log, bölüm 1). Şablon güncellemesi var olan bir `log-alarmlar-*` indeksini değiştirmez.

**Yetim dosya.** P6'nın R5 verisinde olay klasöründe 111 dosya, `_spark_metadata` günlüğünde 104 dosya var; 7 yetim dosya (5.232 satır) yükleyici tarafından yüklenmez. P6 ölçümüyle aynı. `p7` ve `p7g` koşularında yetim 0.

**Bellek (ana koşu, 49 örnek, 30 s aralık).** Kafka, S3, Spark, ES ve Mongo birlikteyken toplam en çok 5.690,2 MiB (ortalama 5.421,7; Docker sınırı 7.820,3 MiB). Servis başına en çok: Spark 2.669,6; ES 1.754,1; Kafka 825,1; S3 537,4; Mongo 165,5 MiB. `OOMKilled=false`. Kibana yalnızca ekran görüntüsü için açıldı; tek anlık ölçümde 740 MiB (Spark boştaydı, bu yüzden toplamla karşılaştırılmadı).

**Sınırlar ve açık noktalar.**

- Yük 200 olay/s ve tek yükleyici süreci; yüksek hızda yükleyicinin yetişip yetişmediği sınanmadı. Gecikmeler tek koşu.
- `akis_alarm` her (pencere, yol) satırını tutar; yükleyici hepsini ES/Mongo'ya yazar (23.873 belgeden aşaması dolu olan 140 tanesi: hesap %0,59). Yalnızca alarm satırlarını yüklemek belge sayısını çok düşürür; bu bir ekip kararıdır.
- ES'te `p7` ve `p7g` birlikte durur; aynı (yol, pencere) iki koşuda da bulunan 774 belge üst üste yazıldı (ES olay 151.406 = 103.511 + 47.895; alarm 35.845 = birleşim).
- Ana koşunun ilk denemesinde üretim yollarında Delta tablosu açılmadı (PATH_NOT_FOUND; duman koşusu tabloları silindikten sonra aynı yola yeniden yazılırken). Neden doğrulanmadı; deney etiketli yollara geçildi. Ana koşuda ilk alarm gecikmesi ölçümü yoklayıcının 10.000 belge sınırı yüzünden geçersizdi ve olay gecikmesi `--tam` yüklemelerle ezildi; ikisi `p7g` koşusunda yeniden ölçüldü.
- Kibana ekran görüntüsü (`kanit/kibana-pano-akis.png`) ayrıca eklenecek.

## Açık noktalar

- P5 tamamlandı: W=11 ile 200 olay/s'de kayıp 0, W=2 ile %9,4 (kart) ve %18,6 (0,30); `numRowsDroppedByWatermark` operatör düzeyinde ölçüldü. W=2 grupları 3'er tekrar. Kalanlar: W için ara değerler (2 ile 11 arası, 51 s altı) ölçülmedi.
- P6 tamamlandı: sınanan arıza türlerinde tam bir kez etkisi (R1, R2, R5). Kalanlar: yüksek hızda yeniden başlatma; broker, S3 ya da makine arızası; checkpoint'i silip aynı çıktı klasörüne yazma durumu.
- P8: 6.000 / 48.000 olay/s'de kayıp, yığın süresi, tekilleştirme durumu, `minPartitions` etkisi ve büyük birikmede `maxOffsetsPerTrigger` etkisi.
- Ön alarmın panoda nasıl sunulacağı (ekip kararı); büyük patlamanın akışta ön/kesin davranışı (günde bir kez, 15 dk; bu P5 koşularında yoktu).
