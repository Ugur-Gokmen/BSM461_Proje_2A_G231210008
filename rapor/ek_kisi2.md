# Ek — Kişi 2 (Z3, Z8, Z11) ek ayrıntılar

Ana metne sığmayan ölçümler. Kaynaklar: `kanit/kafka-olcum.log`, `kanit/kafka-topic.txt`, `kanit/akis-islevsel-test.log`, `kanit/watermark-deneyi.csv`, `kanit/akis-esik-hesabi.log`, `kanit/es-mongo-entegrasyon.log`, `kanit/olcumler.csv`.

## EK.1 Kafka saklama (retention) önerisi — Bölüm 8.1'e ek

Etkin değerler: `cleanup.policy=delete`, `retention.ms=604800000` (7 gün), `retention.bytes=-1`. Disk ihtiyacı, yalnızca değer baytları (anahtar, indeks ve sıkıştırma hariç), 179 bayt/olay ile **hesap**:

Tablo EK.1 — Kafka disk ihtiyacı (hesap)

| hız | kopya 1 | kopya 3 |
|---|---|---|
| 6.000 olay/s (ortalama), günlük | 92,8 GB | 278,4 GB |
| 48.000 olay/s (tepe, gün boyu sürerse), günlük | 742,3 GB | 2.227,0 GB |
| 6.000 olay/s, 3 gün saklama | 278,4 GB | 835,1 GB |
| 6.000 olay/s, 7 gün saklama | 649,6 GB | 1.948,7 GB |

Öneri: `retention.ms=259200000` (3 gün). Senaryodaki 365 günlük ham veri saklama Kafka'nın değil S3 ham katmanının işidir (ortalama hızda 33,9 TB, kopya 1, sıkıştırmasız). Kafka'daki süre yalnızca yeniden oynatma ve checkpoint toparlanma penceresini karşılamalıdır. Bu süre bir tasarım varsayımıdır; **kitteki konuya uygulanmadı**. Kafka yalnızca kapanmış segmentleri sildiğinden 3 günlük pencere için `segment.ms` de küçültülmelidir.

## EK.2 Mikro-yığın süreleri (200 olay/s, 3 dk işlevsel test) — Bölüm 8.2'ye ek

Tablo EK.2 — Yığın süreleri (`kanit/akis-islevsel-test.log`)

| sorgu | yığın ort. / en çok | gecikme üst sınırı ort. / en çok |
|---|---|---|
| S1 alarm | 11,28 s / 17,16 s | 40,29 s / 41,52 s |
| S2 yavaş yol | 13,11 s / 20,64 s | 41,85 s / 42,77 s |
| olaylar | 4,69 s / 7,11 s | 34,28 s / 35,46 s |

Doğrudan ölçüm: 14:50:00 patlamasını içeren pencerelerde ilk alarm 41,4 s sonra Delta'ya yazıldı (tek koşu). 120 s sınırı bu yükte sağlandı; 6.000 ve 48.000 olay/s için ölçülmedi.

## EK.3 W=2 dk koşularında durum ve düşen satır — Bölüm 8.3'e ek

W büyüdükçe tekilleştirme durumu büyüdü: en çok 46.797 satır / 19.206.496 bayt (W=2) ve 65.282 satır / 54.773.648 bayt (W=11). `numRowsDroppedByWatermark` tekilleştirme operatöründe W=2'de 5.921 ve 11.697, toplulaştırma operatöründe 8 koşuda da 0. Düşen sayı ham satırı sayar ve kaçan olaydan 13 ve 21 fazladır (geç olayların tekrar gönderimleriyle uyumlu, doğrulanmadı).

## EK.4 Küçük dosya sorunu (Z4)

3 dakikalık koşuda olay akışı 56 Parquet dosyası yazdı; ortalama dosya boyutu 16.558 bayt (en küçük 5.661, en büyük 19.765). Her mikro-yığın shuffle bölümü sayısı (8) kadar küçük dosya üretir. Öneri (denenmedi): olay sorgusunun tetiğini büyütmek, yazmadan önce bölüm sayısını azaltmak, periyodik birleştirme; Delta tablolarında `OPTIMIZE`. Dosya sink'inin çıktısı yerinde birleştirilmemelidir, çünkü `_spark_metadata` günlüğü eski dosyaları gösterir.

## EK.5 Bellek — Bölüm 8.6'ya ek

`bsm461-spark` en çok 3,325 GiB kullandı (sınır 7,637 GiB), OOM yok. Beş servis birlikte (ES/Mongo aktarım koşusu, 49 örnek): toplam en çok 5.690,2 MiB (ortalama 5.421,7 MiB; sınır 7.820,3 MiB); Spark 2.669,6, ES 1.754,1, Kafka 825,1, S3 537,4, Mongo 165,5 MiB.

## EK.6 S1 eşiğinin duyarlılığı — Bölüm 8.2'ye ek

Tablo EK.3 — Eşik (p99) ve `min_istek`

| min_istek | pencere sayısı | p99 |
|---|---|---|
| 10 | 180.664 | 0,194444 |
| 30 (seçilen) | 141.421 | 0,166667 |
| 100 | 22 | 0,101111 |

Kaynak: `kanit/akis-esik-hesabi.log`. Olay saati pencerelerinin %29,651'i, normal pencerelerin %0,957'si eşiği aşar. Toplu veride `istek ≥ 30` koşulunu 1.011 yoldan yalnızca 11'i sağlar; canlı hacimde eşik yeniden hesaplanmalıdır.

## EK.7 Z11 K2 kademeleri — Bölüm 11'e ek

Tablo EK.4 — Tepe yük koşuları (tek koşu; `kanit/kirilma-deneyi-tepe.csv`)

| koşu | gerçekleşen hız | S1 yığın ort. | S2 yığın ort. | gecikme üst sınırı en çok | lag en çok |
|---|---|---|---|---|---|
| k2-t1 | 5.331 olay/s | 16,42 s | 17,24 s | 48,75 s | 0 |
| k2-t1b | 7.358 olay/s | 17,98 s | 18,55 s | 50,73 s | 0 |
| k2-t2 | 18.494 olay/s | 29,64 s | 32,38 s | 73,48 s | 0 |
| k2-t3 | 36.675 olay/s | 73,21 s | 80,23 s | 151,28 s | 3.993.910 |

Durum boyutu yük süresince yalnızca büyüdü (`k2-t3`: 10.994.825 satır, 88,8 MB tekilleştirme); kırılma durum belleğinden değil işlem hızından geldi.
