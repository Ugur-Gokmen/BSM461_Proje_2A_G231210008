# Z8 — Kafka konu tasarımı ve üretici ayarları (rapor Bölüm 8 taslağı, 1. kısım)

Grup G231210008, Şablon 1. Ölçüm tarihi: 2026-12-05.
Kaynaklar: `kanit/kafka-olcum.log`, `kanit/kafka-topic.txt`, `kanit/olcumler.csv` (`bilesen=Z8`).
Senaryo: ortalama 6.000 olay/s, tepe 8× = 48.000 olay/s, kayıp sınırı 0.

Ortam: tek makine, tek Kafka 4.0 broker (KRaft), kopya 1. perf araçları broker ile aynı konteynerde çalışır ve CPU'yu paylaşır. **Buradaki kapasiteler üretim ortamını temsil etmez.**

## 8.1 Olay boyutu

`uretici.py` ile 3 × (200 olay/s, 10 s) üretildi, mesajların tamamı okundu: ortalama JSON değeri **178,509 bayt** (en küçük 149, en büyük 198), anahtar yaklaşık 12 bayt. Sıkıştırılmamış boyuttur. Perf testlerinde `--record-size 179` kullanıldı.

## 8.2 Bölüm başına kapasite

1 bölümlü `perf-test` konusu, 500.000 kayıt, `linger.ms=20`, 3 tur ortalaması.

| taraf | ölçü | ortalama |
|---|---|---|
| üretici (`acks=all`, idempotent) | kayıt/s | 243.091 (41,5 MB/s) |
| tüketici | `fetch.nMsg.sec` (grup katılma hariç) | 732.594 |
| tüketici | `nMsg.sec` (grup katılma dahil) | 125.746 |

Sınırlar: perf-test rastgele içerik üretir ve sıkıştırma kullanmadı (`uretici.py` lz4 kullanır). Perf tüketicisi JSON ayrıştırma veya pencere hesabı yapmaz; Spark'ın bölüm başına işleme hızı bundan düşük olacaktır (henüz ölçülmedi).

## 8.3 Bölüm sayısı

- `P_hız = ceil(48.000 × 2 / min(243.091, 732.594)) = 1`. Tüketici için `nMsg.sec` (125.746) alınsa da sonuç 1 olur.
- ×2 pay gerekçesi: perf testinde işleme maliyeti yok, tek makine ölçümü, kesinti sonrası birikmiş veriyi eritme payı.
- Alt sınır tüketici paralelliği: Spark `local[*]` 16 çekirdek. Bir tüketici grubunda aynı anda en fazla bölüm sayısı kadar paralel okuma yapılır.
- **Seçim: P = max(1, 16) = 16, kopya 1.** Hız tek başına bu sayıyı gerektirmiyor; gerekçe paralelliktir. Daha fazla büyütülmedi.
- Bölüm sayısı sonradan artırılırsa `hash(anahtar) % P` değişir: aynı IP başka bölüme gider ve anahtar bazlı sıra garantisi geçiş anında kırılır.
- Bedel: en sıcak IP bölünmez, bölüm sayısı arttıkça en dolu ÷ ortalama büyür (8.5).
- `docker compose down -v` sonrası konu kendiliğinden 3 bölümle açılır; oluşturma komutu `kanit/kafka-topic.txt` içindedir.

## 8.4 Anahtar seçimi ve sıra garantisi

- Üretici anahtar olarak `ip` gönderiyor (`uretici.py` değiştirilmedi).
- Kafka sırayı yalnızca **bölüm içinde** garanti eder. `ip` anahtarıyla aynı IP'nin istekleri aynı bölümde ve sırayla durur; farklı IP'ler arasında sıra garantisi yoktur.
- Akış sorularımız (yol bazlı, olay zamanına göre pencereli toplulaştırmalar) sıra garantisi gerektirmez.
- Üretim önerisi: `ip+yol` (veya yük dengesi yine yeterliyse `yol`). P2'de 8 bölümde Spark hash'iyle en dolu ÷ ortalama `ip` 2,698, `yol` 1,663, `ip+yol` 1,253 (`kanit/bolumleme-olcum.log`). `yol` 1,5 eşiğinin üstünde kaldığı için öncelik `ip+yol`. Bu öneri Kafka'da uygulanıp ölçülmedi. IP bazlı oturum analizi gerekirse `ip` anahtarı korunmalıdır.
- Bölümleyici: `confluent_kafka` (librdkafka) varsayılanı `consistent_random`, yani `crc32(anahtar) % P`; Java istemcisinin murmur2'si değil. Bütün dağılım koşularında anahtarlı mesajların tamamı bu formülle uyuştu. Anahtarı boş (kirli) kayıtlar rastgele bölüme gider.
- Teslim kanıtı notu: `uretici.py` teslim geri çağrısı kullanmıyor ve `flush(10)` sonucunu denetlemiyor. "toplam N olay" satırı teslim kanıtı değildir; kayıp denetimi offset veya sink sayımıyla yapılmalıdır.

## 8.5 Kafka'daki gerçek dağılım ve üretici hızı

3 tur ortalaması; offset farklarından hesaplandı.

| koşu | bölüm | en dolu ÷ ortalama |
|---|---|---|
| 200 olay/s × 60 s | 3 (`web-loglari-3b`) | 1,526 |
| 200 olay/s × 60 s | 16 (`web-loglari`) | 5,238 |
| 2.000 olay/s × 30 s | 16 | 5,259 |

- 16 bölümde en sıcak bölüm mesajların yaklaşık %33'ünü alıyor (%32,70–32,90). Tepe hızda bu bölüme 15.694–15.793 kayıt/s düşer; ölçülen tek bölüm üretici kapasitesinin (243.091 kayıt/s) altındadır. Asıl risk Spark tarafında o bölümü okuyan görevin gecikmesidir.
- Oranın 3 bölümde küçük görünmesi dengenin iyi olduğu anlamına gelmez: ortalama büyük olduğu için oran en çok 3 olabilir.

Gerçekleşen hız:

| ayarlanan `--hiz` | süre | gönderildi / duvar saati | not |
|---|---|---|---|
| 200 | 60 s | 202 olay/s | 3 tur |
| 2.000 | 30 s | 1.978 olay/s | 3 tur |
| 48.000 | 10 s | **25.370 olay/s** | tek deneme |

- Üretici her partiden sonra 1 s uyur. Parti süresi kısayken hedefe yakındır (son partiden sonra uyku olmadığından kısa koşuda biraz üstünde); hedef büyüdükçe parti süresi eklenir.
- **Tek üretici süreci 48.000 olay/s tepeye ulaşamadı** (480.000 olay 18,9 s'de). Z11 tepe yük deneyi için birden çok üretici süreci veya perf aracı gerekir.
- Offset toplamı "gönderildi"den büyüktür: 200/s koşularında 20, 20, 21; 2.000/s koşularında 112, 116, 112 mesaj fazla (16 bölüm). Neden: üretici bazı olayları bilerek ikinci kez `produce` eder ve sayaca eklemez. İdempotent üretici bunu engellemez; o yalnızca kütüphanenin yeniden denemelerinden doğan tekrarı önler. Tüketici tarafında tekilleştirme gerekir.

## 8.6 `acks` ve idempotentlik

179 bayt, 1 bölüm, `linger.ms=20`, 3 tur ortalaması; tur sırası döndürüldü, bir ısınma koşusu sayılmadı.

**Azami hız** (`--throughput -1`, 500.000 kayıt):

| ayar | kayıt/s | MB/s | ort. gecikme | p99 |
|---|---|---|---|---|
| (a) `acks=all`, idempotent | 243.091 | 41,50 | 405,43 ms | 626,67 ms |
| (b) `acks=1`, idempotent değil | 267.241 | 45,62 | 350,52 ms | 548,67 ms |
| (c) `acks=all`, idempotent değil | 238.708 | 40,75 | 413,99 ms | 680,33 ms |

**Senaryo ortalaması** (`--throughput 6000`, 180.000 kayıt):

| ayar | kayıt/s | MB/s | ort. gecikme | p99 |
|---|---|---|---|---|
| (a) | 5.998 | 1,02 | 8,45 ms | 18,67 ms |
| (b) | 5.998 | 1,02 | 8,29 ms | 17,67 ms |
| (c) | 5.998 | 1,02 | 8,26 ms | 17,00 ms |

- Azami hızda (b), (a)'dan yaklaşık %10 yüksek ortalama hız verdi; ancak tur aralıkları örtüşüyor (a: 233.536–250.878; b: 245.218–297.974). (c)'nin ortalaması bir yavaş turdan (195.160) etkileniyor. Azami hızdaki gecikme büyük ölçüde kuyruk beklemesidir.
- 6.000/s'de ayarlar arasında anlamlı fark yok.
- Farkın küçük olmasının nedeni: kopya 1 olduğundan ISR = 1'dir; `acks=all` yalnızca liderin onayını bekler, bu da `acks=1` ile neredeyse aynı iştir. Üretimde kopya 3 ve `min.insync.replicas=2` ile `acks=all` takipçi onayını da bekleyeceği için gecikme farkının büyümesi beklenir (beklentidir, ölçülmedi).
- **Seçim: `acks=all` + idempotent üretici** (`uretici.py` varsayılanı). Kayıp sınırı 0 olduğu için. Bu kitte ölçülen bedel: azami hızda yaklaşık %9 daha düşük ortalama hız ve 78 ms daha yüksek p99; senaryo ortalamasında 1 ms civarında p99 farkı. `acks=1`'de lider, takipçiler kopyalamadan ölürse onaylanmış kayıt kaybolur.
- Kitte `acks=all` tek başına kayıpsızlık sağlamaz: tek broker ve tek disk vardır.
- `uretici.py --acks 1` (idempotentliği kendiliğinden kapattığını bildiriyor) ve `--idempotent-kapali` kısa koşuları çıkış kodu 0 ile, hata veya uyarı satırı olmadan tamamlandı.

## 8.7 Saklama (retention)

Etkin değerler (`kafka-configs.sh --describe --all`): `cleanup.policy=delete`, `retention.ms=604800000` (7 gün), `retention.bytes=-1`, `segment.ms=604800000`, broker `log.retention.hours=168`.

Günlük disk ihtiyacı (yalnızca değer baytları, 1 GB = 10⁹ bayt; anahtar, başlık, indeks ve sıkıştırma hariç):

| hız | kopya 1 | kopya 3 |
|---|---|---|
| 6.000 olay/s (ortalama) | 92,8 GB/gün | 278,4 GB/gün |
| 48.000 olay/s (tepe, gün boyu sürerse) | 742,3 GB/gün | 2.227,0 GB/gün |

| Kafka saklama süresi (ortalama hızda) | kopya 1 | kopya 3 |
|---|---|---|
| 3 gün | 278,4 GB | 835,1 GB |
| 7 gün (kit varsayılanı) | 649,6 GB | 1.948,7 GB |

**Karar (öneri): `retention.ms=259200000` (3 gün).**

- Senaryodaki **365 günlük ham veri saklama Kafka'nın değil S3 ham katmanının işidir**: ortalama hızda 33,9 TB (kopya 1, sıkıştırmasız). Kafka'da bir yıl tutmak aynı veriyi pahalı broker diskinde, kopya 3 ile saklamak olur.
- Kafka'daki süre yalnızca yeniden oynatma ve checkpoint toparlanma penceresini karşılamalı: akış işi durursa checkpoint'teki offset'ten devam edebilmesi için o offset henüz silinmemiş olmalı. 3 gün, hafta sonu boyunca fark edilmeyen bir arızayı ve ardından birikmiş veriyi eritmeyi karşılar. Bu süre bir tasarım varsayımıdır, ölçüm değildir.
- İş 3 günden uzun durursa Kafka'daki eski veri silinmiş olur; kayıp sınırı 0 için eksik aralık S3 ham veriden yeniden işlenmelidir. Bunun şartı ham verinin S3'e Kafka süresi dolmadan yazılmış olmasıdır. Tüketici gecikmesi (lag) için alarm gerekir.
- Kafka yalnızca kapanmış segmentleri siler. `segment.ms` 7 gün kalırsa gerçek saklama 3 günü aşabilir; 3 günlük pencere için `segment.ms` de küçültülmelidir (ör. 1 gün).
- Tepe hız 3 gün sürerse 2.227,0 GB (kopya 1) gerekir; disk planında bu pay gözetilmeli.
- Bu ayar kitteki konuya **uygulanmadı**; konu 7 günlük varsayılanla duruyor.

## 8.8 Kit ve üretim karşılıkları

| konu | kit | üretim |
|---|---|---|
| broker | tek düğüm, broker ve denetleyici aynı süreç | en az 3 broker, 3 denetleyici |
| kopya | 1 | 3, `min.insync.replicas=2`, `unclean.leader.election.enable=false` |
| güvenlik | `PLAINTEXT`, kimlik doğrulama ve yetki yok | TLS, SASL, ACL |
| bölüm | 16 (paralellik gerekçesiyle) | üretim donanımında yeniden ölçülmeli; baştan paylı seçilmeli |
| saklama | 7 gün (varsayılan) | 3 gün + S3'te 365 gün |
