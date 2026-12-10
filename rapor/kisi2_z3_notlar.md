# Z3 — Bölümleme, sıcak nokta, çoğaltma ve tutarlılık (rapor Bölüm 6 taslağı)

Grup G231210008, Şablon 1. Ölçüm tarihi: 2026-12-05.
Ölçüm kaynağı: `kanit/bolumleme-olcum.log` ve `kanit/olcumler.csv` (`bilesen=Z3`). İş: `is/bolumleme_olcum.py`.

## 6.1 Veri ve ölçüm düzeni

- Üretim: `uretici.py --toplu 3000000 --gun 14`; 3.000.000 satır, 67,3 s (log, 0b).
- Geçerli satır: 2.994.051; UTC gün aralığı 2026-11-21 .. 2026-12-04. Şema ve temizlik kuralı toplu işle aynıdır (`araclar/kvkk_ve_kalite.py`).
- Ortam: tek konteyner, `local[*]` (defaultParallelism 16), driver belleği 1 GB, 8 shuffle bölümü, AQE kapalı. Tek makinede ölçülen süreler küme süresi değildir.
- Veri, diğer toplu ölçümlerdeki veriyle birebir aynı değildir: üretici günleri çalıştırma tarihine göre seçer. Örnek: Z2'de 2.988.046 satır yazılmıştı (`olcumler.csv`, Z2), bu koşuda tekil geçerli olay 2.988.062.
- IP'ler hesaplarda ham, çıktıda /24 maskelidir.

## 6.2 Aday bölüm anahtarları (8 bölüm)

Ders notu H3 §11'e göre en dolu ÷ ortalama > 1,5 ise sıcak nokta vardır.

| anahtar | farklı değer | en büyük anahtarın payı | en dolu ÷ ortalama | sıcak nokta |
|---|---|---|---|---|
| `ip` | 1.999 | %27,842 | 2,698 | var |
| `yol` | 1.011 | %5,155 | 1,663 | var |
| `tarih` | 14 | %7,144 | 2,286 | var |
| `ip+yol` | 242.777 | %1,439 | 1,253 | yok |
| `ip+salt` (N=9) | 17.975 | %3,112 | 1,926 | var |

Kaynak: log, bölüm 1.

- `ip`: tek bir IP geçerli satırların %27,842'sini üretiyor; en dolu bölümde 1.009.659 satır var. Hash anahtarları dağıtır, satırları değil (ders notu H3 §3.2).
- `tarih`: 14 değer 8 bölüme düzensiz oturdu, bir bölüm boş kaldı. Ayrıca akışta o anki olayların hepsi aynı güne ait olacağından yazma yükü tek bölümde toplanır (H3 §3.1'deki artan anahtar riski; akışta ayrıca ölçülmedi). `tarih` S3 klasör düzeni için kullanılabilir, yük dağıtma anahtarı olarak uygun değildir.
- `yol`: payı en büyük yol yalnızca %5,155 olduğu hâlde oran 1,663.

### Tuzlama

- `salt = pmod(xxhash64(8 ham alan), N)`: rastgele değil, deterministiktir; tekrar gönderilen olay aynı parçaya düşer.
- N kuralı (ölçümden önce belirlendi): en yoğun IP'nin her parçası ortalama bölüm yükünün en fazla 1/4'ü olsun, `N = max(2, ceil(p×8×4))`. p = 0,27842 → N = 9.
- N=9 sonucu 1,926: iyileşme var, ama 1,5'in altına inmedi. Duyarlılık: N=18 → 1,307, N=36 → 1,273. N=9 sonucu hedefe uydurmak için değiştirilmedi.
- Bölüm numaraları Spark hash'i (murmur3) iledir. Üreticimizin kullandığı librdkafka'nın varsayılan bölümleyicisi (`consistent_random`, CRC32) farklı dağıtır; Kafka'daki gerçek dağılım `rapor/kisi2_z8_kafka_notlar.md` içindedir. (`kanit/bolumleme-olcum.log` içindeki "murmur2" ifadesi Java istemcisi içindir, bu üretici için geçerli değildir.)

### Seçim

- **Yük dağıtmak için önerilen anahtar: `ip+yol`** (2,698 → 1,253). Ayrıca bir N parametresi gerektirmez.
- Bedeli: sıra garantisi bölüm içindedir; `ip+yol` ile bir IP'nin istekleri farklı bölümlere dağılır, yalnızca aynı (IP, yol) çifti sıralı kalır. IP bazlı oturum analizi gerekirse bu kayıptır.
- Akış tarafındaki iki soru (son 5 dk 5xx oranı; son 5 dk en yavaş yollar) olay zamanına göre pencereli toplulaştırmadır; IP bazlı sıraya ihtiyaç duymaz.
- Sınır: üretici Kafka'ya anahtar olarak `ip` gönderiyor ve bu değiştirilmedi. `ip+yol` şu an bir öneridir, Kafka'da uygulanmış değildir.
- `ip+yol` için süre ölçümü yapılmadı; aşağıdaki önce/sonra süreleri `ip+salt` (N=9) içindir.

## 6.3 Önce/sonra ölçümü: `ip` → `ip+salt` (N=9)

Önbellek yok, her koşu S3'ten JSON okur; 1 ısınma turu sayılmadı, sıra turdan tura değiştirildi, 3 tur. İki sorgunun sonucu her turda birebir aynı (1.999 grup).

| ölçü | tur 1 | tur 2 | tur 3 | ortalama |
|---|---|---|---|---|
| düz `groupBy(ip)` | 5,088 s | 4,464 s | 4,482 s | 4,678 s |
| tuzlu, iki aşamalı | 6,011 s | 5,499 s | 6,941 s | 6,150 s |
| ham satır `repartition(ip)` + toplulaştırma | 5,040 s | 11,979 s | 8,518 s | 8,512 s |
| ham satır `repartition(ip, salt)` + toplulaştırma | 7,455 s | 11,424 s | 6,260 s | 8,379 s |
| en uzun görev, `repartition(ip)` | 0,858 s | 1,827 s | 0,956 s | 1,214 s |
| en uzun görev, `repartition(ip, salt)` | 1,449 s | 1,590 s | 0,673 s | 1,237 s |

| ölçü | düz | tuzlu (N=9) |
|---|---|---|
| ham satır bölüm dengesi, en dolu ÷ ortalama | 2,698 | 1,926 |

Kaynak: log, bölüm 2 ve 3.

Yorum:

- **Tuzlama bu işte süreyi iyileştirmedi.** Düz `groupBy` 4,678 s, tuzlu sürüm 6,150 s. Fiziksel planda shuffle'dan önce kısmi toplulaştırma (`partial_count`, `partial_sum`) var; shuffle'a ham satırlar değil, IP başına ara toplamlar gider. Tuzlu sürüm ise tuz hesabı ve fazladan bir shuffle ekliyor.
- Ham satırlar anahtara göre dağıtıldığında denge düzeliyor (2,698 → 1,926), fakat süre ve en uzun görev farkı bu koşuda belirsiz: turlar arası oynama (ör. 5,040 s ile 11,979 s) iki seçenek arasındaki farktan büyük. Bu ölçekte "tuzlama hızlandırdı" denemez.
- H3 §3.3'teki geciken düğüm etkisi bu veri boyutunda ve tek makinede süreye açık biçimde yansımadı. Süre ölçümü S3'ten JSON okumayı da içerir.
- Sonuç: kısmi toplulaştırma yapılabilen sorgularda (count, sum, avg) tuzlama gerekmez. Tuzlama veya anahtar değişimi, ham satırların anahtara göre taşındığı yerlerde (Kafka bölümü, `repartition`, join) yük dengesi için düşünülmelidir.

## 6.4 Tekrar gönderilen olay ve idempotentlik

| ölçü | değer |
|---|---|
| toplam satır | 3.000.000 |
| kirli satır | 5.949 |
| geçerli satır | 2.994.051 |
| geçerli satırlarda tam satır tekrarı | 5.989 |
| tekil geçerli olay | 2.988.062 |

Kaynak: log, bölüm 4. Üretici 5.999 tekrar bildirdi (log, 0b); bu sayı kirli kayıtların tekrarlarını da kapsar.

- Olay kimliği: `sha2(concat_ws('|', olay_zamani, ip, yontem, yol, durum, bayt, sure_ms, ajan), 256)`. Farklı kimlik sayısı tekilleştirilmiş satır sayısına eşit.
- Tekrarlar sonucu bozuyor: örneğin `/static/app.js` tekrarlı sayımda 153.782, tekil sayımda 153.455 istek (fark 327).
- Bütün geçerli veri ikinci kez teslim edilmiş gibi birleştirildiğinde (5.988.102 satır) `dropDuplicates(olay_kimligi)` yine 2.988.062 olay verdi; 1.011 yolun toplamı değişmedi.
- Sınırlar: (1) bu toplu bir benzetimdir; akışta sink'e idempotent yazma ayrıca denenecek. (2) Sekiz alanı tamamen aynı iki gerçek istek de tek sayılır; üretici bir olay kimliği göndermiyor.

## 6.5 Çoğaltma, CAP ve PACELC (gerekçe; ölçüm değildir)

### Kit ve üretim düzeni

| bileşen | kit (bu proje) | üretimde önerilen | düğüm/disk kaybında kit |
|---|---|---|---|
| Kafka | tek broker, kopya 1 (`kanit/ornek-olaylar-kafka.txt`) | kopya 3, `min.insync.replicas=2`, `acks=all`, 3 denetleyici | yazma ve okuma durur; disk giderse veri gider |
| S3 (SeaweedFS) | tek sunucu, tek kopya (`docker-compose.yml`) | birden çok erişilebilirlik bölgesine kopyalayan nesne deposu | ham veri ve tablolar erişilemez veya kaybolur |
| MongoDB | tek düğüm, replica set yok | 3 düğümlü replica set, `w: "majority"` | servis sorguları durur |
| Elasticsearch | tek düğüm (`discovery.type: single-node`) | ana düğüm seçimi için 3 düğüm, indeks başına en az 1 replica shard | arama ve pano durur |

- Çoğaltma yedek değildir: silme komutu da kopyalanır (H3 §4.4). Ham veri için ayrıca sürümleme veya yedek gerekir.
- Mutabakat kümelerinde tek sayıda düğüm seçilir (H3 §6).

### Ağ bölünmesinde C mi A mı

CAP yalnızca bölünme anı hakkındadır; "CA" diye bir seçenek yoktur (H3 §5.2). Aşağıdaki seçimler üretim düzeni içindir; tek düğümlü kitte kopyalar arası bölünme oluşmaz.

| bileşen | seçim | gerekçe | koşul |
|---|---|---|---|
| Kafka | **C** | senaryo kayıp sınırı 0; eşzamanlı kopya sayısı yetmezse yazma reddedilir, üretici yeniden dener | `acks=all` + `min.insync.replicas=2` + `unclean.leader.election.enable=false`. `acks=1` ile bu garanti yoktur |
| Elasticsearch | yazmada **C** | çoğunluğu göremeyen taraf ana düğüm seçemez ve yazmayı kabul etmez; okumalar eski kalabilir | indeks ikincil kopyadır, ham veriden yeniden kurulabilir |
| MongoDB | yazmada **C** | azınlıkta kalan eski birincil `w: "majority"` yazmayı onaylayamaz | daha zayıf `writeConcern` veya `readPreference` seçilirse davranış A tarafına kayar |

### PACELC

| bileşen | sınıf | not |
|---|---|---|
| Kafka (`acks=all`, `min.insync.replicas=2`) | PC/EC | normalde de eşzamanlı kopyaları bekler, gecikme öder; `acks=1` seçilirse "else" tarafında L'ye kayar |
| MongoDB | PA/EC | ders notu H3 §5.3'teki sınıflandırma. `w: "majority"` ile yazma yolunda bölünme davranışı C'ye yakındır; sınıf yapılandırmaya bağlıdır |
| Elasticsearch | yazmada PC/EC, aramada gecikme tercihi | yazma eşzamanlı kopyalara gider; arama tek kopyadan okur ve yenileme aralığı kadar geride olabilir. Ders notu tablosunda yok, bu bizim yorumumuz |

H3 §10'daki garanti tablosuyla uyum: kuyruk C tarafındadır (yazma durur), tüketici geri sarar, tekrar oluşabilir; bu yüzden alıcı idempotent olmalıdır (6.4).

## Kaynaklar

- BSM 461 Hafta 3 ders notu: §3.1–3.3, §4.4, §5.2, §5.3, §6, §10, §11.
- Apache Kafka Documentation — "Replication".
- Elasticsearch Reference — "Reading and writing documents".
- MongoDB Manual — "Replica Set Elections", "Write Concern".
