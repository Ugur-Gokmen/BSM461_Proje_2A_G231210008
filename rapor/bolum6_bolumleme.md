# Bölüm 6 — Bölümleme, sıcak nokta, çoğaltma ve tutarlılık (Z3)

Grup G231210008, Şablon 1 (web sunucu logu). Ölçümler tek makinede, tek Spark konteynerinde (`local[*]`, 8 shuffle bölümü, AQE kapalı) alındı; süreler küme süresi değildir. Kaynak: `kanit/bolumleme-olcum.log`, `kanit/olcumler.csv` (bileşen Z3).

## 6.1 Ne yaptık

14 günlük 3.000.000 satırlık ham log üzerinde, bir bölüm anahtarının yükü ne kadar dengeli dağıttığını ölçtük. Ölçüt: en dolu bölümün satır sayısı ÷ bölüm başına ortalama satır. Bu oran 1,5'in üzerindeyse bölümde sıcak nokta var kabul ettik. Beş aday anahtarı aynı veri üzerinde, `pmod(hash(anahtar), 8)` ile 8 bölüme dağıtarak karşılaştırdık.

Tablo 6.1 — Aday bölüm anahtarları (8 bölüm, 2.994.051 geçerli satır)

| anahtar | farklı değer | en büyük anahtarın payı | en dolu ÷ ortalama | sıcak nokta |
|---|---|---|---|---|
| `ip` | 1.999 | %27,842 | 2,698 | var |
| `yol` | 1.011 | %5,155 | 1,663 | var |
| `tarih` | 14 | %7,144 | 2,286 | var |
| `ip+yol` | 242.777 | %1,439 | 1,253 | yok |
| `ip+salt` (N=9) | 17.975 | %3,112 | 1,926 | var |

Kaynak: `kanit/bolumleme-olcum.log`, bölüm 1.

## 6.2 Neden böyle, alternatifler

**`ip`.** Üretici Kafka'ya anahtar olarak `ip` gönderiyor. Tek bir IP satırların %27,842'sini üretiyor ve en dolu bölümde 1.009.659 satır var. Bir IP'nin olayları tek bölümde sıralı kalır (oturum analizi için iyi), ama yük dengesizdir.

**`tarih`.** 14 değer 8 bölüme düzensiz oturdu ve bir bölüm boş kaldı. Akışta o an gelen olayların hepsi aynı güne ait olacağından yazma yükü tek bölümde toplanır. `tarih`'i yalnızca S3 klasör düzeni (günlük bölümleme) için kullandık, yük dağıtma anahtarı olarak reddettik.

**`yol`.** En büyük yolun payı yalnızca %5,155 olduğu halde oran 1,663: az sayıda sık kullanılan yol bölümleri şişiriyor.

**Tuzlama (`ip+salt`).** Tuz, olayın 8 alanından hesaplanan deterministik bir değerdir (`pmod(xxhash64(...), N)`), rastgele değildir; tekrar gönderilen aynı olay aynı parçaya düşer. N'yi ölçümden önce kurala bağladık: en yoğun IP'nin her parçası ortalama bölüm yükünün en fazla 1/4'ü olsun, `N = max(2, ceil(p×8×4))`; p = 0,27842 için N = 9. Sonuç 1,926: iyileşme var, ama 1,5'in altına inmedi. Duyarlılık için N=18 (1,307) ve N=36 (1,273) de ölçüldü; N=9 hedefe uysun diye değiştirilmedi.

**`ip+yol`.** Dağılım açısından en iyi aday (2,698 → 1,253) ve ayrıca N parametresi gerektirmiyor. Bedeli: bir IP'nin istekleri farklı bölümlere dağılır, sıra garantisi yalnızca aynı (IP, yol) çifti için kalır. Akış tarafındaki iki sorumuz (son 5 dk 5xx oranı, son 5 dk en yavaş yollar) olay zamanına göre pencereli toplulaştırmadır ve IP bazlı sıraya ihtiyaç duymaz. Bu nedenle **yük dağıtmak için `ip+yol` öneriyoruz**. Sınır: üretici anahtar olarak `ip` göndermeye devam ediyor, `ip+yol` Kafka'da uygulanmış değil, ekip kararına bırakıldı; `ip+yol` için süre ölçümü yapılmadı.

## 6.3 Önce/sonra ölçümü

`ip` düz `groupBy` ile `ip+salt` iki aşamalı toplulaştırma karşılaştırıldı. Önbellek yok, her tur S3'ten JSON okur, 1 ısınma turu sayılmadı, a/b sırası turdan tura değişti, 3 tur; iki sorgunun sonucu her turda birebir aynıydı (1.999 grup).

Tablo 6.2 — Düz ve tuzlu toplulaştırma süresi (3 tur)

| ölçü | tur 1 | tur 2 | tur 3 | ortalama |
|---|---|---|---|---|
| düz `groupBy(ip)` | 5,088 s | 4,464 s | 4,482 s | 4,678 s |
| tuzlu, iki aşamalı | 6,011 s | 5,499 s | 6,941 s | 6,150 s |
| ham satır `repartition(ip)` + toplulaştırma | 5,040 s | 11,979 s | 8,518 s | 8,512 s |
| ham satır `repartition(ip, salt)` + toplulaştırma | 7,455 s | 11,424 s | 6,260 s | 8,379 s |

Kaynak: `kanit/bolumleme-olcum.log`, bölüm 2 ve 3.

**Tuzlama bu işte süreyi iyileştirmedi** (4,678 s → 6,150 s). Nedeni fiziksel planda: Spark shuffle'dan önce kısmi toplulaştırma (`partial_count`, `partial_sum`) yapıyor, shuffle'a ham satırlar değil IP başına ara toplamlar gidiyor; sıcak nokta zaten büyük ölçüde gizleniyor. Tuzlu sürüm ise tuz hesabı ve fazladan bir shuffle ekliyor. Ham satırlar anahtara göre taşındığında denge düzeliyor (2,698 → 1,926) ama süre farkı belirsiz: turlar arası oynama (5,040 s ile 11,979 s) iki seçenek arasındaki farktan büyük. Sonuç: count/sum/avg gibi kısmi toplulaştırma yapılabilen sorgularda tuzlama gerekmez; yük dengesi sorunu ham satırın anahtara göre taşındığı yerlerde (Kafka bölümü, `repartition`, join) ortaya çıkar. Bu ölçek ve tek makinede ölçtük; "tuzlama hızlandırdı" demiyoruz.

## 6.4 Tekrar gönderilen olay ve idempotentlik

Tablo 6.3 — Kirli ve tekrar sayıları

| ölçü | değer |
|---|---|
| toplam satır | 3.000.000 |
| kirli satır | 5.949 |
| geçerli satır | 2.994.051 |
| geçerli satırlarda tam satır tekrarı | 5.989 |
| tekil geçerli olay | 2.988.062 |

Kaynak: `kanit/bolumleme-olcum.log`, bölüm 4.

Olay kimliği 8 alanın SHA-256 özetidir; farklı kimlik sayısı tekil satır sayısına eşit çıktı. Tekrarlar sonucu bozuyor: `/static/app.js` tekrarlı sayımda 153.782, tekil sayımda 153.455 istek (fark 327). Bütün geçerli veri ikinci kez teslim edilmiş gibi birleştirilip (5.988.102 satır) `dropDuplicates(olay_kimligi)` uygulandığında yine 2.988.062 olay çıktı ve 1.011 yolun toplamı değişmedi: kimlik üzerinden tekilleştirme idempotenttir. Sınırlar: bu toplu bir benzetimdir (akışta sink'e idempotent yazma Bölüm 8'de ölçüldü); sekiz alanı tamamen aynı iki gerçek istek de tek sayılır, çünkü üretici ayrı bir olay kimliği göndermiyor.

## 6.5 Çoğaltma, CAP ve PACELC (gerekçe; ölçüm değildir)

Kitte her bileşen tek düğümdür; kopyalar arası bölünme kitte oluşmaz. Aşağıdakiler üretim düzeni için gerekçedir.

Tablo 6.4 — Kit düzeni, üretim önerisi ve ağ bölünmesinde seçim

| bileşen | kit | üretimde önerilen | bölünmede seçim (CAP) | PACELC |
|---|---|---|---|---|
| Kafka | tek broker, kopya 1 | kopya 3, `min.insync.replicas=2`, `acks=all` | **C**: kayıp sınırı 0; yeterli kopya yoksa yazma reddedilir | PC/EC (`acks=1` ile L'ye kayar) |
| S3 (SeaweedFS) | tek sunucu, tek kopya | çok erişilebilirlik bölgeli nesne deposu | ölçülmedi | — |
| MongoDB | tek düğüm | 3 düğümlü replica set, `w: "majority"` | yazmada **C** (yapılandırmaya bağlı) | PA/EC (ders notu sınıfı; `majority` ile C'ye yakın) |
| Elasticsearch | tek düğüm | 3 düğüm, en az 1 replica | yazmada **C**; okuma eski kalabilir | yazmada PC/EC (bizim yorumumuz) |

Çoğaltma yedek değildir: silme komutu da kopyalanır; ham veri için ayrıca sürümleme veya yedek gerekir. Kuyruk C tarafında olduğundan tüketici geri sarınca tekrar oluşabilir, bu yüzden alıcı idempotent olmalıdır (6.4).
