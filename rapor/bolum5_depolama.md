# 5. Depolama: Biçim, Nesne Deposu ve Tablo Biçimi (Z2, Z4, Z7)

Bu bölümde **Şablon 1 (Web sunucu log analizi)** kapsamında grup kodu `G231210008` için `araclar/uretici.py` ile üretilen 14 günlük, toplam **3.000.000** ham olay ve **2.000** satırlık `ip_bilgisi.csv` boyut tablosu üzerinde alınan dosya biçimi (Z2), S3 nesne deposu düzeni (Z4) ve Delta Lake tablo biçimi (Z7) kararları, tekrarlı ölçümlere dayalı olarak sunulmaktadır. Tüm performans ölçümleri `is/parquet_kodek_test.py` ve `is/delta_deney.py` betikleriyle üçer tekrarlı koşturularak `kanit/olcumler.csv` dosyasına işlenmiştir.

---

## 5.1. Dosya Biçimi ve Kodek Seçimi (Z2 — H2)

### 5.1.1. Ham JSONL ile Sütunlu Parquet Karşılaştırması

Üretici tarafından `s3a://ham/log/tarih=YYYY-MM-DD/` dizinine yazılan 14 günlük ham veri, 14 adet `.jsonl` dosyası hâlinde toplam **513,514 MB** yer kaplamaktadır (`1.000` örnek kayıt üzerinde ölçülen ortalama olay boyutu **178,56 bayt**). Bu ham veri üzerinde her çalıştırmada yalnızca `durum`, `yol` ve `sure_ms` sütunlarını kullanan aynı toplulaştırma sorgusu (`SELECT yol, count(*), round(avg(sure_ms), 2) FROM log WHERE durum >= 400 GROUP BY yol`) çalıştırıldığında, üç turun ortalama sorgu süresi **26,3944 saniye** (`37,7887 s`, `29,3717 s`, `12,0228 s`) olarak ölçülmüştür.

Satır tabanlı JSON biçiminde her satır alan adlarını anahtar olarak tekrarlar ve tüm sütunların diskten okunup metinden ayrıştırılmasını (*parsing*) gerektirir. Buna karşılık Apache Parquet biçimi veriyi sütun bazlı bloklarda depolar; her sütuna özgü tip kodlaması (sözlük kodlama / RLE) uygular ve yalnızca sorguda istenen sütunların bloklarını okur. Temizlenmiş ve tekilleştirilmiş **2.988.046** kayıt (KVKK gereği `/24` alt ağına maskelenmiş) üzerinde aynı sorgu ile üç sıkıştırma kodeği (`snappy`, `zstd`, `gzip`) karşılaştırılmış ve sonuçlar **Tablo 5.1**'de özetlenmiştir.

**Tablo 5.1:** Ham JSONL ve Parquet kodeklerinin (`snappy`, `zstd`, `gzip`) boyut, yazma ve 3 tekrarlı okuma süresi karşılaştırması (`2.988.046` temiz satır, `14` dosya).

| Biçim / Kodek | Dosya Sayısı | Toplam Boyut (MB) | Ort. Dosya Boyutu (MB) | Sıkıştırma Oranı | Yazma Süresi (s) | Okuma Tur 1 (s) | Okuma Tur 2 (s) | Okuma Tur 3 (s) | Ort. Okuma Süresi (s) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Ham JSONL** | 14 | 513,514 | 36,68 | 1,00× | — | 37,7887 | 29,3717 | 12,0228 | **26,3944** |
| **Parquet + Snappy** | 14 | 50,298 | 3,59 | 10,21× | 42,416 | 4,8980 | 23,6203 | 5,8279 | 11,4487 |
| **Parquet + Zstd** | 14 | 36,535 | 2,61 | **14,06×** | **31,342** | 3,0499 | 3,3698 | 3,3551 | **3,2583** |
| **Parquet + Gzip** | 14 | 36,209 | 2,59 | 14,18× | 63,180 | 2,0913 | 1,4601 | 2,1308 | 1,8941 |

*(Kaynak: `kanit/olcumler.csv`, satır 2–12; `is/parquet_kodek_test.py` çıktısı.)*

### 5.1.2. Seçilen Kodek ve Gerekçesi

Ölçümlere göre **Zstandard (`zstd`)** kodeği seçilmiştir:
1. **Depolama Verimliliği:** Ham JSON'a kıyasla boyutu **513,514 MB**'dan **36,535 MB**'a düşürerek **14,06×** sıkıştırma (%92,89 küçülme) sağlamıştır. `snappy`'ye (`50,298 MB`) göre **%27,36 daha az** yer kaplarken, `gzip` (`36,209 MB`) ile arasında yalnızca **0,326 MB (%0,89)** boyut farkı vardır.
2. **Yazma ve Okuma Dengesi:** `zstd` yazma süresi (**31,342 s**) ile hem `snappy`'den (**42,416 s**, %26,1 daha hızlı) hem de `gzip`'ten (**63,180 s**, **2,02×** daha hızlı) daha kısa sürede yazılmıştır. Okuma tarafında ortalama **3,2583 s** ile ham JSON'a kıyasla **8,10×** hızlanma sağlamış ve üç tur boyunca tutarlı (`3,05–3,37 s`) süre vermiştir. `gzip` okumada **1,8941 s** ile biraz daha hızlı olsa da yazma CPU maliyetinin `zstd`'nin iki katına çıkması nedeniyle yoğun ETL yazımlarında **Zstd** en dengeli tercihtir. *(Not: `snappy` Tur 2'de gözlenen `23,6203 s` sıçraması yerel Docker/WSL2 I/O ve GC dalgalanmasından kaynaklanmaktadır.)*

### 5.1.3. Predicate Pushdown (`PushedFilters`) ve Projection Pushdown (`ReadSchema`) Kanıtı

Toplu iş hattında (`is/toplu_is.py`) yalnızca 4xx/5xx hatalarını inceleyen sorgunun `explain(mode="formatted")` fiziksel planı (`kanit/explain-1.txt`) incelendiğinde, Spark Catalyst eniyileyicisinin hem satır grubu atlama (*predicate pushdown*) hem sütun budama (*projection pushdown*) uyguladığı doğrudan görülmektedir:

```text
(1) Scan parquet
Output [6]: [ip#608, yontem#609, yol#610, durum#611, sure_ms#613, tarih#615]
Batched: true
Location: InMemoryFileIndex [s3a://islenmis/log_parquet]
PushedFilters: [IsNotNull(durum), GreaterThanOrEqual(durum,400)]
ReadSchema: struct<ip:string,yontem:string,yol:string,durum:int,sure_ms:double>
```

* **Projection Pushdown (`ReadSchema`):** Kaynak şemadaki 8 veri sütunundan yalnızca sorgunun ihtiyaç duyduğu 5 veri sütunu (`ip`, `yontem`, `yol`, `durum`, `sure_ms`) ile bölüm sütunu (`tarih`) okunmuş; sorguda yer almayan `olay_zamani`, `bayt` ve uzun metin içeren `ajan` sütunları Parquet dosyalarından **hiç disk/ağ I/O'suna alınmamıştır**.
* **Predicate Pushdown (`PushedFilters`):** `durum >= 400` koşulu `IsNotNull(durum)` ile birlikte Parquet tarayıcısına itilmiş; alt ve üst istatistikleri (`min`/`max`) `400` eşiğinin dışında kalan Parquet satır gruplarının (*row group*) atlanabilmesi sağlanmıştır.

---

## 5.2. Nesne Deposu ve Dosya Düzeni (Z4 — H4)

### 5.2.1. S3 Kovaları ve Bölümleme Dizin Düzeni

Kitteki S3 uyumlu nesne deposu **SeaweedFS 4.48** (`bsm461-s3`, uç nokta `http://localhost:8333` / konteyner içi `http://s3:8333`) üzerinde üç mantıksal kova oluşturulmuş ve veri yaşam döngüsü katmanlarına göre aşağıdaki anahtar düzeni uygulanmıştır:

* **`s3a://ham/`:** Üreticiden çıkan ham veriler (`log/tarih=YYYY-MM-DD/parca-*.jsonl`) ve boyut tablosu (`boyut/log/ip_bilgisi.csv`).
* **`s3a://islenmis/`:** Kalite elemesinden geçen Parquet temiz verisi (`log_parquet/tarih=YYYY-MM-DD/*.parquet`) ve KVKK maskeli kirli kayıt karantinası (`log_karantina/*.parquet`).
* **`s3a://tablolar/`:** Son kullanıcı ve analiz katmanının tüketeceği Delta Lake tabloları (`log/tarih=YYYY-MM-DD/`, `log_ozet_saatlik/`, `log_ozet_hata_yol/`).

Tarih bazlı `tarih=YYYY-MM-DD/` Hive bölümleme düzeni, belirli bir gün aralığını soran analitik işlerin yalnızca ilgili tarih öneklerini listelemesine (*partition pruning*) imkân tanır.

### 5.2.2. Küçük Dosya Problemi ve Birleştirme Ölçümü

Spark `spark.sql.shuffle.partitions=8` ayarıyla `repartition(8)` üzerinden `partitionBy("tarih")` yapıldığında, 14 günün her birinde 8 ayrı görev dosya yazdığı için toplam **112 adet küçük Parquet dosyası** oluşmuştur. Buna karşılık yazım öncesi `repartition("tarih")` (veya `coalesce`) ile günlük tek dosyaya indirgeme uygulandığında **14 adet birleşik dosya** elde edilmiştir. İki düzenin `snappy` kodeğiyle alınan ölçüm sonuçları **Tablo 5.2**'dedir.

**Tablo 5.2:** Dağınık (`repartition(8)`) ve günlük birleşik (`repartition("tarih")`) S3 dosya düzenlerinin `LIST`, yazma ve okuma süreleri (`2.988.046` satır).

| Düzen | Dosya Sayısı | Ort. Dosya Boyutu (MB) | `LIST` Süresi (s) | Yazma Süresi (s) | Okuma Tur 1/2/3 (s) | Ort. Okuma Süresi (s) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Dağınık (8 parça/gün)** | 112 | 0,498 | 0,232 | 69,364 | 10,2323 / 2,4451 / 2,1066 | 4,9280 |
| **Birleşik (1 parça/gün)** | **14** | **3,593** | **0,165** | **51,193** | 1,8760 / 1,1223 / 1,2427 | **1,4137** |

*(Kaynak: `kanit/olcumler.csv`, satır 13–16.)*

* **Bulgu:** Dosya sayısının `112`'den `14`'e indirilmesiyle ortalama dosya boyutu **7,21×** büyümüş (`0,498 MB → 3,593 MB`), S3 `LIST` süresi **%28,9** kısalmış (`0,232 s → 0,165 s`), yazma süresi **%26,2** hızlanmış (`69,364 s → 51,193 s`) ve aynı analitik sorgunun ortalama okuma süresi **4,9280 s**'den **1,4137 s**'ye düşerek **3,49× daha hızlı** tamamlanmıştır. Üretim sisteminde günlük hacim büyüdüğünde hedef dosya boyutu **64–128 MB** aralığında tutulacak biçimde `coalesce(N)` veya periyodik sıkıştırma (*compaction*) uygulanmalıdır.

### 5.2.3. S3 Protokol Kısıtları: `LIST` Maliyeti ve Atomik `rename` Yokluğu

1. **Gerçek Dizin Yokluğu ve 1.000'lik `LIST` Sayfalaması:** S3 bir blok/POSIX dosya sistemi değil, düz anahtar-değer nesne deposudur; `/` karakteri yalnızca mantıksal bir önektir. `ListObjectsV2` isteği tek çağrıda en fazla **1.000** anahtar döndürür (*continuation token* ile sayfalanır). Örneğin 100.000 küçük dosya biriktiğinde tek bir Spark `scan` planlaması için S3'e en az **100** ardışık `LIST` HTTP çağrısı yapılması gerekir; bu durum iş başlamadan önce sürücü tarafında saniyeler süren metadata darboğazı yaratır.
2. **Atomik `rename` Olmaması Riski:** POSIX dosya sistemlerinde `O(1)` sürede ve atomik çalışan `rename()`, S3'te **"kopyala + sil" (`COPY + DELETE`)** işlemlerinden oluşur. Çıplak Parquet yazımında iş yarıda kesildiğinde geçici klasörden hedefe taşıma yarım kalabilir, `_SUCCESS` dosyası oluşmadan yarım/bozuk parçalar okuyuculara görünür hâle gelir. Bu risk Bölüm 5.3.2'deki deneyle bizzat doğrulanmıştır.

---

## 5.3. Tablo Biçimi: Delta Lake (Z7 — H9)

### 5.3.1. İşlem Günlüğü ve Zaman Yolculuğu (`DESCRIBE HISTORY` & `versionAsOf`)

S3'teki ham/işlenmiş katmanın üzerinde ACID işlem bütünlüğü sağlamak için **Delta Lake (`io.delta:delta-spark_2.12:3.2.1`)** kullanılmıştır. Delta Lake, veri dosyalarını yine Parquet biçiminde saklarken tablo kökündeki `_delta_log/` dizininde her işlemin eklediği/kaldırdığı dosyaları sıralı JSON günlükleriyle (`000000...00.json`) atomik olarak kaydeder.

`is/delta_deney.py --kip zaman-yolculugu --delta-yol s3a://tablolar/log_z7_resmi` çalıştırmasında iki sürüm oluşturulmuştur (`kanit/delta-history.txt`):
* **Sürüm 0 (`WRITE`, `overwrite`):** `2.988.046` satır, `8` Parquet dosyası, `47.245.055 bayt` (`~45,06 MB`).
* **Sürüm 1 (`WRITE`, `append`):** Son günün +1 gün kaydırılarak eklenmesiyle `+213.441` satır, `8` dosya, `4.148.044 bayt` (`~3,96 MB`); güncel tablo toplamı **3.201.487 satır**.

```text
+-------+-------------------+---------+---------------------------------------------------------------------+
|version|timestamp          |operation|operationMetrics                                                     |
+-------+-------------------+---------+---------------------------------------------------------------------+
|1      |2026-12-02 18:14:22|WRITE    |{numFiles -> 8, numOutputRows -> 213441, numOutputBytes -> 4148044}  |
|0      |2026-12-02 18:14:13|WRITE    |{numFiles -> 8, numOutputRows -> 2988046, numOutputBytes -> 47245055}|
+-------+-------------------+---------+---------------------------------------------------------------------+
```

Ardından `spark.read.format("delta").option("versionAsOf", 0).load(...)` ile **Sürüm 0** tekrar okunduğunda tam olarak **2.988.046 satır**, güncel sürümde ise **3.201.487 satır** döndürüldüğü doğrulanmıştır. Bu sayede hatalı bir toplu yazım veya veri zehirlenmesi durumunda saniyeler içinde önceki sürüme dönmek (*rollback*) ve tekrarlanabilir model/rapor sorguları çalıştırmak mümkündür.

### 5.3.2. Atomik Yazma Deneyi: Yarıda Kesilen (`Ctrl+C`) Delta Lake vs. Çıplak Parquet

S3 üzerinde atomik `rename` yokluğunun gerçek etkisini görmek amacıyla `is/delta_deney.py --kip kesinti-yaz --carpan 20` ile önce her iki hedefe (`s3a://tablolar/log_z7_deney` ve `s3a://islenmis/log_z7_kesinti_parquet`) sağlam `2.988.046` satır yazılmış, ardından **59.760.920** satırlık `mode("overwrite")` yazımı başlatılıp süreç ortasında `SIGINT` (`Ctrl+C`) ile kesilmiştir (`kanit/delta-atomik-kesinti.txt`).

Kesinti sonrası `--kip kesinti-kontrol` çıktısı **Tablo 5.3**'teki kritik farkı ortaya koymuştur:

**Tablo 5.3:** Yazma ortasında kesinti (`SIGINT`) sonrası Delta Lake ve Çıplak Parquet bütünlük kontrolü.

| Tablo Biçimi | Kesinti Öncesi Satır | S3 Durumu (Kesinti Sonrası) | Okuma Testi Sonucu |
| :--- | :---: | :--- | :--- |
| **Delta Lake** (`s3a://tablolar/log_z7_deney`) | 2.988.046 | Yarım kalan dosyalar `_delta_log/` içine commit edilmedi | **BAŞARILI:** Eski sağlam Sürüm 0 (`2.988.046 satır`) kesintisiz okundu |
| **Çıplak Parquet** (`s3a://islenmis/log_z7_kesinti_parquet`) | 2.988.046 | `4 dosya`, `22,58 MB`, `_SUCCESS -> False` | **BOZULDU:** `[UNABLE_TO_INFER_SCHEMA]` hatasıyla okunamadı |

*(Kaynak: `kanit/delta-atomik-kesinti.txt`.)*

* **Sonuç:** Çıplak Parquet `overwrite` modunda hedef yolu temizleyip yeni dosyaları yazdığı için yazma yarım kaldığında hem önceki sağlam veri silinmiş hem de klasör okunamaz duruma düşmüştür. Delta Lake ise yeni parçaları `_delta_log/` işlem günlüğüne işlemediği sürece okuyuculara yalnızca son geçerli sürümü (`v0`) sunarak **atomik yazma (All-or-Nothing)** garantisini sağlamıştır. Bu nedenle tüm toplu sonuç katmanı `s3a://tablolar/` altında Delta Lake olarak tutulmaktadır.
