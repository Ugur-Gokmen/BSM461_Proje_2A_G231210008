# Ortak Bölümlere Kişi 1 Katkıları (Z0, Z11, Z12 & Katkı Beyanı)

Bu dosya, Kişi 1'in raporun ortak yazılan bölümlerine (**Bölüm 3: Z0 Mimari**, **Bölüm 11: Z11 Kırılma Deneyi**, **Bölüm 12: Z12 YZ Beyanı**, **Bölüm 13: Katkı Beyanı** ve **Ekler**) doğrudan kopyalanabilecek katkısını içerir.

---

## A. Bölüm 3 (Z0 — Mimari & Garanti Tablosu) Katkısı

### Kullanılan Ürün ve Sürüm Bilgileri (Soğuk Yol / Depolama & Toplu Hat)
* **Nesne Deposu:** SeaweedFS `4.48` (`chrislusf/seaweedfs:4.48`, S3 uç noktası `http://localhost:8333` / `http://s3:8333`)
* **Toplu İşleme Motoru:** Apache Spark `3.5.3` (`apache/spark:3.5.3-scala2.12-java17-python3-ubuntu`, Scala `2.12`, Java `17`, `local[*]`)
* **S3 Bağlayıcısı & Tablo Biçimi:** `hadoop-aws:3.3.4` (S3A) ve Delta Lake `3.2.1` (`io.delta:delta-spark_2.12:3.2.1`)

### Z0 Garanti Tablosu (Kişi 1 Okları)

| Ok (Akış Yolu) | ① Kaç Kopya? (Kit vs Üretim) | ② Sıra Garantisi | ③ Ağ Bölünmesi / Arızada Ne Olur? |
| :--- | :--- | :--- | :--- |
| **Üretici → S3 Ham (`s3a://ham/`)** | **Kit:** 1 SeaweedFS düğümü (`s3-veri` birimi, çoğaltma yok) · **Üretim:** 3+ Erişilebilirlik Alanına (AZ) replikasyonlu S3 (`RF ≥ 3`) | Küresel sıra yok; yalnızca `tarih=YYYY-MM-DD/` öneki altında günlük parçalar hâlinde yazılır. | Tek düğümlü SeaweedFS çöktüğünde veya ağ bölündüğünde S3 yazma ve `LIST` istekleri tamamen durur (`EndpointConnectionError`). İstemci yeniden yükleme yaptığında parça dosya adları deterministik/üzerine yazılabilir olduğu için idempotentlik korunur. |
| **S3 Ham → Spark Toplu → Parquet / Delta (`s3a://tablolar/`)** | **Kit:** SeaweedFS tek kopya + Delta `_delta_log/` · **Üretim:** Çoklu AZ S3 + Delta ACID işlem günlüğü + dağıtık Spark kümesi | Dosyalar arası okuma sırası yoktur; Delta `_delta_log/` içinde kesin artan **işlem sürüm sırası** (`v0, v1, ...`) vardır. | Executor/görev çökerse Spark RDD soy ağacı (*lineage*) üzerinden yalnızca düşen görevi yeniden hesaplar. Yazma ortasında kesinti olursa (`Ctrl+C`), `_delta_log/` güncellenmediği için okuyan sistemler önceki sağlam sürümü (`v0`) görmeye devam eder (Z7 deneyi ile kanıtlandı). |

### Kit Sadeleştirmeleri ve Üretim Karşılıkları (Kişi 1 Kapsamı)
* **Tek Düğümlü SeaweedFS:** Kitte tek konteyner üzerinde çoğaltmasız çalışır (`volume` ve `master` tek süreçte); disk/konteyner kaybı veriye erişimi keser. Üretimde çoklu sunucu/AZ replikasyonu (`replication=010` veya bulut S3) gerekir.
* **Tek Makine Spark (`local[*]`):** Sürücü ve yürütücü aynı JVM içinde koşar (`spark.sql.shuffle.partitions=8`); 3 milyon satırda varsayılan `1g` heap sınırında %95 bellek uyarısı verdiği için `--driver-memory 2g` kullanılmıştır. Üretimde YARN/Kubernetes üzerinde ayrık driver + multi-executor küme gerekir.

---

## B. Bölüm 11 (Z11 — "Bu Sistem Nerede Kırılır?") Katkısı

### Z11 Kırılma Noktaları Tablosu (Kişi 1 Satırları)

| Bileşen / Senaryo | Tetikleyen Olay | Neye Bakınca Görüldü? (Belirti & Kanıt) | Gerçek Üretim Çözümü |
| :--- | :--- | :--- | :--- |
| **1. S3 Nesne Deposu Kesintisi** *(Gerçek Deney Yapıldı)* | Çalışan sistemde `docker compose stop s3` ile SeaweedFS durduruldu. | `dogrula.py` içinde S3 `EndpointConnectionError` ve DuckDB `IOException` verdi; Spark varsayılan S3A ayarlarında **>180 s sessizce takıldı** (`kanit/kirilma-deneyi-s3.txt`). | Çoklu AZ replikasyonlu S3/SeaweedFS kümesi kurmak; Spark S3A'da `attempts.maximum` / `retry.limit` değerlerini SLA'ya göre sınırlayıp fail-fast alarm üretmek. |
| **2. Sürücü Bellek Baskısı (OOM Riski)** | 3M satırda `.cache()` + 8 Parquet yazıcısının varsayılan `1g` driver belleğinde çalıştırılması. | Spark konsolunda `WARN MemoryManager: Total allocation exceeds 95.00% (1,020,054,720 bytes)` uyarısı ve `snappy` Tur 2'de `23,62 s` gecikme sıçraması. | Dağıtık executor kümesi kullanmak, `--driver-memory` boyutunu artırmak (ör. `2g+`) ve yalnızca daraltılmış ara sonuçları önbelleğe almak. |
| **3. S3 Küçük Dosya ve Kesilen Parquet Yazımı** | `repartition(8)` ile günde çok sayıda küçük dosya üretilmesi veya `overwrite` sırasında işlemin kesilmesi. | `112` küçük dosyada okuma **3,49×** yavaşladı (`4,928 s`); kesilen çıplak Parquet `UNABLE_TO_INFER_SCHEMA` ile bozuldu (`kanit/delta-atomik-kesinti.txt`). | Hedef katmanda mutlaka Delta Lake (`_delta_log`) kullanmak, yazım öncesi `coalesce`/`repartition("tarih")` ve periyodik `OPTIMIZE` uygulamak. |

### Kırılma Deneyi: S3 Nesne Deposu Kesintisi (`kanit/kirilma-deneyi-s3.txt`)

1. **Deney ve Tetikleyici:** Çekirdek yığın (`kafka`, `s3`, `spark`, `araclar`) ayaktayken `docker compose stop s3` komutuyla SeaweedFS nesne deposu (`http://s3:8333`) kesintiye uğratılmıştır.
2. **Gözlenen Belirtiler ve Log Kanıtları:**
   * `docker compose exec araclar python araclar/dogrula.py` çalıştırıldığında akış kuyruğu **Kafka** etkilenmeden çalışmaya devam ederken (`✅ Kafka · yaz → oku`), depolama ve analitik sorgu katmanları **1 çıkış koduyla** hata vermiştir:
     ```text
     ✅  Kafka  · yaz → oku                 yazılan mesaj geri okundu
     ❌  S3     · kovalar ve yaz → oku      EndpointConnectionError: Could not connect to the endpoint URL: "http://s3:8333/"
     ❌  DuckDB · s3:// üzerinden Parquet   IOException: IO Error: Could not establish connection error for HTTP HEAD to 'http://s3:8333/islenmis/_dogrulama/duckdb.parquet'
     ```
   * **Spark S3A Sessiz Takılma vs. Fail-Fast:** `is/toplu_is.py --sablon log` varsayılan S3A ayarlarıyla başlatıldığında S3A yeniden deneme/bekleme döngüsü nedeniyle **180 saniyeden uzun süre hiç hata döndürmeden takılı kalmıştır**. Bu durum üretimde iş kuyruğu tıkanmasına ve senaryo kartındaki `≤120 s` uyarı/izleme bütçesinin sessizce aşılmasına yol açar. İstemci tarafında `fs.s3a.retry.limit=1`, `fs.s3a.attempts.maximum=1`, `fs.s3a.retry.interval=500ms`, `fs.s3a.connection.timeout=2000` parametreleri verilerek tekrar çalıştırıldığında ise anında yakalanabilir hata üretilmiştir:
     ```text
     org.apache.hadoop.fs.s3a.AWSClientIOException: getFileStatus on s3a://ham/log:
     com.amazonaws.SdkClientException: Unable to execute HTTP request: s3
     Caused by: java.net.UnknownHostException: s3
     ```
3. **Toparlanma ve Üretim Çözümü:**
   * Deney sonunda `docker compose up -d` ile `bsm461-s3` tekrar `Healthy` duruma getirilmiş ve `dogrula.py` ile tüm çekirdek servislerin (`Kafka`, `S3`, `DuckDB`) yeniden yeşil (`✅`) döndüğü doğrulanmıştır.
   * **Üretimde Alınacak Önlem:** (a) Tek nokta arızasını (SPOF) kaldırmak için çoklu AZ replikasyonlu S3/SeaweedFS kümesi kurmak, (b) Spark işlerinde S3A yeniden deneme tavanını sınırlayarak sessiz beklemek yerine hızlı alarm (*fail-fast + alerting*) üretmek, (c) kesinti sırasında sıcak katmandaki **Kafka** saklama (*retention*) süresini yeterli tutarak kesinti bittiğinde Delta ve Spark checkpoint üzerinden **0 kayıt kaybıyla** toparlanmak.

---

## C. Bölüm 12 (Z12 — Yapay Zekâ Beyanı) & Bölüm 13 (Katkı Beyanı) için Kişi 1 Taslağı

* **Yapay Zekâ Kullanım Notu (Kişi 1):** PySpark kod iskeletlerinin (`is/toplu_is.py`, `is/parquet_kodek_test.py`, `is/delta_deney.py`, `is/z5_join_olcum.py`) hazırlanması, `docker-compose.yml` SeaweedFS sağlık kontrolü (`127.0.0.1:9333`) IPv6 hatasının teşhisi ve rapor taslağının yapılandırılması aşamalarında yapay zekâ asistanından destek alınmıştır. Tüm ölçüm betikleri bizzat Docker/Spark ortamında 3.000.000 satırlık `G231210008` verisiyle çalıştırılmış, Spark UI ekran görüntüleri alınmış ve rapordaki her sayı `kanit/olcumler.csv` ve kanıt metinleriyle birebir doğrulanmıştır.
* **Kişi 1 Teknik Katkı Özeti (Uğur Gökmen — `Ugur-Gokmen`):**
  * Ortam kurulumu, `.wslconfig` RAM yapılandırması ve `docker-compose.yml` SeaweedFS sağlık kontrolü düzeltmesi (`kanit/ortam.png`).
  * `G231210008` grubu için 3.000.000 satırlık ham veri + 2.000 satırlık boyut verisi üretimi; Z2 kodek (`snappy`, `zstd`, `gzip`) ve Z4 küçük dosya birleştirme ölçümleri (`is/parquet_kodek_test.py`).
  * Z5 PySpark toplu iş hattı (`is/toplu_is.py`), `SortMergeJoin` vs `BroadcastHashJoin` 3 tekrarlı performans ölçümü (`is/z5_join_olcum.py`), `explain()` plan analizi (`kanit/explain-1.txt`, `explain-2-sortmerge.txt`) ve Spark UI kanıtları (`kanit/spark-ui-*.png`).
  * Z7 Delta Lake zaman yolculuğu ve `SIGINT` yarıda kesme atomik yazma deneyi (`is/delta_deney.py`, `kanit/delta-history.txt`, `kanit/delta-atomik-kesinti.txt`).
  * Z11 S3 kesintisi kırılma deneyi (`kanit/kirilma-deneyi-s3.txt`) ve Rapor Bölüm 5 & Bölüm 7 yazımı.
