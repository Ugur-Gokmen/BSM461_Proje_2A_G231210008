# BSM 461 Büyük Veriye Giriş — Şablon 1 (Web Sunucu Log Analizi ve Pano) 3 Kişilik Proje Planı

> **Not — Kaynak Sınırları ve Açık Varsayımlar:**
> 1. Bu plan, **Dönem Projesi Ödev Yönergesi** ve **Hafta 1–6 ders notları** esas alınarak hazırlanmıştır; **Hafta 7–11 ders notları** (Spark II/AQE, H8 NoSQL/Arama, H9 Delta Lake, H10 Kafka, H11 Akış İşleme) ve **`sumeyyekaynak/bsm461-proje-kit`** deposunun canlı kaynak kodları bu plan hazırlanırken doğrudan incelenememiştir.
> 2. Bu nedenle H7–H11 kapsamındaki ayrıntılar (Z6, Z7, Z8, Z9) için **Ödev Yönergesi (Bölüm 2, 3, 4, 7, 12)** ve **H1–H6 ders notlarındaki ileri atıflar** esas alınmıştır.
> 3. Kesinleştirilemeyen ayrıntılar (ör. `ip_bilgisi.csv` sütun adları, `docker-compose.yml` servis/port/profil adları, `toplu_is.py` ve `akis_iskelet.py` içindeki `# TODO` satırları, Elasticsearch varsayılan indeks/portu) planda **`[Varsayım]`** olarak işaretlenmiştir; **İlk Gün (Aşama 1–2)** kiti klonlayıp inceledikten sonra güncellenecektir.
> 4. Plan tarihi **2 Aralık 2026** olarak alınmış ve yönergedeki kesin teslim tarihi olan **11 Aralık 2026 Cuma, 23:59**'a göre 10 günlük yoğun çalışma takvimine oturtulmuştur (daha erken başlanması hâlinde aynı oturumlar haftalara yayılabilir).

---

## 1. Projenin Özeti ve Hedefi

Bir e-ticaret sitesinin web sunucularından üretilen istek loglarını (`olay_zamani`, `ip`, `yontem`, `yol`, `durum`, `bayt`, `sure_ms`, `ajan`) ve IP boyut tablosunu (`ip_bilgisi.csv`: ülke, kurum türü) işleyen **uçtan uca bir büyük veri hattı** kurulacaktır.

Sistem yalnızca "çalışan bir boru hattı" kurmayı değil, dersin üç temel ölçütünü sağlamayı hedefler:
1. **Kurmak:** Sıcak yol (Kafka → Spark Structured Streaming → servis deposu / Elasticsearch + Kibana) ile gerçek zamanlı 5xx hata patlaması ve yavaşlık tespiti; soğuk yol (S3/SeaweedFS → Parquet → Spark Toplu İşleme → Delta Lake → analiz/servis) ile geçmişe dönük analiz ve arama.
2. **Gerekçelendirmek:** Ölçek (Z1), dosya biçimi ve kodek (Z2), bölüm anahtarı ve sıcak nokta/tuzlama (Z3), S3 düzeni (Z4), Spark yürütme planı ve join/performans seçimi (Z5), servis deposu (Z6), tablo biçimi (Z7), watermark/teslim garantisi (Z8), Elasticsearch analizörü ve Kibana panosu (Z9) kararlarının her birini **`kanit/olcumler.csv`** içindeki tekrarlı ölçümlere ve hesaplara dayandırmak.
3. **Kırmak (Notun %20'si):** Sistemin hangi yükte, gecikmede veya bileşen arızasında kırılacağını önceden belirlemek, en az birer somut kırılma deneyini gerçek ortamda çalıştırıp gözlemlemek ve üretim ortamı için çözüm önermek (Z11).

---

## 2. Ödev Yönergesinden Çıkarılan Zorunlu Gereklilikler

### 2.1. Zorunlu Bileşenler (Z0–Z12) ve Uygulama / Kanıt Karşılıkları

| Kod | Bileşen (Ders Bağı) | Puan | Zorunlu Uygulama Görevleri | Zorunlu Çıktı ve Kanıtlar |
| :--- | :--- | :---: | :--- | :--- |
| **Z0** | Mimari şema ve garanti tablosu (H1–H11) | 8 | Omurga şemasını ürün/sürüm adlarıyla doldurma; her ok için (1) kaç kopya, (2) sıra garantisi, (3) bölünmede ne olur sorularını yanıtlama; kitin tek-makine sadeleştirmelerini (tek Kafka, tek kopya, güvenlik kapalı) ve üretim karşılıklarını yazma. | Rapor Bölüm 3, Sunum Slayt 1 (taslak Adım 5, final Adım 15). |
| **Z1** | Ölçek ve eşik kararı (H1) | 3 | `senaryo.py` kartından ortalama hız, tepe çarpanı, saklama gününü alma; bir JSON olayının ortalama baytını ölçme; günlük/toplam ham boyut ve Parquet boyutunu hesaplama; H1 eşik tablosuna göre tek makine vs dağıtık kararı verme; **10× ve 100×** ölçekte ilk tıkanacak bileşeni ve mimari değişimi tartışma. | `kanit/senaryo.txt`, Rapor Bölüm 4 (tüm sayılar birimli ve kaynaklı), `kanit/olcumler.csv`. |
| **Z2** | Dosya biçimi (H2) | 5 | S3'e üretilen ham JSON verisini Parquet'e çevirme; **JSON vs Parquet** boyut ve aynı sorgu süresini ölçme; **snappy, zstd, gzip** kodekleriyle boyut, yazma ve okuma süresini ölçerek seçim yapma; `explain()` üzerinden `PushedFilters` (predicate pushdown) ve `ReadSchema` (projection pushdown) kanıtlama. | `kanit/olcumler.csv`, `kanit/explain-*.txt`, Rapor Bölüm 5. |
| **Z3** | Bölümleme, çoğaltma ve tutarlılık (H3) | 7 | Aday bölüm anahtarlarını (`ip`, `yol`, `tarih`, bileşik/tuzlanmış) inceleme; Şablon 1'in bilerek ürettiği çarpık IP trafiğinde **en dolu bölüm ÷ ortalama** oranını ölçme; sıcak nokta çözümü (anahtar değişimi veya tuzlama) öncesi/sonrası ölçümü; kitteki vs üretimdeki çoğaltma düzeni; ağ bölünmesinde **C mi A mı** ve **PACELC** sınıfı; tekrar gönderilen olayda sonucun bozulmadığını (idempotentlik) kanıtlama. | `kanit/olcumler.csv`, Rapor Bölüm 6. |
| **Z4** | Nesne deposu ve dosya düzeni (H4) | 3 | SeaweedFS (`localhost:8333`) üzerinde `ham`, `islenmis`, `tablolar` kovalarında dizin/anahtar düzeni (`tarih=.../`) kurma; oluşan dosya sayısını ve ortalama boyutunu sayma (küçük dosya varsa birleştirme/`coalesce`); S3'te `LIST` (1.000'lik devam fişi) ve atomik `rename` olmaması nedeniyle yarım kalan işin riskini açıklama. | S3 dosya sayısı/boyut ölçümü (`kanit/olcumler.csv`), Rapor Bölüm 5. |
| **Z5** | Toplu işleme: Spark (H5, H6, H7) | 10 | `is/toplu_is.py` üzerinde en az 2 toplu soruyu gerçekleştirme: ham veri → temizleme → boyut tablosuyla (`s3://ham/boyut/log/ip_bilgisi.csv`) **join** → toplulaştırma → yazma; map/shuffle/reduce akışını, her `Exchange` düğümünü, itilen filtreyi ve join stratejisini (`BroadcastHashJoin` vs `SortMergeJoin`) yorumlama; en az **1 ölçülü performans kararı** (ör. broadcast join, `spark.sql.shuffle.partitions`, önbellek veya tuzlama — en az 3 tekrarlı önce/sonra ölçümü). | `kanit/explain-1.txt` (ve varsa `explain-2.txt`), `kanit/spark-ui-*.png` (`localhost:4040`), `kanit/olcumler.csv`, Rapor Bölüm 7. |
| **Z6** | Servis deposu (H8) | 4 | Toplu/akış sonuçlarını sorgulatmak üzere servis deposu seçimi (kitte **MongoDB** `--profile servis` hazır; alternatifi gerekçeli); **erişim deseni tablosu** (sorgu, sıklık, senaryo kartındaki `p99` gecikme sınırı); veri modeli (gömme vs referans, `_id`/anahtar) ve shard/bölüm anahtarında monoton artan anahtar riski tartışması; sorgu p99 gecikmesinin ölçülmesi. | Erişim deseni tablosu, p99 gecikme ölçümü (`kanit/olcumler.csv`), Rapor Bölüm 9. |
| **Z7** | Tablo biçimi (H9) | 5 | Toplu çıktıyı **Delta Lake** (`s3://tablolar/...`) olarak yazma; 2. yazma (yeni gün ekleme/düzeltme) sonrası `DESCRIBE HISTORY` ve `versionAsOf` ile zaman yolculuğu gösterme; milyonlarca satırda yazmayı `Ctrl+C` ile yarıda keserek **atomik yazma** (tablo bozulmuyor) deneyini yapıp çıplak Parquet ile kıyaslama. | `DESCRIBE HISTORY` ve `versionAsOf` çıktısı, yarıda kesme deneyi kanıtı, Rapor Bölüm 5. |
| **Z8** | Akış hattı: Kafka ve akış işleme (H10, H11) | 10 | Senaryo kartı hızına göre Kafka konu bölümü (`web-loglari`) ve anahtar seçimi; sıra garantisi sınırı; üreticide `acks=all` ve idempotentlik bedeli/seçimi (isteğe bağlı `--acks 1` / `--idempotent-kapali` ölçümü); `is/akis_iskelet.py` içinde pencere türü/boyutu ve **watermark** süresinin karttaki uyarı süresi ve geç veri sınırına göre gerekçelendirilmesi; **2 farklı `--gec-orani` ile kaçırılan olay ölçümü**; çökme/yeniden başlatma deneyi ile teslim garantisinin (at-least-once vs exactly-once) kanıtlanması. | Konu komut çıktısı, 2 geç-veri deneyi ölçümü, restart testi sonucu (`kanit/olcumler.csv`), Rapor Bölüm 8. |
| **Z9** | Arama ve pano (H8 — **Şablon 1'de ZORUNLU**) | 3 | Elasticsearch (`--profile arama`) açma; `araclar/arama_ornek.py` temelinden özel `mapping` ve analizör kurma (keyword + text/analizör; standart vs özel analizör karşılaştırması); en az 1 arama + 1 toplama (`aggregation`) sorgusu; Kibana (`--profile pano`) yalnızca ES verisini gösterdiği için akış/toplu özetlerinin ve ham/maskelenmiş logların ES'e yazılıp canlı pano kurulması. | Mapping/sorgu çıktıları, Kibana pano ekran görüntüsü (`kanit/`), Rapor Bölüm 9. |
| **Z10** | Veri kalitesi, KVKK notu ve bulgular | 7 | (1) **KVKK notu**: `ip` (ve gerekiyorsa `ajan`) için seçilen yöntem (maskeleme/kısaltma/hash) ve kodda uygulanması; (2) **Kirli veri tablosu**: eksik alan, boş değer, tekrar eden olay sayıları ve atma/düzeltme/karantina kararı; (3) **En az 2 grafik** (Python veya R ile `analiz/` altında): her bir toplu soruya en az 1 grafik + altında 1 cümlelik net bulgu (isteğe bağlı akış grafiği). | `analiz/` betikleri, Rapor Bölüm 10 (KVKK + kirli veri tablosu + 2+ grafik). |
| **Z11** | **"Bu sistem nerede kırılır?"** (Tüm dönem) | **20** | Kurulan hattın **en az 3 kırılma noktasını** (tetikleyen, belirti, çözüm) tablolama; **en az 1 (planımızda 3)** kırılma deneyini gerçek ortamda çalıştırma (`docker compose stop kafka` / `s3`, `--hiz` tepe yüke çıkarma, `--gec-orani 0.5` verme) ve gözlemlenen hata mesajı, gecikme, eksik sonucu kanıtlama. *"Hiçbir yerde kırılmaz" = 0 puan.* | `kanit/kirilma-deneyi.*` (loglar + ekran görüntüleri), Rapor Bölüm 11 (en az 2 sayfa). |
| **Z12** | Yapay zekâ kullanım beyanı + Rapor/Kod düzeni | 5 | Kullanılan YZ araçları, hangi adımda, ne kadar kullanıldığı beyanı; Bölüm 6'daki başlık sırasına ve max 25 sayfa (ekler hariç) sınırına uyum; README ile sıfırdan çalışabilir açık GitHub deposu. | Rapor Bölüm 12, Bölüm 13 (Katkı beyanı), GitHub açık depo (`teslim` etiketi). |
| **Sunum** | 12 dk Sunum ve Sorular (13.–14. hafta) | 10 | 10 dk sunum + 2 dk soru; 1. slayt doldurulmuş omurga şeması; canlı demo veya yedek ekran kaydı; tüm üyelerin anlatımı ve her üyeye her karardan soru sorulabilmesi. | `BSM461_Proje_<şube>_<grupkodu>_sunum.pdf` (teslimde SABIS'e). |

### 2.2. Teslim, Biçim, Değerlendirme ve Ceza Kuralları
* **Kesin Teslim Tarihi:** **11 Aralık 2026 Cuma, 23:59** (tek ve bütüncül teslim; ara teslim yok, geç teslim kabul edilmez).
* **SABIS'e Yüklenecekler (yalnızca 1 üye yükler):**
  * `BSM461_Proje_<şube>_<grupkodu>.pdf` (Rapor: en fazla **25 sayfa**, ekler hariç; ≥11 punto; her şekil/tablo numaralı ve başlıklı; her sayı birimli; kaynakçalı; son sayfa imzalı/onaylı **Katkı Beyanı**).
  * `BSM461_Proje_<şube>_<grupkodu>_sunum.pdf` (Sunum PDF'i).
* **GitHub'a Yüklenecekler:**
  * Açık (`public`) depo adı: `BSM461_Proje_<şube>_<grupkodu>`.
  * Ham/büyük veri dosyaları **depoya konmaz**; `uretici.py --grup <kodunuz>` komutu `README.md` içinde verilir.
  * Teslim öncesi sabitlenen etiket: `git tag teslim && git push origin teslim` ve `git rev-parse teslim` çıktısı olan **commit hash** rapor kapağına yazılır.
* **Doğrudan Puan Kaybettiren Durumlar (Bölüm 9.4):**
  * Ölçülmemiş bir sayıyı ölçülmüş gibi yazmak → **o bileşen 0 puan**.
  * Var olmayan kaynak / uydurma alıntı → **rapordan -10 puan**.
  * `README.md` adımlarıyla sistemin sıfırdan ayağa kalkmaması → **Z5 ve Z8'den yarı puan**.
  * Başka grubun kodu/raporu → **tüm proje 0 + disiplin**.

---

## 3. Önerilen Mimari

Sistem, dersin omurga şemasının **Şablon 1** için özelleştirilmiş Lambda/Hibrit mimarisidir (hem anlık alarm/arama için **sıcak yol**, hem derin tarihsel analiz için **soğuk yol**).

### 3.1. Metinsel Mimari Şema ve Veri Akışı

```text
                       ┌─────────────────────────────────────────────────────────────┐
                       │                 ① OLAY KAYNAĞI & TOPLAMA                    │
                       │  araclar/uretici.py --grup <KOD> --sablon log               │
                       │  (Web sunucu JSON olayları + s3://ham/boyut/log/ip_bilgisi) │
                       └───────────────┬─────────────────────────────┬───────────────┘
                                       │                             │
                  Sıcak Yol (Akış)     │                             │   Soğuk Yol (Toplu: 14 gün)
                                       ▼                             ▼
┌───────────────────────────────────────────┐         ┌──────────────────────────────────────────┐
│           ② KUYRUK / GÜNLÜK               │         │           ⑤ HAM DEPOLAMA (S3)            │
│   Apache Kafka 4.0 (KRaft · tek düğüm)    │         │ SeaweedFS (:8333) · s3://ham/log/tarih=  │
│   Konu: web-loglari (N bölüm, anahtar:…)  │         │ Ham JSONL → Parquet (snappy/zstd/gzip)   │
└──────────────────────┬────────────────────┘         └──────────────────────┬───────────────────┘
                       │                                                     │
                       ▼                                                     ▼
┌───────────────────────────────────────────┐         ┌──────────────────────────────────────────┐
│         ③ AKIŞ İŞLEME (Sıcak Yol)         │         │        ⑥ TOPLU İŞLEME (Soğuk Yol)        │
│ Spark 3.5 Structured Streaming            │         │ Apache Spark 3.5 (local[*], UI :4040)    │
│ • KVKK IP maskeleme + kirli kayıt filtresi│         │ • Temizleme + KVKK + Tekilleştirme       │
│ • Tumbling/Sliding pencere + Watermark    │         │ • Broadcast/SortMerge Join (ip_bilgisi)  │
│ • Checkpoint (S3 / yerel disk)            │         │ • Delta Lake (s3://tablolar/) + Parquet  │
└──────────┬───────────────────┬────────────┘         └──────────┬───────────────────┬───────────┘
           │                   │                                 │                   │
           ▼                   ▼                                 ▼                   ▼
┌───────────────────┐ ┌─────────────────────┐         ┌───────────────────┐ ┌────────────────────┐
│ ⑦ SERVİS DEPOSU   │ │ ④ ARAMA MOTORU      │         │ ⑦ SERVİS DEPOSU   │ │ ④ ARAMA / ANALİZ   │
│ MongoDB           │ │ Elasticsearch       │         │ MongoDB           │ │ Elasticsearch /    │
│ (--profile servis)│ │ (--profile arama)   │         │ (Tarihsel özet    │ │ analiz/*.py (R/Py) │
│ Anlık alarm/metrik│ │ Ham/maskeli log +   │         │ koleksiyonları)   │ │ 2+ Rapor Grafiği   │
└───────────────────┘ │ akış özet indeksi   │         └───────────────────┘ └─────────┬──────────┘
                      └──────────┬──────────┘                                         │
                                 │                                                    │
                                 ▼                                                    ▼
                      ┌─────────────────────┐                              ┌─────────────────────┐
                      │   ⑧ SUNUM / PANO    │                              │  RAPOR & BULGULAR   │
                      │ Kibana              │                              │  Z10 Grafikleri     │
                      │ (--profile pano)    │                              └─────────────────────┘
                      └─────────────────────┘
```

### 3.2. Katmanların Rolü, Veri Akışı ve Seçim Gerekçeleri

1. **Olay Kaynağı & Toplama (`uretici.py`):**
   * *Amaç ve Girdi/Çıktı:* Senaryo kartı hızına ve grup koduna göre sentetik web logları (JSON) ve `ip_bilgisi.csv` boyut tablosunu üretir; akışta Kafka'ya (`acks=all`, idempotent), topluda S3 `ham` kovasına yazar.
   * *Bağlantı ve Seçim Gerekçesi:* Yönerge gereği hazır üretici kullanılır; içindeki 4 kusur (çarpık IP, geç veri, tekrar, kirli kayıt) hattın dayanıklılığını test etmek için kasten bırakılmıştır.
2. **Günlük / Kuyruk (Kafka 4.0 KRaft):**
   * *Amaç ve Girdi/Çıktı:* `web-loglari` konusunda olayları tamponlar (`olay_zamani`, `ip`, `yol`, `durum`, `sure_ms`, `bayt`, `yontem`, `ajan`). Üretici hızı ile tüketici (Spark) hızını ayırır.
   * *Bağlantı ve Seçim Gerekçesi:* Kit içinde ZooKeeper'sız Raft tabanlı Kafka 4.0 KRaft hazırdır; bölümleme ile paralel okuma ve tüketici çökünce offset üzerinden geri sarma sağlar.
3. **Akış İşleme (Spark 3.5 Structured Streaming):**
   * *Amaç ve Girdi/Çıktı:* Kafka'dan gelen JSON akışını şemayla ayrıştırır, KVKK IP maskelemesi ve kirli kayıt elemesi yapar, olay zamanı (*event time*) penceresi + watermark ile 5xx hata oranı ve yavaş URL istatistiklerini hesaplar.
   * *Bağlantı ve Seçim Gerekçesi:* Hem toplu hem akışta tek DataFrame/Catalyst motoru kullanmak kod ve şema tutarlılığı sağlar. Çıktılarını **Elasticsearch**'e (canlı log + akış metrikleri) ve **MongoDB**'ye (son durum/alarm sorguları) yazar. `[Ek Öneri]`: Ölçek çok büyürse Flink alternatifi Z11/Z8'de teorik olarak tartışılabilir ancak kit ile Spark kullanmak gereksiz karmaşıklığı önler.
4. **Ham Depolama (SeaweedFS S3 + Parquet):**
   * *Amaç ve Girdi/Çıktı:* `s3://ham/log/tarih=YYYY-MM-DD/` altındaki ham JSONL dosyalarını saklar; ardından sıkıştırılmış sütunlu **Parquet** (`s3://islenmis/log_parquet/`) biçimine dönüştürülür.
   * *Bağlantı ve Seçim Gerekçesi:* Depolama-hesaplama ayrışması sağlar. CSV/JSON'un ayrıştırma maliyetini sıfırlar, sözlük kodlaması ve pushdown ile okunan baytı düşürür.
5. **Toplu İşleme & Tablo Biçimi (Spark 3.5 + Delta Lake):**
   * *Amaç ve Girdi/Çıktı:* Parquet ham verisini temizler, KVKK uygular, tekrarları eler, `ip_bilgisi.csv` ile birleştirir ve özet tabloları **Delta Lake** (`s3://tablolar/`) formatında atomik olarak yazar.
   * *Bağlantı ve Seçim Gerekçesi:* Bellek içi DAG yürütmesi (H6), Catalyst optimizasyonu ve S3'te atomik yeniden adlandırma olmamasının yarattığı "yarım dosya" riskini `_delta_log/` ile çözme (H4, H9).
6. **Servis Deposu (MongoDB):**
   * *Amaç ve Girdi/Çıktı:* Toplu işten çıkan saatlik/yol bazlı özetler ile akıştan çıkan son pencere alarmlarını düşük gecikmeli (`p99` hedefi senaryo kartından) anahtar/doküman sorguları için tutar.
   * *Bağlantı ve Seçim Gerekçesi:* Kitte `--profile servis` ile hazır gelir; belge modeli JSON tabanlı web log özetlerine (ör. yol bazlı hata + gecikme yüzdelikleri gömülü dokümanı) uygundur ve `PACELC` (`PA/EC`) analizi için net bir örnek sunar.
7. **Arama ve Pano (Elasticsearch + Kibana):**
   * *Amaç ve Girdi/Çıktı:* Akıştan gelen temizlenmiş/maskelenmiş log satırlarını ve özet belgeleri indeksler (`--profile arama`), Kibana (`--profile pano`) ile görselleştirir.
   * *Bağlantı ve Seçim Gerekçesi:* **Şablon 1 için zorunludur.** Ters indeks ile tam metin/filtre araması (ör. belirli URL yolu + 5xx + yavaşlık) ve hazır Kibana zaman serisi panoları sunar.

### 3.3. Z0 Garanti Tablosu (Başlangıç Taslağı)

| Ok (Akış Yolu) | ① Kaç Kopya? (Kit vs Üretim) | ② Sıra Garantisi | ③ Ağ Bölünmesi / Arızada Ne Olur? |
| :--- | :--- | :--- | :--- |
| **Üretici → Kafka** | Kit: 1 (`RF=1`) · Üretim: `RF=3`, `min.insync.replicas=2` | Yalnızca **bölüm (partition) içinde** (anahtara göre); konular arası yok | `acks=all` + `min.insync=2` (C tarafı): çoğunluk yoksa yazma bekler/hata verir, veri kaybolmaz; idempotent üretici tekrarı önler |
| **Kafka → Spark Akış** | Broker kopyası (1 / üretimde 3) + Checkpoint | Bölüm içi offset sırası | Tüketici çökerse checkpoint'teki son commit edilen offset'ten geri sarar (`at-least-once`, idempotent sink ile `exactly-once` yaklaşımı) |
| **Üretici → S3 Ham** | Kit: 1 SeaweedFS · Üretim: S3 3+ AZ kopyası | Yok (tarih öneki altında bağımsız dosyalar) | Yükleme başarısız olursa parça nesne görünmez veya yeniden yazılır; idempotent günlük dosya adlandırması gerekir |
| **S3 Ham → Spark Toplu → Delta** | S3 kopyası + Delta `_delta_log` | Dosya sırası yok; işlem (commit) sürüm sırası var | Spark executor çökerse RDD/task soy ağacından yeniden hesaplar; yazma yarıda kesilirse Delta `_delta_log` güncellenmez, tablo v(n) sağlam kalır |
| **Akış/Toplu → MongoDB** | Kit: 1 düğüm · Üretim: 3 düğümlü Replica Set (`W:majority`) | Yok (upsert anahtarı deterministik olmalı) | MongoDB `PA/EC`: bölünmede azınlık yazamaz, normalde okuma tutarlılığı/gecikmesi `ReadConcern` ile ayarlanır; idempotent `upsert` şarttır |
| **Akış → Elasticsearch → Kibana** | Kit: 1 düğüm · Üretim: 1+ primary + ≥1 replica shard | Yok (olay zamanı alanına göre sıralama) | Replica yoksa tek düğüm arızasında indeks sarı/kırmızı olur; belge ID'si olay hash'i yapılırsa tekrar yazımlar üzerine yazar (idempotent) |

*(Not: Kesin `acks`, replica ve read/write concern tercihleri Aşama 7 sonunda `kanit/` testleriyle tamamlanacaktır.)*

---

## 4. 3 Kişilik Görev Dağılımı

İş bölümü, **hiçbir üyenin sadece rapor/grafik/sunum yapmayacağı**, üç üyenin de doğrudan kod yazacağı, ölçüm alacağı, sistem kıracağı ve birbirini asgari düzeyde bekleyeceği şekilde 3 teknik role ayrılmıştır:

* **Kişi 1:** Veri Depolama, Biçim, Tablo ve Toplu İşleme Sorumlusu (*Storage & Batch Lead*)
* **Kişi 2:** Bölümleme/Tutarlılık, Kafka ve Akış İşleme Sorumlusu (*Streaming & Distributed Systems Lead*)
* **Kişi 3:** Ölçek, Servis Deposu, Elasticsearch/Kibana ve Veri Kalitesi/Analiz Sorumlusu (*Serving, Search & Analytics Lead*)

---

### Kişi 1
- **Ana sorumluluk alanı:** S3 (SeaweedFS) ham veri üretimi ve dizin düzeni, JSON → Parquet dönüşümü ve kodek kıyaslamaları, PySpark toplu işleme hattı (`is/toplu_is.py`), boyut tablosu join/performans optimizasyonu ve Delta Lake tablo yönetimi.
- **Üstleneceği Z bileşenleri:** **Z2**, **Z4**, **Z5**, **Z7** (+ Z11'in S3/Delta/Spark toplu kırılma deneyi; Z0'a depolama ve toplu satır katkısı).
- **Yapacağı işler:**
  1. `uretici.py --sablon log --gun 14` ile S3 `ham` kovasına en az birkaç milyon olaylık (ör. 3.000.000+ satır) toplu veri ve `ip_bilgisi.csv` boyut tablosunu üretmek.
  2. Ham JSONL dosyalarını Parquet'e (`snappy`, `zstd`, `gzip`) dönüştüren kodu yazıp çalıştırmak; her kodek için dosya boyutu, yazma süresi ve aynı sorgu okuma süresini 3'er kez ölçüp `kanit/olcumler.csv`'ye eklemek.
  3. S3'teki dosya sayısını ve ortalama dosya boyutunu tespit etmek; küçük dosya problemi varsa `coalesce`/`repartition` ile birleştirme deneyip farkı ölçmek.
  4. `is/toplu_is.py` dosyasını Şablon 1'in 2 toplu analiz sorusuna göre güncellemek: Kişi 3'ün belirlediği KVKK maskeleme ve kirli veri temizleme kurallarını uygulamak, `ip_bilgisi.csv` ile join yapmak.
  5. Join stratejisi (`BroadcastHashJoin` vs `SortMergeJoin`) veya `spark.sql.shuffle.partitions` için 3 tekrarlı önce/sonra performans deneyi yapmak; `explain(mode="formatted")` çıktılarını (`kanit/explain-1.txt`) ve Spark UI (`localhost:4040`) ekran görüntülerini (`kanit/spark-ui-*.png`) almak.
  6. Toplu çıktıyı **Delta Lake** (`s3://tablolar/...`) olarak yazmak; 2. bir yazma turu (gün ekleme/düzeltme) yaparak `DESCRIBE HISTORY` ve `versionAsOf` ile zaman yolculuğunu kanıtlamak.
  7. Milyonlarca satırlık yazma sırasında `Ctrl+C` ile atomik yazma (Delta vs çıplak Parquet) deneyi yapmak ve sonuçları kaydetmek.
  8. Toplu özet tablolarını Kişi 3'ün MongoDB ve analiz betiklerinin okuyabileceği şemada paylaşmak.
- **Kullanacağı araçlar:** Docker, SeaweedFS (S3 API / `boto3` veya AWS CLI / Spark S3A), Apache Spark 3.5 (PySpark), Parquet, Delta Lake, Spark UI (`localhost:4040`).
- **Üreteceği dosyalar/kodlar:** `is/toplu_is.py`, `is/parquet_kodek_test.py`, `is/delta_deney.py`, `kanit/explain-1.txt`, `kanit/explain-2.txt`, `kanit/spark-ui-*.png`, `kanit/delta-history.txt`.
- **Alacağı kanıtlar:** JSON vs Parquet vs kodekler boyut/süre ölçümleri (`olcumler.csv`), `ReadSchema` ve `PushedFilters` kanıtları, Spark UI Stages/Tasks ekran görüntüleri, `DESCRIBE HISTORY` ve yarıda kesme (`Ctrl+C`) sonrası tablo bütünlük çıktıları.
- **Tamamlanma kriterleri:** S3 düzeni oturmuş, tüm Z2/Z4/Z5/Z7 ölçümleri en az 3 tekrarla `olcumler.csv`'ye girmiş, Spark UI ve `explain()` çıktıları yorumlanmış, Delta zaman yolculuğu ve atomik yazma deneyi hatasız belgelenmiş olmalı.
- **Diğer kişilerden ihtiyaç duyduğu girdiler:**
  - Ortak şemadan: Grup kodu ve Şablon 1'in 2 toplu analiz sorusu (Aşama 1).
  - Kişi 3'ten: KVKK IP maskeleme kuralı ve kirli kayıt eleme/düzeltme kararı (Aşama 2).
  - Kişi 2'den: Bölüm anahtarı seçimi/tuzlama kararı (Aşama 3 — toplu çıktıda kullanılacaksa).
- **Diğer kişilere teslim edeceği çıktılar:**
  - Kişi 3'e: Toplu iş çıktısı Delta/Parquet özet tabloları (Z10 grafikleri ve Z6 MongoDB yüklemesi için), ham JSON boyut ölçümü (Z1 doğrulaması için).
  - Kişi 2'ye: Üretilen 14 günlük veri üzerinde anahtar dağılımı özeti (eğer S3 üzerinden inceleyecekse).
- **Tahmini çalışma süresi:** ~30 saat.
- **Projede karşılaşabileceği riskler:** Spark S3A bağlayıcı bellek taşması (OOM), `spark-submit` bitince `localhost:4040` UI'ın hemen kapanması, küçük veride `Ctrl+C` kesmeye yetişememe, Parquet'te `SELECT *` yaparak pushdown ölçümünü bozma.
- **Bu kişi kendi bölümünü nasıl test edecek:** `spark-submit is/toplu_is.py` çalıştırıp satır sayıları üzerinden sağlama yapacak (girdi = temiz + kirli + tekrar); `explain()` çıktısında `PushedFilters` ve `ReadSchema` alanlarını kontrol edecek; Delta yazımı kesildikten sonra `spark.read.format("delta").load(...).count()` ile tablo okunabilirliğini doğrulayacak.

---

### Kişi 2
- **Ana sorumluluk alanı:** Bölümleme, sıcak nokta/tuzlama analizi, çoğaltma/CAP/PACELC kararları, Kafka konu tasarımı ve Spark Structured Streaming akış hattı (`is/akis_iskelet.py`).
- **Üstleneceği Z bileşenleri:** **Z3**, **Z8** (+ Z11'in Kafka durdurma, tepe hız ve yüksek geç-veri oranı kırılma deneyleri; Z0'a akış/kuyruk satırları katkısı).
- **Yapacağı işler:**
  1. Üreticinin oluşturduğu log verisinde aday bölüm anahtarlarını (`ip`, `yol`, `tarih`, bileşik anahtar) analiz etmek; `ip` anahtarındaki çarpıklığı (`en dolu bölüm ÷ ortalama` oranı ve en yoğun IP yüzdesi) ölçmek.
  2. Sıcak nokta için çözüm uygulamak (ör. `yol` veya bileşik anahtar / tuzlama `ip + salt`) ve **önce/sonra** görev süresi ile dağılım oranını ölçmek; idempotentlik testi için üreticinin tekrar gönderdiği olayların sonuca etkisini doğrulamak.
  3. Kitteki vs üretimdeki çoğaltma düzenini, ağ bölünmesinde C vs A seçimini ve bileşenlerin PACELC sınıflarını belirlemek.
  4. Senaryo kartındaki ortalama/tepe hız değerlerine göre Kafka `web-loglari` konusunun bölüm sayısını hesaplamak, konuyu silip yeni bölüm sayısıyla yeniden oluşturmak ve doğrulamak.
  5. `uretici.py`'nin varsayılan `acks=all` ve idempotent modunun etkisini açıklamak; isteğe bağlı `--acks 1` ve `--idempotent-kapali` ile gecikme/güvenilirlik farkını ölçmek.
  6. `is/akis_iskelet.py` içindeki `# TODO` alanlarını doldurarak Şablon 1'in **2 farklı akış sorusunu** (1: son 5 dk 5xx hata oranı eşik aşımı; 2: son 5 dk en yavaş ilk 10 URL + p95/ortalama gecikme) çözecek Structured Streaming işini yazmak; KVKK maskelemesini akışta da uygulamak.
  7. Senaryo kartındaki uyarı gecikmesi ve geç veri oranına göre pencere türünü (tumbling/sliding) ve **watermark** süresini seçmek; **iki farklı `--gec-orani`** (ör. karttaki oran ve yüksek oran `0.5`) ile kaçırılan olay sayısını ölçmek.
  8. Akış işini yarıda kesip (`stop`/`Ctrl+C`) yeniden başlatarak **checkpoint** mekanizmasının ve teslim garantisinin (`at-least-once` / idempotent yazma ile `exactly-once`) nasıl çalıştığını kanıtlamak.
  9. Kişi 3 ile anlaşılan şema üzerinden akış çıktılarının **Elasticsearch** ve **MongoDB** sink'lerine yazılmasını entegre etmek.
- **Kullanacağı araçlar:** Apache Kafka 4.0 (`kafka-topics.sh`, `kafka-console-consumer.sh`), PySpark Structured Streaming, Docker Compose, Python.
- **Üreteceği dosyalar/kodlar:** `is/akis_iskelet.py` (veya `is/akis_isi.py`), `is/bolumleme_olcum.py`, `kanit/kafka-topic.txt`, `kanit/watermark-deneyi.csv`, `kanit/kirilma-deneyi-kafka.*`, `kanit/kirilma-deneyi-gecveri.*`.
- **Alacağı kanıtlar:** Bölüm dağılımı önce/sonra sayıları (`olcumler.csv`), `kafka-topics.sh --describe` çıktısı, iki farklı `--gec-orani` altında üretici gönderilen vs çıktı toplamı karşılaştırması, akış yeniden başlatma (checkpoint) logu, `docker compose stop kafka` ve yüksek `--hiz` kırılma deneyi ekran görüntüleri.
- **Tamamlanma kriterleri:** Kafka konusu hesaplı bölüm sayısıyla çalışıyor, 2 akış sorusu eşzamanlı doğru hesaplanıyor, 2 geç-veri deneyi ve restart testi tekrarlanmış verilerle `olcumler.csv`'ye işlenmiş ve Z3/Z8/Z11 kanıtları eksiksiz alınmış olmalı.
- **Diğer kişilerden ihtiyaç duyduğu girdiler:**
  - Kişi 3'ten: Senaryo kartı eşik değerleri (`kanit/senaryo.txt`), KVKK maskeleme fonksiyonu, Elasticsearch indeks adı/alan şeması ve MongoDB akış koleksiyonu şeması (Aşama 2–3).
- **Diğer kişilere teslim edeceği çıktılar:**
  - Kişi 1'e: Sıcak nokta analizi ve önerilen bölüm/tuzlama anahtarı (Aşama 3).
  - Kişi 3'e: Canlı Kibana panosunu ve MongoDB anlık alarm koleksiyonunu besleyen gerçek zamanlı akış çıktısı (Aşama 5–6).
- **Tahmini çalışma süresi:** ~30 saat.
- **Projede karşılaşabileceği riskler:** Watermark'ın `complete` vs `append`/`update` çıktı modlarında beklenen davranışı göstermemesi, geç veri testinde üreticinin saymadığı tekrar kayıtların toplamı şaşırtması (yönergede özellikle uyarılmış!), Docker'da Kafka + Spark + ES aynı anda çalışırken bellek yetersizliği.
- **Bu kişi kendi bölümünü nasıl test edecek:** Sabit `--grup` ve `--sure` ile 50 olay/sn hızda üretici çalıştırıp üretici logundaki toplam gönderilen olay ile Spark micro-batch çıktısı + düşen geç olay sayısını karşılaştıracak; checkpoint klasörünü silmeden işi öldürüp yeniden başlatarak offset devamlılığını doğrulayacak.

---

### Kişi 3
- **Ana sorumluluk alanı:** Senaryo ve ölçek/eşik hesabı, veri kalitesi ve KVKK standardizasyonu, servis deposu (MongoDB), **Elasticsearch indeksleme/arama + Kibana panosu** (Şablon 1'in öne çıkan zorunlu katmanı) ve toplu analiz grafiklerinin üretilmesi.
- **Üstleneceği Z bileşenleri:** **Z1**, **Z6**, **Z9**, **Z10** (+ Z11'in ES/Kibana veya servis deposu yük/arıza deneyi + Z11 tablosunun derlenmesi; Z0'a kaynak/servis/sunum satırları).
- **Yapacağı işler:**
  1. `senaryo.py --grup <kod> --sablon log` çıktısını (`kanit/senaryo.txt`) almak, örnek 1.000 olay çekerek her alanın veri sözlüğünü ve **4 kusuru** (çarpık anahtar, geç olay, tekrar, kirli kayıt) örnekleriyle belgelemek.
  2. Tek bir JSON olayının bayt boyutunu ölçmek, senaryo kartındaki ortalama/tepe hız ve saklama gününe göre Z1 zarf arkası hesabını yapmak; tek makine vs dağıtık kararını ve **10× / 100×** ölçek senaryosunu hesaplamak.
  3. **KVKK (Z10)** kararını netleştirmek (`ip` alanının `/24` maskelenmesi veya tuzlu hash + `ajan` alanından PII kontrolü) ve hem Kişi 1'in toplu işinde hem Kişi 2'nin akış işinde birebir kullanılacak küçük bir yardımcı fonksiyon/kural dokümanı sağlamak; kirli kayıtların sayım/karantina şemasını tanımlamak.
  4. **Z6 Servis Deposu:** Erişim deseni tablosunu hazırlamak (sorgu türü, sıklık, senaryo kartı `p99` ms sınırı); MongoDB (`--profile servis`) için doküman modeli (gömme vs referans), indeksler ve shard/bölüm anahtarı analizini (artan zaman anahtarı riski dahil) yapmak; toplu ve akış özetlerini MongoDB'ye yazıp Python ile `p99` sorgu gecikmesini ölçmek.
  5. **Z9 Arama ve Pano (Şablon 1 Zorunlu):** `--profile arama --profile pano` ile Elasticsearch ve Kibana'yı ayağa kaldırmak; `araclar/arama_ornek.py`'den yola çıkarak web logları için özel `mapping` (ör. `yol` için `keyword` + path/token analizörü, `ip_maskeli` için `ip`/`keyword`, `sure_ms` `integer/float`, `olay_zamani` `date`) kurmak; varsayılan analizör ile özel analizörün aynı sorguda döndürdüğü sonuç sayısını kıyaslamak.
  6. En az 1 arama + 1 toplama (`aggregation`) ES sorgusu yazıp test etmek; **Kibana'da en az 4 panelli canlı/etkileşimli pano** (5xx hata oranı zaman serisi, en yavaş ilk 10 yol, durum kodu dağılımı, ülke/`kurum_turu` veya maskeli IP kırılımı) tasarlayıp ekran görüntüsü almak ve `.ndjson` olarak dışa aktarmak.
  7. **Z10 Grafikler:** Kişi 1'in ürettiği toplu iş özetlerinden (`s3://tablolar/` veya dışa aktarılan küçük özet CSV/Parquet) Python (`matplotlib`/`seaborn`) veya R ile 2 toplu soruyu yanıtlayan **en az 2 (tercihen 3) grafik** üretmek, altına tek cümlelik bulguları yazmak.
  8. ES/MongoDB bellek veya tepe yük gecikme kırılma deneyini yürütmek ve tüm Z11 tablosunu ekip arkadaşlarıyla derlemek.
- **Kullanacağı araçlar:** Python (`pymongo`, `elasticsearch`, `pandas`/`DuckDB`, `matplotlib`), Docker Compose (`--profile servis --profile arama --profile pano`), MongoDB, Elasticsearch, Kibana.
- **Üreteceği dosyalar/kodlar:** `araclar/kvkk_ve_kalite.py` (veya yardımcı modül), `arama_pano/es_mapping.json`, `arama_pano/es_sorgular.py`, `arama_pano/kibana_dashboard.ndjson`, `analiz/servis_p99_test.py`, `analiz/toplu_grafikler.py`, `kanit/senaryo.txt`, `kanit/kibana-pano.png`, `kanit/es-sorgu.txt`, `kanit/grafik-*.png`.
- **Alacağı kanıtlar:** `senaryo.txt`, ES mapping & standart vs özel analizör karşılaştırma çıktısı, Kibana pano ekran görüntüsü, MongoDB erişim deseni ve `p99` gecikme ölçüm tablosu (`olcumler.csv`), Z10 kirli veri sayım tablosu ve grafik dosyaları.
- **Tamamlanma kriterleri:** Kibana panosu canlı/yüklü veriyi gösteriyor, ES arama ve aggregation sorguları çalışıyor, MongoDB `p99` ölçümü karttaki sınırı karşılıyor/yorumlanıyor, KVKK tüm katmanlarda tutarlı ve 2+ grafik rapor kalitesinde hazır olmalı.
- **Diğer kişilerden ihtiyaç duyduğu girdiler:**
  - Kişi 1'den: Parquet dönüştürme sıkıştırma oranı (Z1'i güncellemek için) ve toplu özet çıktı tabloları (Z6 yükleme ve Z10 grafikleri için).
  - Kişi 2'den: Akıştan gelen pencere özetlerinin ve maskeli logların ES/MongoDB'ye akıtılması (Aşama 5–6).
- **Diğer kişilere teslim edeceği çıktılar:**
  - Herkese: `kanit/senaryo.txt`, veri sözlüğü, 4 analiz sorusu metni, KVKK maskeleme ve kirli kayıt kuralı (Aşama 2 — hızlı!).
  - Kişi 2'ye: Elasticsearch indeks adı/mapping ve MongoDB koleksiyon şeması (Aşama 3).
- **Tahmini çalışma süresi:** ~30 saat.
- **Projede karşılaşabileceği riskler:** Docker RAM sınırının 7 GB altında kalması nedeniyle Elasticsearch/Kibana'nın `OOMKilled` olması, Kibana'da indeks deseni (*Data View*) zaman alanının yanlış eşleşmesi, MongoDB'de indekssiz sorgu nedeniyle `p99` sınırının aşılması.
- **Bu kişi kendi bölümünü nasıl test edecek:** ES üzerinde `GET _cat/indices` ve iki farklı analizörle `_search` çalıştırarak dönen `hits.total.value` farkını doğrulayacak; Kibana arayüzünde zaman aralığı filtresi değiştirerek panellerin güncellendiğini test edecek; `servis_p99_test.py` ile 1.000 ardışık MongoDB sorgusunun p50/p95/p99 sürelerini ölçüp assert edecek.

---

### Ortak Yapılacak İşler (3 Kişi Birlikte)
1. **Aşama 1–2:** Grup kodu belirleme, GitHub deposunu açma, herkesin kendi makinesinde `./dogrula.sh --tam` çalıştırarak ortamı doğrulaması (`kanit/ortam.png`).
2. **Z0 (Mimari ve Garanti Tablosu):** Taslak (Aşama 2 sonu) ve final hâli (Aşama 7) birlikte gözden geçirilip onaylanır.
3. **Uçtan Uca Entegrasyon ve Çapraz Test:** Tüm bileşenler tek seferde ayağa kaldırılır; `README.md` sıfırdan çalıştırma testi **kodu en az yazan veya çapraz modülleri hiç kurmamış üye** tarafından boş bir klasörde denenir.
4. **Z11 Derlemesi, Rapor Son Okuması ve 12 Dk Sunum Provası:** `kanit/olcumler.csv` ile rapordaki her sayının birebir eşleşmesi kontrol edilir; 3 kişi birbirine diğerlerinin bölümlerinden soru sorarak prova yapar.

---

## 5. Ayrıntılı Aşamalı Uygulama Planı

> **Paralellik Notu:** Aşama 3 ve Aşama 4 ile Aşama 5 içindeki alt modüller **paralel** yürütülebilir. Aşağıdaki sıra bağımlılıkları minimum bekleme üretecek biçimde düzenlenmiştir.

### Aşama 1 — Grup Kurulumu, Kit Doğrulama ve Senaryo Keşfi
- **Amaç:** Ekip yapısını, grup kodunu, GitHub deposunu kurmak; başlangıç kitini en az bir (tercihen üç) bilgisayarda doğrulamak; senaryo kartını ve ham veri yapısını tanımak.
- **Sorumlu kişi:** Ortak (Koordinasyon: Kişi 3).
- **Destek verecek kişi:** Kişi 1, Kişi 2.
- **Ön koşullar:** Docker Desktop kurulu (ES + Kibana için Docker belleği ≥ **7 GB** ayarlı), Git ve GitHub hesapları hazır.
- **Yapılacak işlemler:**
  1. 3 üyenin öğrenci numaralarından **en küçüğünü** grup kodu olarak belirleyin (ör. `B231210001`). Aynı şubede olunduğunu doğrulayın.
  2. GitHub'da `BSM461_Proje_<şube>_<grupkodu>` adında **public** depo oluşturun ve `sumeyyekaynak/bsm461-proje-kit` içeriğini köke klonlayıp pushlayın. Kitin gerçek klasör/dosya yapısını (`docker-compose.yml`, `uretici.py`, `toplu_is.py`, `akis_iskelet.py`, `arama_ornek.py`) inceleyin.
  3. Her üyenin makinesinde çekirdeği başlatıp doğrulayın:
     - `docker compose up -d`
     - `./dogrula.sh --tam` (Windows PowerShell'de: `docker compose exec araclar python araclar/dogrula.py` ve `docker compose exec spark spark-submit is/dogrula_spark.py`).
  4. Senaryo kartını üretip kaydedin: `docker compose exec araclar python araclar/senaryo.py --grup <KOD> --sablon log > kanit/senaryo.txt`.
  5. Kısa süreli örnek veri akıtın (`--hiz 5 --sure 10`) ve Kafka'dan `kafka-console-consumer.sh --max-messages 20` ile ilk 20 JSON olayı çekin; `ip_bilgisi.csv` boyut tablosunun sütun adlarını kontrol edin.
  6. Bu verilere göre veri sözlüğünü, üreticideki **4 kusuru** (çarpık anahtar, geç olay, tekrar, kirli kayıt) ve **2 akış + 2 toplu analiz sorusunu** kesinleştirin.
- **Kullanılacak araçlar:** Git, GitHub, Docker Desktop, `dogrula.sh`, `senaryo.py`, `uretici.py`, `kafka-console-consumer.sh`.
- **Oluşturulacak dosyalar:** `kanit/ortam.png`, `kanit/senaryo.txt`, `README.md` (ilk ekip bilgisi).
- **Test ve doğrulama:** `./dogrula.sh --tam` çıktısında hiç `❌` olmaması (profil açılmayan servisler için `➖` normaldir).
- **Beklenen sonuç:** 3 üye aynı repo ve sabit grup kodu üzerinde çalışıyor; senaryo kartı koşulları (ortalama hız, tepe çarpanı, uyarı süresi, p99 sınırı, geç veri oranı, saklama günü) herkesçe biliniyor.
- **Kanıt:** `kanit/ortam.png`, `kanit/senaryo.txt`.
- **Tamamlanma kriteri:** Depo açık, 3 üye erişebiliyor, ortam doğrulandı, 4 soru ve 4 kusur örneklendi.
- **Tahmini süre:** 1 gün (Oturum 1 — ~3–4 saat/kişi).
- **Sonraki aşamaya aktarılacak çıktı:** `kanit/senaryo.txt`, onaylı analiz soruları, kitteki gerçek şema/dosya listesi.

---

### Aşama 2 — Ölçek Hesabı (Z1), KVKK/Veri Kalitesi Standardı (Z10) ve Taslak Mimari (Z0)
- **Amaç:** Kod yazmadan önce kapasite/eşik kararını hesaplamak, KVKK maskeleme ve kirli veri kurallarını standartlaştırmak, Z0 mimari taslağını çizmek.
- **Sorumlu kişi:** Kişi 3 (Z1, Z10 standardı) + Ortak (Z0 taslak).
- **Destek verecek kişi:** Kişi 1, Kişi 2.
- **Ön koşullar:** Aşama 1 tamamlanmış, `kanit/senaryo.txt` ve 20 örnek JSON kayıt mevcut.
- **Yapılacak işlemler:**
  1. *(Kişi 3)* 100 örnek JSON kaydın ortalama bayt boyutunu ölçün; senaryo kartındaki ortalama ve tepe olay/sn hızı ile saklama gününü kullanarak günlük ham GB ve toplam saklama GB hesabını yapın (`olay/s × bayt × 86.400 × gün`).
  2. *(Kişi 3)* H1 eşik tablosuyla tek makine (DuckDB/Polars) vs dağıtık sistem kararını gerekçelendirin; kapasiteyi ortalamaya mı tepe yüke mi göre planladığınızı yazın ve **10× / 100×** ölçek senaryosunu çıkarın.
  3. *(Kişi 3)* KVKK kuralını tanımlayın (`ip` alanını `/24` maskeleme veya tuzlu SHA-256 hash, ör. `192.168.1.42` → `192.168.1.0/24`) ve kirli kayıt kriterlerini (NULL `ip`/`yol`/`durum`, negatif `sure_ms`, geçersiz durum kodu) ortak bir Python yardımcı kuralına dönüştürün.
  4. *(Ortak)* Omurga şemasının ilk taslağını ve Z0 garanti tablosunun bilinen kısımlarını doldurun; her kutudaki veri şeması sözleşmesini (kontratını) sabitleyin ki Kişi 1, Kişi 2, Kişi 3 paralel çalışabilsin.
- **Kullanılacak araçlar:** Python, `senaryo.txt`, hesap tablosu/defter.
- **Oluşturulacak dosyalar:** `araclar/kvkk_ve_kalite.py` (veya paylaşılan kural betiği), taslak `Z0` şema notu, `kanit/olcumler.csv` (ilk ölçek satırları).
- **Test ve doğrulama:** Birim test ile 5 farklı kirli/geçerli IP ve log satırı üzerinde KVKK maskeleme çıktısının doğrulanması.
- **Beklenen sonuç:** Ekip üyeleri paralel geliştirme yaparken şema veya KVKK formatı çakışması yaşamayacak.
- **Kanıt:** Örnek olay bayt ölçümü, birim testi çıktısı, Z0 taslak şeması.
- **Tamamlanma kriteri:** Z1 zarf arkası hesabı birimleriyle tamamlandı; KVKK fonksiyonu test edildi; arayüz sözleşmeleri belirlendi.
- **Tahmini süre:** 1 gün (Oturum 2 — ~3 saat/kişi).
- **Sonraki aşamaya aktarılacak çıktı:** Z1 taslağı (Parquet oranı Aşama 3'te güncellenecek), `kvkk_ve_kalite.py`, veri şeması sözleşmesi.

---

### Aşama 3 — Paralel Çalışma Fazı I: Depolama/Biçim (Z2, Z4) ve Bölümleme/Kafka Tasarımı (Z3, Z8-başlangıç)
*(Bu aşamada Kişi 1, Kişi 2 ve Kişi 3 paralel çalışır — bekleme yok!)*

- **Amaç:** S3'te toplu veriyi üretip Parquet/kodek ölçümlerini yapmak (Kişi 1), bölüm anahtarı ve sıcak nokta ölçümünü yapıp Kafka konusunu tasarlamak (Kişi 2), Elasticsearch/Kibana ve MongoDB altyapısını ayağa kaldırıp şemaları hazırlamak (Kişi 3).
- **Sorumlu kişi:** Kişi 1 (Track A), Kişi 2 (Track B), Kişi 3 (Track C).
- **Destek verecek kişi:** Çapraz inceleme (PR).
- **Ön koşullar:** Aşama 2 tamamlanmış.
- **Yapılacak işlemler:**
  1. **Track A (Kişi 1 — Z2, Z4):**
     - `docker compose exec araclar python araclar/uretici.py --grup <KOD> --sablon log --toplu 3000000 --gun 14` (gerçek bayrak adları kit `README.md`'den doğrulanır) komutuyla S3 `ham` kovasına 14 günlük veri + `ip_bilgisi.csv` üretin.
     - S3 `ham/log/tarih=.../` altında kaç dosya oluştuğunu ve boyutlarını sayın.
     - Ham JSONL verisini Spark veya DuckDB ile Parquet'e çevirin; aynı sorguyu (ör. 5xx hata sayısı + yol bazlı ortalama `sure_ms`) JSON ve Parquet (`snappy`, `zstd`, `gzip`) üzerinde 3'er kez çalıştırıp boyut + yazma + okuma sürelerini `kanit/olcumler.csv`'ye yazın.
     - Parquet'te küçük dosya oluştuysa `coalesce` ile birleştirip S3 `LIST` ve dosya sayısı farkını ölçün.
  2. **Track B (Kişi 2 — Z3, Z8-Kafka):**
     - Üretilen log verisinden (örnek veya S3 üzerinden) aday bölüm anahtarlarını (`ip`, `yol`, `tarih`) 8 bölüme hash'leyip **en dolu bölüm ÷ ortalama** oranını hesaplayın. `ip` sıcak noktasını tespit edin.
     - Alternatif anahtar (`yol` veya `ip + salt`) ile denge oranını yeniden ölçün (önce/sonra).
     - Çoğaltma, CAP (C vs A) ve PACELC analizini yazın.
     - Senaryo kartı tepe hızına göre Kafka `web-loglari` bölümü sayısını belirleyin; `kafka-topics.sh` ile konuyu silip yeni bölüm sayısıyla oluşturun.
     - İsteğe bağlı `--acks 1` vs `--acks all` ve `--idempotent-kapali` vs açık farkını kısa bir 30 sn koşuda ölçün.
  3. **Track C (Kişi 3 — Z6 & Z9 Hazırlık):**
     - `docker compose --profile arama --profile pano --profile servis up -d` ile ES, Kibana ve MongoDB'yi başlatın (Docker RAM ≥7 GB kontrolü!).
     - `araclar/arama_ornek.py` yapısını inceleyip web logları için ES `mapping` JSON'unu hazırlayın (`yol` multi-field: `keyword` + path/standard analizör; `olay_zamani` `date`; `durum` `integer`; `sure_ms` `integer`; `ip_maskeli` `ip`/`keyword`).
     - Örnek 1.000 logu maskeleyip ES'e atarak standart vs özel analizör farkını test edin.
     - MongoDB için erişim deseni tablosunu (`p99` hedefleriyle) ve koleksiyon/indeks tasarımını (`upsert` anahtarı + shard anahtarı tartışması) hazırlayın.
- **Kullanılacak araçlar:** SeaweedFS, Spark/DuckDB, Kafka CLI, Elasticsearch, Kibana, MongoDB.
- **Oluşturulacak dosyalar:** `is/parquet_kodek_test.py`, `is/bolumleme_olcum.py`, `arama_pano/es_mapping.json`, `kanit/olcumler.csv` (güncel), `kanit/kafka-topic.txt`.
- **Test ve doğrulama:**
  - Kişi 1: Parquet'ten okuma sürelerinde `SELECT *` kullanılmadığını kontrol eder; dosya sayısı/boyutu tutarlıdır.
  - Kişi 2: `kafka-topics.sh --describe` bölüm sayısını doğrular; sıcak nokta oranı < 1,5 (çözüm sonrası) görülür.
  - Kişi 3: `curl localhost:9200/_cat/indices` ve MongoDB bağlantı testi (`ping`) başarılı döner.
- **Beklenen sonuç:** Ham ve Parquet veriler S3'te hazır, Kafka konusu hazır, ES/Kibana/MongoDB çalışıyor ve şemaları test edilmiş durumda.
- **Kanıt:** Kodek/biçim ölçüm tablosu, sıcak nokta önce/sonra ölçümü, Kafka topic describe çıktısı, ES mapping çıktısı.
- **Tamamlanma kriteri:** 3 paralel kolda da doğrulama testleri geçti ve ölçümler `olcumler.csv`'ye eklendi.
- **Tahmini süre:** 2 gün (Oturum 3–4 — ~6–8 saat/kişi).
- **Sonraki aşamaya aktarılacak çıktı:** S3 Parquet verisi (Kişi 1), onaylı bölüm anahtarı ve Kafka topic (Kişi 2), hazır ES indeksi ve MongoDB şeması (Kişi 3), Parquet sıkıştırma oranı (Z1 güncellemesi için).

---

### Aşama 4 — Paralel Çalışma Fazı II: Spark Toplu İş + Delta Lake (Z5, Z7) ve Akış Hattı (Z8)
*(Bu aşamada Kişi 1 ve Kişi 2 paralel çekirdek pipeline'ları kurarken, Kişi 3 ES/MongoDB yükleme ve Kibana/Grafik şablonlarını hazırlar.)*

- **Amaç:** Tam çalışan Spark toplu işini + Delta Lake zaman yolculuğu/atomik yazma deneyini kurmak (Kişi 1); Spark Structured Streaming akış hattını + watermark/geç veri ve yeniden başlatma deneylerini tamamlamak (Kişi 2); ES/MongoDB beslemesini ve Kibana panosunu hazırlamak (Kişi 3).
- **Sorumlu kişi:** Kişi 1 (Z5, Z7), Kişi 2 (Z8), Kişi 3 (Z6, Z9, Z10 grafik hazırlığı).
- **Destek verecek kişi:** Birbirine şema ve sink uyumu desteği.
- **Ön koşullar:** Aşama 3 tamamlanmış.
- **Yapılacak işlemler:**
  1. **Kişi 1 (Z5 & Z7):**
     - `is/toplu_is.py` dosyasını Şablon 1'in 2 toplu sorusunu çözecek biçimde geliştirin: S3 Parquet'ten okuma → eksik/hatalı kayıtların sayımı ve ayrılması/temizlenmesi → tekrar eden kayıtların tekilleştirilmesi (`dropDuplicates`) → KVKK IP maskelemesi → `ip_bilgisi.csv` boyut tablosuyla join → gruplama/toplulaştırma.
     - İki farklı koşu ile ölçülü performans kararı uygulayın (ör. `SortMergeJoin` vs `BroadcastHashJoin`, veya `spark.sql.shuffle.partitions` ayarı — 3 tekrarlı önce/sonra süreleri + `explain(mode="formatted")` çıktısı `kanit/explain-1.txt`).
     - Çalışma sırasında `http://localhost:4040` Spark UI'dan Stages ve Tasks dağılımının ekran görüntüsünü (`kanit/spark-ui-*.png`) alın (betiğin sonuna geçici bekleme veya etkileşimli çalıştırma ile).
     - Sonucu `s3://tablolar/log_ozet/` altına **Delta Lake** formatında yazın. Ardından 2. bir yazma işlemi (ör. yeni gün veya düzeltme) yapın; `DESCRIBE HISTORY` ve `versionAsOf=0` ile eski sürümü okuyun.
     - **Atomik yazma deneyi:** Büyük bir yazma işini çalışırken `Ctrl+C` ile yarıda kesin; Delta tablosunun bozulmadığını (`count()` sağlam) gösterin ve çıplak Parquet klasöründe aynı durumun neden yarım dosya riski doğurduğunu açıklayın.
  2. **Kişi 2 (Z8):**
     - `is/akis_iskelet.py` dosyasında Şablon 1'in **2 akış sorusunu** (5xx hata eşik alarmı ve en yavaş ilk 10 URL + p95/ort gecikme) çözen Structured Streaming sorgularını tamamlayın; KVKK maskelemesini uygulayın.
     - Senaryo kartındaki uyarı süresine ve geç veri profiline göre pencere boyutunu ve **watermark** süresini ayarlayın.
     - **Watermark / geç veri deneyi:** Üreticiyi karttaki `--gec-orani` ile ve ardından yüksek oranla (ör. `--gec-orani 0.5`) sabit süre çalıştırın; üreticinin bildirdiği toplam olay sayısı ile akış çıktısı toplamı arasındaki farkı (tekrar gönderilenlerin sayılmaması etkisini ayırarak!) ölçün.
     - **Yeniden başlatma (checkpoint) deneyi:** Akış işini yarıda durdurup yeniden başlatın; olayların kaybolup kaybolmadığını / iki kez sayılıp sayılmadığını ölçün; teslim garantinizi (`at-least-once` / `exactly-once`) kanıtlayın.
  3. **Kişi 3 (Z6, Z9, Z10):**
     - Toplu özet tablolarını (Kişi 1'den) ve akış alarm/özet çıktılarını (Kişi 2'den) **MongoDB** koleksiyonlarına ve **Elasticsearch** indekslerine yazan sink/yükleyici betikleri entegre edin.
     - MongoDB üzerinde 1.000 rastgele/gerçekçi sorgu ile `p50/p95/p99` yanıt sürelerini ölçün (indekssiz vs indeksli farkı da göstermek yararlıdır).
     - Kibana'da tüm panelleri (5xx oranı, yavaş URL'ler, HTTP durum kırılımı, ülke/kurum türü kırılımı) oluşturup ekran görüntüsü alın.
- **Kullanılacak araçlar:** PySpark 3.5, Delta Lake, Structured Streaming, Spark UI, Elasticsearch, Kibana, MongoDB (`pymongo`).
- **Oluşturulacak dosyalar:** `is/toplu_is.py`, `is/akis_iskelet.py`, `is/delta_deney.py`, `arama_pano/es_sorgular.py`, `arama_pano/kibana_dashboard.ndjson`, `analiz/servis_p99_test.py`, `kanit/explain-1.txt`, `kanit/spark-ui-*.png`.
- **Test ve doğrulama:**
  - Toplu iş tüm satır sayımlarını (`ham = temiz + kirli + tekrar`) dengeler.
  - Akış işi kesilip başlatıldığında hata vermeden checkpoint'ten devam eder.
  - ES sorguları ve Kibana panosu canlı veri akarken güncellenir; MongoDB `p99` ölçümü kaydedilir.
- **Beklenen sonuç:** Hem sıcak yol hem soğuk yol bağımsız olarak çalışır ve temel performans/garanti ölçümleri tamamlanmış olur.
- **Kanıt:** `explain-*.txt`, `spark-ui-*.png`, Delta history & interrupt log, watermark/restart deney tabloları, Kibana ekran görüntüsü, MongoDB `p99` ölçümü.
- **Tamamlanma kriteri:** Z5, Z6, Z7, Z8, Z9 teknik çıktıları üretildi ve doğrulandı.
- **Tahmini süre:** 2.5 gün (Oturum 5–7 — ~8–10 saat/kişi).
- **Sonraki aşamaya aktarılacak çıktı:** Tüm çalışan kodlar ve ham/işlenmiş özet çıktılar.

---

### Aşama 5 — Veri Kalitesi Bulguları (Z10) ve Uçtan Uca Entegrasyon Testi
- **Amaç:** Toplu iş ve akış çıktılarını birleştirerek Z10 bulgu grafiklerini oluşturmak; tüm Docker profilleriyle uçtan uca entegrasyonu doğrulamak.
- **Sorumlu kişi:** Kişi 3 (Z10 grafikler) + Ortak (Entegrasyon).
- **Destek verecek kişi:** Kişi 1, Kişi 2.
- **Ön koşullar:** Aşama 4 tamamlanmış.
- **Yapılacak işlemler:**
  1. *(Kişi 3)* Kişi 1'in Delta/Parquet özet sonuçlarını `analiz/toplu_grafikler.py` betiğine alıp iki toplu soruyu yanıtlayan en az 2 (tercihen 3: saatlik trafik + kurum türü bot deseni, en çok hata/gecikme üreten URL'ler, isteğe bağlı akış dakika başı hata grafiği) grafik üretin.
  2. *(Kişi 3 + Kişi 1)* Kirli veri tablosunu kesinleştirin: kaç kayıt eksik/boş, kaç kayıt tekrarlı, kaç kayıt geç kaldı ve bunlara ne yapıldı (atıldı mı, düzeltildi mi, karantina tablosuna mı alındı?).
  3. *(Ortak)* Tüm yığını (`default` + `arama` + `pano` + `servis`) ayağa kaldırıp üreticiyi 3 dakika çalıştırın; olayların Kafka → Spark Akış → ES → Kibana + MongoDB akışını ve paralelinde S3 → Spark Toplu → Delta → MongoDB akışını tek oturumda doğrulayın.
- **Kullanılacak araçlar:** Python (`matplotlib`/`seaborn`/`duckdb`/`pandas`), Docker Compose, Kibana, MongoDB.
- **Oluşturulacak dosyalar:** `analiz/toplu_grafikler.py`, `kanit/grafik-1.png`, `kanit/grafik-2.png`, `kanit/kirli-veri-ozet.csv`.
- **Test ve doğrulama:** Grafiklerdeki tüm sayıların Spark toplu iş çıktısıyla birebir uyuştuğunu doğrulama; tüm Docker konteynerlerinin `healthy`/`running` kalması.
- **Beklenen sonuç:** Uçtan uca entegre çalışan büyük veri hattı ve kanıtlı bulgu grafikleri.
- **Kanıt:** Grafik PNG'leri, kirli veri tablosu, canlı akışta Kibana ekran görüntüsü/kısa videosu.
- **Tamamlanma kriteri:** Z10'un 3 parçası (KVKK, kirli veri tablosu, 2+ grafik + altlarındaki tek cümlelik bulgu) eksiksiz tamamlandı.
- **Tahmini süre:** 1 gün (Oturum 7–8 — ~3–4 saat/kişi).
- **Sonraki aşamaya aktarılacak çıktı:** Tam entegre çalışan sistem ve Z10 bulguları.

---

### Aşama 6 — Sistem Kırılma Deneyleri (Z11 — Notun %20'si!)
- **Amaç:** Sistemin nerede kırıldığını teorik olarak analiz etmek ve en az 3 somut kırılma senaryosunu (her üye 1 deney) gerçek ortamda test edip kanıtlamak.
- **Sorumlu kişi:** Ortak (Her üye kendi katmanının deneyini yürütür; Kişi 3 Z11 tablosunu ve özetini derler).
- **Destek verecek kişi:** Tüm ekip birbirinin log/görüntülerini çapraz inceler.
- **Ön koşullar:** Aşama 5 uçtan uca entegrasyon tamamlanmış.
- **Yapılacak işlemler:**
  1. *(Ortak)* Mimari üzerindeki **en az 3 (ideal olarak 4–5) kırılma noktasını** tablolayın (tetikleyen, belirti, üretimde çözüm).
  2. *(Kişi 2 — Deney 1: Kafka Düğüm Kaybı veya Tepe Yük)* Akış çalışırken `docker compose stop kafka` çalıştırın (veya üreticiyi senaryo kartındaki tepe çarpanının üzerine çıkarın: `--hiz <tepe_ustu>`). Üretici zaman aşımını, Spark consumer lag / hata logunu ve toparlanma davranışını kaydedin.
  3. *(Kişi 2 — Deney 2: Geç Veri Patlaması)* Üreticiyi `--gec-orani 0.5` ile çalıştırıp watermark sonrası düşen olay sayısını ve pano/alarm doğruluğunun nasıl bozulduğunu ölçün.
  4. *(Kişi 1 — Deney 3: S3 Depo Kesintisi / Küçük Dosya / Çarpıklık)* Toplu iş veya akış çalışırken `docker compose stop s3` (SeaweedFS servis adı kontrol edilecek) ile depo erişim hatasını ve yarım kalan Parquet vs Delta korumasını gözlemleyin; veya 10.000 küçük dosya ile `LIST`/sorgu gecikmesini ölçün.
  5. *(Kişi 3 — Deney 4: ES/Kibana Bellek Baskısı veya MongoDB Yavaşlama)* ES'e yüksek hacimli yazma/sorgulama veya bellek kısıtlaması altında gecikme artışı/`429`/`OOM` belirtisini gözlemleyin (`[Ek Güvenlik Notu]` Docker'ı tamamen çökertmek yerine konteyner loglarından belirtiyi net yakalayın).
  6. Her deney için zorunlu 3 bilgiyi yazın: **(1) Neye bakınca gördünüz (hata mesajı, gecikme, eksik sonuç), (2) Tetikleyen ne, (3) Gerçek üretim sisteminde ne yapardınız?**
- **Kullanılacak araçlar:** Docker Compose (`stop`, `stats`, `logs`), `uretici.py`, Spark UI, Elasticsearch/MongoDB logları.
- **Oluşturulacak dosyalar:** `kanit/kirilma-deneyi-1-kafka.txt` / `.png`, `kanit/kirilma-deneyi-2-s3.txt` / `.png`, `kanit/kirilma-deneyi-3-es.txt` / `.png`, güncellenmiş `kanit/olcumler.csv`.
- **Test ve doğrulama:** Deney sonrası `docker compose start ...` ile sistemin temiz duruma geri döndüğünü doğrulama.
- **Beklenen sonuç:** "Sistem nerede kırılır?" sorusunun ezbersiz, gerçek log ve metriklerle yanıtlanması.
- **Kanıt:** `kanit/kirilma-deneyi.*` dosyaları (ekran görüntüleri ve tam terminal/log çıktıları).
- **Tamamlanma kriteri:** Z11 tablosunda en az 3 kırılma noktası, en az 1 (planımızda 3) gerçek deney kanıtıyla belgelenmiş olmalı.
- **Tahmini süre:** 1.5 gün (Oturum 8–9 — ~4–5 saat/kişi).
- **Sonraki aşamaya aktarılacak çıktı:** Z11 deney kanıtları ve Z0 son güncelleme girdileri.

---

### Aşama 7 — Z0 Finalizasyonu, Rapor Yazımı, Sıfırdan Çalıştırma Testi ve Teslim
- **Amaç:** Z0'daki tüm `?` işaretlerini kapatmak, raporu yönerge formatında (≤25 sayfa) tamamlamak, sıfırdan çalıştırma testini yapmak, `teslim` etiketini oluşturup SABIS'e yüklemek.
- **Sorumlu kişi:** Ortak (Sıfırdan test: kodu en az yazan veya çapraz üye; Rapor birleştirme: Kişi 3 koordinasyonunda üçü birden).
- **Destek verecek kişi:** Tüm ekip.
- **Ön koşullar:** Aşama 6 tamamlanmış, `kanit/olcumler.csv` eksiksiz.
- **Yapılacak işlemler:**
  1. *(Ortak)* **Z0 son hâlini** ve garanti tablosunu tamamlayın; kitteki tek-makine sadeleştirmelerini ve üretim karşılıklarını yazın.
  2. *(Herkes kendi bölümünü)* Bölüm 8'deki rapor iş bölümüne göre raporu yazın; **Özet** bölümünü en son yazın. **Z12 Yapay Zekâ Kullanım Beyanı** ve **Katkı Beyanı**'nı doldurup 3 üyenin onayını alın.
  3. *(Ortak)* **Sayısal Tutarlılık Denetimi:** Raporda geçen her ölçüm sayısını `kanit/olcumler.csv` ile tek tek karşılaştırın; ölçülmemiş tek bir sayı kalmadığından emin olun (9.4 kuralı!).
  4. *(Sıfırdan Çalıştırma Testi)* Deponuzu **boş bir klasöre** `git clone` ile indirin ve yalnızca `README.md` adımlarını izleyerek sistemi sıfırdan çalıştırın. Eksik komut veya hatalı yol varsa `README.md`'yi düzeltin. (Not: `docker compose down -v` veriyi siler — temiz test için kullanın ama önce kanıtları aldığınızdan emin olun!)
  5. *(Teslim Etiketi)* Tüm değişiklikleri commit edin:
     - `git tag teslim`
     - `git push origin teslim`
     - `git rev-parse teslim` çıktısını raporun kapak sayfasına yazın.
  6. Dosya adlarını doğrulayın (`BSM461_Proje_<şube>_<grupkodu>.pdf` ve `BSM461_Proje_<şube>_<grupkodu>_sunum.pdf`) ve **11 Aralık 2026 Cuma, 23:59**'dan önce SABIS'e yükleyin.
- **Kullanılacak araçlar:** Git, GitHub, PDF düzenleyici (LaTeX/Word/Markdown→PDF), Docker Desktop.
- **Oluşturulacak dosyalar:** Güncel `README.md`, `BSM461_Proje_<şube>_<grupkodu>.pdf`, `BSM461_Proje_<şube>_<grupkodu>_sunum.pdf`, GitHub `teslim` etiketi.
- **Test ve doğrulama:** Boş klasörde `README.md` ile sıfırdan ayağa kalkma testi başarılı; PDF sayfa sayısı (ekler hariç) ≤ 25; git tag commit hash kapakta yazılı.
- **Beklenen sonuç:** Teslim kurallarına %100 uyumlu, tekrarlanabilir depo ve eksiksiz rapor/sunum.
- **Kanıt:** GitHub'da görünen `teslim` etiketi, SABIS yükleme makbuzu/ekran görüntüsü.
- **Tamamlanma kriteri:** SABIS'e yükleme tamamlandı, GitHub deposu `public` ve `teslim` etiketi pushlandı.
- **Tahmini süre:** 2 gün (Oturum 9–10 — 10–11 Aralık 2026).
- **Sonraki aşamaya aktarılacak çıktı:** Aşama 8 (Sunum provası).

---

### Aşama 8 — Sunum Provası ve Yedek Ekran Kaydı (Teslim Sonrası — 13./14. Hafta)
- **Amaç:** 10 dakika sunum + 2 dakika soru-cevap biçimine tam hazırlanmak ve tüm üyelerin her soruya yanıt verebilmesini sağlamak.
- **Sorumlu kişi:** Ortak.
- **Ön koşullar:** Teslim yapılmış (`_sunum.pdf` SABIS'te).
- **Yapılacak işlemler:**
  1. Akış hattının çalışırkenki (Kafka → Spark → Kibana güncellenirkenki) 1,5–2 dakikalık yedek ekran kaydını hazırlayın (canlı gösterim aksarsa anında açılacak).
  2. 10 dakikalık zaman tutarak en az 2 tam prova yapın (0–2 dk Z0, 2–5 dk 2 büyük karar + ölçümler, 5–7 dk canlı/kayıt demo, 7–9 dk kırılma deneyi, 9–10 dk bulgu).
  3. Çapraz soru-cevap çalışın: Kişi 1'e *"Watermark süresini neden X saniye seçtiniz?"*, Kişi 2'ye *"Parquet'te neden zstd/snappy seçtiniz?"*, Kişi 3'e *"Broadcast join neden Exchange kaldırdı?"* gibi sorular yöneltin.
- **Tamamlanma kriteri:** Sunum tam 10 dakikada bitiyor ve 3 üye de tüm kararları gerekçesiyle anlatabiliyor.
- **Tahmini süre:** 13. haftadan önce 2–3 saatlik ortak prova.

---

## 6. Teknik Analiz Soruları ve Pano Tasarımı (Şablon 1)

### 6.1. Akış Analizi Soruları (Z8)

#### Akış Sorusu 1 (Eşik Aşımı / Hata Patlaması Alarmı)
* **Soru:** *"Son 5 dakikalık pencerede HTTP `5xx` (500–599) sunucu hata oranı senaryo kartındaki kritik eşiği aşan URL yolları (`yol`) hangileridir ve aynı penceredeki toplam istek/hata sayısı nedir?"*
* **Amaç:** E-ticaret sitesindeki ödeme, sepet veya API uç noktalarındaki ani sunucu çöküşlerini (5xx patlamalarını) saniyeler içinde tespit edip uyarı üretmek.
* **Veri alanları:** `olay_zamani` (event time), `yol`, `durum`.
* **Teknoloji:** Apache Kafka (`web-loglari`) + Spark Structured Streaming (`window` + `watermark`).
* **Uygulanma yöntemi:** `olay_zamani` `TimestampType`'a çevrilir; `withWatermark("olay_zamani", "<W> seconds")` tanımlanır. `groupBy(window("olay_zamani", "5 minutes", "1 minute"), "yol")` üzerinden toplam istek (`count(*)`) ve 5xx hata sayısı (`sum(when(durum >= 500, 1).otherwise(0))`) hesaplanarak oran bulunur; senaryo kartı eşiğini geçenler filtrelenip alarm üretilir.
* **Beklenen çıktı:** `(pencere_baslangic, pencere_bitis, yol, toplam_istek, hata_5xx_sayisi, hata_orani, alarm_durumu)` tablosu.
* **Gösterim:** MongoDB `canli_alarmlar` koleksiyonuna yazılır ve Elasticsearch `log-alarmlar` indeksi üzerinden Kibana'da eşik çizgili zaman serisi grafiği + kırmızı uyarı tablosu olarak gösterilir.

#### Akış Sorusu 2 (Sıralama / Gecikme Darboğazı Tespiti)
* **Soru:** *"Son 5 dakikada en yüksek ortalama ve yaklaşık 95. yüzdelik (`approx_percentile`) yanıt süresine (`sure_ms`) sahip ilk 10 URL yolu hangileridir ve bu yolların ürettiği ortalama yanıt boyutu (`bayt`) nedir?"*
* **Amaç:** Sistem henüz `5xx` hatası vermeden önce oluşan veritabanı kilitlenmesi veya yavaş servis darboğazlarını (latency spike) yakalamak.
* **Veri alanları:** `olay_zamani`, `yol`, `sure_ms`, `bayt`, `durum`.
* **Teknoloji:** Apache Kafka + Spark Structured Streaming.
* **Uygulanma yöntemi:** 5 dakikalık tumbling/sliding pencere ve watermark altında `yol` bazında `avg("sure_ms")`, `expr("percentile_approx(sure_ms, 0.95)")`, `sum("bayt")` hesaplanır; `foreachBatch` içinde en yavaş ilk 10 `yol` sıralanıp servis deposuna ve ES'e aktarılır. *(Not: Sıralama/top-10 için Spark Structured Streaming çıktısında `complete` mode veya `foreachBatch` içinde batch bazlı sıralama kullanılır.)*
* **Beklenen çıktı:** Pencere başına en yavaş ilk 10 `yol`, ortalama ve p95 gecikme (ms), toplam trafik (bayt).
* **Gösterim:** Kibana'da yatay çubuk grafik ("En Yavaş İlk 10 Yol — Ort. vs P95 ms") ve MongoDB'de son pencere dokümanı.

### 6.2. Toplu Analiz Soruları (Z5, Z10)

#### Toplu Soru 1 (Zaman Eğilimi ve Boyut Join — Trafik ve Bot Profili)
* **Soru:** *"14 günlük geçmiş veride günün saatine (00–23) göre toplam istek hacmi ile 4xx/5xx hata oranı nasıl değişmektedir ve `ip_bilgisi.csv` boyut tablosundaki ülke/kurum türü kırılımında otomatik/bot görünümlü trafik hangi saatlerde yoğunlaşmaktadır?"*
* **Amaç:** Kapasite planlaması için tepe trafik saatlerini belirlemek ve veri merkezi/bot kaynaklı trafiği gerçek kullanıcı trafiğinden ayırmak.
* **Veri alanları:** `olay_zamani`, `ip` (orijinal IP boyut join'inde kullanılır, çıktıya yalnızca **maskelenmiş IP / ülke / kurum türü** yazılır — KVKK!), `durum`, `ajan`, `ip_bilgisi.csv` (`ulke`, `kurum_turu`).
* **Teknoloji:** S3 Parquet + Spark DataFrame SQL + `BroadcastHashJoin` + Delta Lake + Python/R grafik.
* **Uygulanma yöntemi:** Temizlenmiş ve tekilleştirilmiş log DataFrame'i, küçük boyut tablosu olan `ip_bilgisi.csv` ile `broadcast(boyut_df)` kullanılarak `ip` üzerinden join edilir (böylece büyük olay tablosu shuffle'dan geçmez). Ardından `hour("olay_zamani")` ve `kurum_turu` bazında toplulaştırma yapılır; sonuç Delta Lake'e yazılır.
* **Beklenen çıktı:** 24 saat × kurum türü bazlı trafik, ortalama gecikme, 4xx/5xx hata oranı tablosu.
* **Gösterim:** Rapor Bölüm 10'da çift eksenli/gruplanmış saatlik trafik & hata çizgi grafiği (`kanit/grafik-1.png`) ve altında tek cümlelik bulgu; ayrıca MongoDB `saatlik_analiz` koleksiyonunda servis edilir.

#### Toplu Soru 2 (Sıralama / Kök Neden — Maliyet ve Hata Pareto Analizi)
* **Soru:** *"Hangi URL yolları ve HTTP yöntemleri (`yontem`) 14 gün boyunca toplam `4xx/5xx` hata yükünün ve harcanan toplam yanıt süresinin (`sure_ms`) en büyük payını oluşturmaktadır; bu hatalar belirli ülke veya kurum türlerinde yoğunlaşmakta mıdır?"*
* **Amaç:** Mühendislik ekibinin iyileştirme önceliğini belirlemek (en çok hata ve gecikme maliyeti doğuran ilk yolları tespit etmek).
* **Veri alanları:** `yol`, `yontem`, `durum`, `sure_ms`, `bayt`, `ip` + `ip_bilgisi.csv`.
* **Teknoloji:** S3 Parquet + Spark SQL + Delta Lake + Python/R grafik.
* **Uygulanma yöntemi:** Geçerli/temiz loglarda `durum >= 400` filtresi Parquet okuyucuya itilir (`PushedFilters`). `ip_bilgisi` join'i sonrası `(yol, yontem, ulke)` bazında hata adedi, hata oranı ve toplam `sure_ms` hesaplanır; hata adedine göre azalan sıralanır.
* **Beklenen çıktı:** En sorunlu ilk 15 `(yol, yontem)` kombinasyonu, hata oranları ve ülke/kurum dağılımı.
* **Gösterim:** Rapor Bölüm 10'da Pareto / yığılmış çubuk grafiği (`kanit/grafik-2.png`) ve altında tek cümlelik bulgu; MongoDB `yol_saglik_ozeti` koleksiyonu.

### 6.3. Elasticsearch Arama Senaryoları (Z9)
1. **Arama Senaryosu 1 — Kritik Hata ve Yavaşlık Teşhisi:** Belirli bir zaman aralığında (`@timestamp` / `olay_zamani`), `durum: [500 TO 599]` ve `sure_ms >= 1000` olan, `yol` alanında belirli bir uç nokta terimini (ör. `/odeme` veya `checkout` — özel path/token analizörü ile eşleşen) içeren kayıtların aranması + `terms` (en sık yol) ve `date_histogram` toplama (*aggregation*) sorgusu.
2. **Arama Senaryosu 2 — Bot / Şüpheli İstemci Analizi:** `ajan` (`text` + `keyword`) alanında bot/crawler belirteçlerini arayan ve `ip_maskeli` (`keyword`) + `durum` üzerinden çoklu `terms` aggregation döndüren sorgu.

### 6.4. Kibana Pano Tasarımı (Z9)
Kibana'da (`http://localhost:5601` `[Varsayım: kitteki standart Kibana portu]`) Elasticsearch üzerindeki `web-loglari-*` ve `log-alarmlar-*` veri görünümlerinden beslenen 4 panelli tek ekran (*E-Ticaret Web Log İzleme Panosu*):
1. **Zaman Serisi (Line/Area):** Dakikalık toplam istek sayısı ve 5xx hata oranı (%) (eşik referans çizgili).
2. **En Yavaş Yollar (Horizontal Bar):** Ortalama ve p95 `sure_ms` değerine göre ilk 10 `yol`.
3. **HTTP Durum & Yöntem Dağılımı (Donut / Stacked Bar):** 2xx, 3xx, 4xx, 5xx oranları ve `GET`/`POST`/`PUT` dağılımı.
4. **Maskelenmiş IP / Ülke / Kurum Türü Tablosu (Data Table + Top Metric):** En çok istek atan maskelenmiş `/24` IP blokları, kurum türü ve toplam hata sayısı.

### 6.5. Veri Kalitesi Kontrolleri ve KVKK (Z10)
| Kontrol / Kural | Uygulama Yeri | Karar (At / Düzelt / Karantina) |
| :--- | :--- | :--- |
| **KVKK — IP Maskeleme** | Hem `toplu_is.py` hem `akis_iskelet.py` (ES/MongoDB/Delta'ya yazmadan **önce**) | IPv4 son okteti sıfırlanır (`a.b.c.0/24`) veya tuzlu SHA-256 ön ekine çevrilir; boyut join'i yalnızca bellek içi geçişte orijinal IP ile yapılıp ham IP kalıcı özetlere ve ES'e **yazılmaz**. |
| **Eksik / NULL Alanlar** | Spark toplu ve akış | `olay_zamani`, `yol` veya `durum` NULL ise satır sayılır ve `s3://islenmis/karantina/` (toplu) / ayrı hata sayacına alınır; ana analiz metriklerine katılmaz. |
| **Aralık / Tip Dışı Değerler** | Spark toplu ve akış | `sure_ms < 0` veya `bayt < 0` veya `durum` 100–599 dışındaysa kirli kayıt olarak sayılır ve dışlanır/karantinaya alınır. |
| **Tekrar Eden Kayıtlar** | Spark toplu ve akış | Topluda `dropDuplicates(["olay_zamani", "ip", "yontem", "yol", "durum", "sure_ms"])` (varsa `olay_id` ile); akışta watermark destekli `dropDuplicates` veya MongoDB/ES tarafında deterministik `_id` ile idempotent `upsert`. |
| **Geç Gelen Olaylar** | Spark akış | Watermark süresi içinde gelenler pencereye dahil edilir; watermark dışı kalanlar düşer ve Z8 deneyinde sayılır (toplu hatta gecikme fark etmeksizin tüm tarih yeniden işlenir). |

---

## 7. GitHub Depo ve Çalışma Düzeni

### 7.1. Önerilen Klasör Düzeni (Başlangıç Kitine Uyumlu)

> Ödev yönergesi Bölüm 7'de verilen başlangıç kiti yapısı kökte `docker-compose.yml`, `dogrula.sh`, `araclar/`, `is/`, `analiz/` ve `kanit/` dizinlerini bekler. Kitteki mevcut dosya yolları ve çalıştırma komutları **bozulmadan korunmalı**; yalnızca aşağıdaki ek klasörler entegre edilmelidir. (`bsm461-proje-kit` klonlandığı ilk gün gerçek dosya adlarıyla birebir doğrulanacaktır.)

```text
BSM461_Proje_<şube>_<grupkodu>/
├── README.md                        # Sıfırdan kurulum, grup kodu, üretici komutu, profil açma adımları
├── .gitignore                       # Ham veri (*.jsonl, *.parquet, delta/, checkpoint/), .env hariç tutulur
├── docker-compose.yml               # Kitteki dosya; değişiklik yapıldıysa README'de belgelenir
├── dogrula.sh                       # Kit doğrulama betiği (korunur)
├── araclar/                         # Kit araçları (korunur) + paylaşılan küçük yardımcılar
│   ├── uretici.py                   # Kitin orijinal üreticisi (değiştirilmez)
│   ├── senaryo.py
│   ├── dogrula.py
│   ├── arama_ornek.py
│   └── kvkk_ve_kalite.py            # [Ek] Paylaşılan KVKK maskeleme & temizlik yardımcı fonksiyonları
├── is/                              # Spark işleri (toplu ve akış)
│   ├── dogrula_spark.py             # Kit doğrulama (korunur)
│   ├── toplu_is.py                  # [Kişi 1] Temizleme, join, Z5 sorguları, Delta Lake yazma
│   ├── parquet_kodek_test.py        # [Kişi 1] Z2 biçim ve kodek kıyaslama ölçümleri
│   ├── delta_deney.py               # [Kişi 1] Z7 zaman yolculuğu ve atomik yazma testi
│   ├── bolumleme_olcum.py           # [Kişi 2] Z3 aday anahtar ve sıcak nokta/tuzlama ölçümü
│   └── akis_iskelet.py              # [Kişi 2] Z8 Kafka → Spark Structured Streaming → ES/MongoDB
├── arama_pano/                      # [Kişi 3] Z6 ve Z9 yapılandırma ve sorgu kodları
│   ├── es_mapping.json              # Özel Elasticsearch mapping ve analizör tanımı
│   ├── es_sorgular.py               # Standart vs özel analizör, arama ve aggregation testleri
│   └── kibana_dashboard.ndjson      # Dışa aktarılmış Kibana pano tanımı
├── analiz/                          # [Kişi 3] Z6 p99 ve Z10 grafik betikleri
│   ├── servis_p99_test.py           # MongoDB erişim deseni & p99 gecikme ölçüm betiği
│   └── toplu_grafikler.py           # Z10 en az 2 bulgu grafiğini üreten Python/R betiği
├── testler/                         # [Ek Öneri] Küçük doğrulama/birim testleri
│   ├── test_kvkk_kalite.py          # Maskeleme ve kirli veri kuralları testi
│   └── test_uc_uca_duman.sh         # Entegrasyon duman testi (hızlı doğrulama)
├── rapor/                           # [Ek] Rapor kaynak dosyaları (nihai PDF SABIS'e yüklenir)
└── kanit/                           # Zorunlu kanıt klasörü
    ├── ortam.png
    ├── senaryo.txt
    ├── olcumler.csv                 # Tüm ölçümler: bileşen, deney, parametre, tur1/2/3, ort, birim
    ├── explain-1.txt
    ├── spark-ui-*.png
    ├── kibana-pano.png
    ├── grafik-1.png
    ├── grafik-2.png
    └── kirilma-deneyi-*.*           # Z11 deney logları ve ekran görüntüleri
```

### 7.2. Git Çalışma Düzeni
* **Branch Stratejisi:**
  * `main`: Her zaman çalışır durumda tutulan ana dal (doğrudan push yapılmaz).
  * Kişisel özellik dalları: `feat/kisi1-toplu-delta`, `feat/kisi2-akis-kafka`, `feat/kisi3-es-mongo-analiz`, `docs/rapor-teslim`.
* **Dosya Çakışmalarının Önlenmesi:**
  * Her üye yalnızca kendi birincil kod dosyalarında düzenleme yapar (`toplu_is.py` → Kişi 1; `akis_iskelet.py` → Kişi 2; `arama_pano/` + `analiz/` → Kişi 3).
  * Paylaşılan dosyalar (`araclar/kvkk_ve_kalite.py`, `kanit/olcumler.csv`, `README.md`) üzerinde yalnızca **küçük, eklemeli** PR'larla çalışılır.
* **Pull Request ve Kod İncelemesi:** Her PR en az **1 diğer üye** tarafından incelenip onaylandıktan sonra `main`'e merge edilir.
* **Commit Düzeni:** Kısa, anlaşılır ön ekler kullanılır (`feat(z5): broadcast join optimizasyonu eklendi`, `exp(z2): zstd ve snappy olcumleri eklendi`, `docs(z0): garanti tablosu guncellendi`).
* **Entegrasyon Sorumlusu:** Aşama 1–4'te `main` dalı entegrasyon kontrolünü **Kişi 1** ve **Kişi 2** dönüşümlü yürütür; Aşama 7'deki **"boş klasörde README'den sıfırdan ayağa kaldırma"** testini kodun bir bölümüne daha az dokunmuş çapraz üye (ör. toplu/akış çekirdeği için **Kişi 3**, ES/Mongo kurulumu için **Kişi 1**) yapar.
* **Ortak Test Zamanları:** Aşama 2 sonu (şema sözleşmesi testi), Aşama 5 (uçtan uca entegrasyon) ve Aşama 7 (teslim öncesi sıfırdan test).

---

## 8. Rapor İş Bölümü (Ödev Yönergesi Bölüm 6 Sırasıyla)

> **Biçim Kuralları:** Ekler hariç **en fazla 25 sayfa**, ≥11 punto, tüm şekil/tablo numaralı ve başlıklı, her sayı birimli, kaynakçalı.

| # | Rapor Bölümü | Bileşen | İçerik ve Dayanacağı Ölçüm / Teknik Çıktı | Sorumlu Yazar | Önerilen Sayfa |
| :---: | :--- | :---: | :--- | :--- | :---: |
| **1** | Kapak | — | Grup kodu, şube, 3 üye, Şablon 1, `senaryo.txt` özeti, GitHub linki ve `git rev-parse teslim` commit hash. | Kişi 3 | 1 |
| **2** | Özet | — | 2 akış + 2 toplu soru, kurulan sistemin 1 paragraflık özeti, ölçülmüş en önemli 3 bulgu *(en son yazılır)*. | Ortak | 0,5 |
| **3** | Mimari | **Z0** | Doldurulmuş omurga şeması (ürün+sürüm) + 6 oklu garanti tablosu + kit sadeleştirmeleri ve üretim karşılıkları. | Ortak (Taslak & Final) | 2 |
| **4** | Ölçek ve eşik kararı | **Z1** | Zarf arkası hesap (olay/sn, bayt, gün, tepe yük, Parquet boyutu), H1 eşik tablosu kararı, 10× ve 100× senaryosu (`senaryo.txt`, `olcumler.csv`). | Kişi 3 (Kişi 1'in Parquet oranıyla) | 1 |
| **5** | Depolama: biçim, nesne deposu, tablo biçimi | **Z2, Z4, Z7** | JSON vs Parquet & snappy/zstd/gzip ölçümleri (`olcumler.csv`), `ReadSchema`/`PushedFilters`, S3 `tarih=` dizini, dosya sayısı/küçük dosya birleştirme, `LIST`/atomik rename riski, Delta `DESCRIBE HISTORY` + `versionAsOf` + `Ctrl+C` yarıda kesme deneyi. | Kişi 1 | 3 |
| **6** | Bölümleme, çoğaltma, tutarlılık | **Z3** | Aday anahtarlar, sıcak nokta oranı (`en dolu ÷ ort.`), çözüm (anahtar/tuzlama) önce-sonra ölçümü, kitte vs üretimde çoğaltma, CAP (C vs A) ve PACELC sınıfı, tekrar eden olayda idempotentlik sonucu. | Kişi 2 | 2 |
| **7** | Toplu hat | **Z5** | 2 toplu sorunun Spark akışı, `ip_bilgisi.csv` join stratejisi, `explain-1.txt` Exchange/filter yorumu, `spark-ui-*.png` ekran görüntüsü, en az 1 ölçülü performans kararı (3 tekrar önce/sonra). | Kişi 1 | 3 |
| **8** | Akış hattı | **Z8** | Kafka konu bölüm/anahtar hesabı, `acks=all`/idempotent analizi, 2 akış sorusu, pencere/watermark gerekçesi, 2 farklı `--gec-orani` kaçan olay ölçümü, restart (checkpoint) deneyi ve teslim garantisi. | Kişi 2 | 3 |
| **9** | Servis deposu ve arama/pano | **Z6, Z9** | Erişim deseni tablosu, MongoDB modeli, shard anahtarı tartışması ve `p99` gecikme ölçümü; ES mapping + analizör kıyaslaması, 1 arama + 1 aggregation sorgusu, Kibana pano görüntüsü. | Kişi 3 | 2 |
| **10** | Veri kalitesi ve bulgular | **Z10** | KVKK IP maskeleme notu, kirli veri tablosu (eksik/boş/tekrar sayıları ve işlem kararı), Python/R ile 2+ grafik ve altlarında 1 cümlelik bulgular. | Kişi 3 (Kişi 1 & 2 sayımlarıyla) | 2 |
| **11** | **Bu sistem nerede kırılır?** | **Z11** | En az 3 kırılma noktalı tablo + 3 gerçek kırılma deneyinin (Kafka/hız, S3/küçük dosya, ES/geç veri) belirti, tetikleyici, log/ekran kanıtı ve üretimde çözümü. | Ortak (Derleyen: Kişi 3) | ≥ 2 (2,5) |
| **12** | Yapay zekâ kullanım beyanı | **Z12** | Hangi araç, hangi adımda, ne oranda kullanıldı; her üyenin doğrulama sorumluluğu. | Ortak | 0,5 |
| **13** | Katkı beyanı | — | Her üyenin teknik katkıları, adlar ve 3 üyenin onayı. | Ortak | 0,5 |
| **Ekler** | Ekler *(sayfa sınırına dahil değil)* | — | `ortam.png` (`dogrula.sh --tam`), ek `explain` / uzun ölçüm tabloları, kaynakça. | Ortak | Sınırsız |

*(Toplam ana gövde: ~23 sayfa — 25 sayfa üst sınırına güvenli uyum.)*

---

## 9. Sunum İş Bölümü (12 Dakika — 13. ve 14. Hafta)

* **İlk Slayt:** Doldurulmuş omurga şeması (Z0) olmak **zorundadır**.
* **Hazırlık İlkesi:** Her üye kendi anlattığı slaytların yanı sıra **diğer iki üyenin mimari kararlarını, ölçümlerini ve kırılma deneylerini** açıklayabilecek şekilde çapraz prova yapar.

| Zaman Aralığı | Sunum Bölümü | Anlatıcı | İçerik ve Vurgu |
| :--- | :--- | :---: | :--- |
| **0:00 – 2:00** | Doldurulmuş Omurga Şeması (Z0) + Ölçek (Z1) | **Kişi 3** | Şablon 1 problemi, her kutudaki araç, okların garanti etiketleri, senaryo kartı hızı ve ölçek eşik kararı. |
| **2:00 – 3:30** | Büyük Karar 1: Depolama, Biçim, Performans ve Delta (Z2, Z5, Z7) | **Kişi 1** | JSON → Parquet/kodek kazancı (ölçümlü), Broadcast vs SortMerge join önce/sonra ölçümü ve Spark UI, Delta atomik yazma deneyi. |
| **3:30 – 5:00** | Büyük Karar 2: Sıcak Nokta ve Watermark/Teslim Garantisi (Z3, Z8) | **Kişi 2** | Çarpık IP dağılımı önce/sonra, Kafka bölüm/anahtar seçimi, iki geç-veri oranında watermark ölçümü ve checkpoint restart testi. |
| **5:00 – 7:00** | Sistem Çalışırken Canlı Gösterim (veya Yedek Ekran Kaydı) | **Kişi 2 + Kişi 3** | `uretici.py` akarken Kafka → Spark Akış → ES → Kibana panosunun ve MongoDB alarm sorgusunun canlı güncellenmesi *(aksaklıkta anında yedek videoya geçilir)*. |
| **7:00 – 9:00** | Sistem Nerede Kırılır? (Z11) | **Kişi 1 + Kişi 2** | Denenen kırılmaların canlı/kanıtlı özeti: Kafka kesintisi/tepe hız veya S3/geç-veri kırılması — belirti, log kanıtı ve üretimdeki mimari çözümü. |
| **9:00 – 10:00** | Analizden Bir Bulgu ve Arama/Pano (Z9, Z10) | **Kişi 3** | KVKK uygulaması, kirli veri özeti, ES özel analizör sonucu ve toplu analiz grafiklerinden en çarpıcı 1 e-ticaret trafik/hata bulgusu. |
| **10:00 – 12:00** | Soru–Cevap | **3 Üye Birlikte** | Hoca hangi üyeye hangi bileşenden soru yöneltirse o üye doğrudan sayısal ölçümüyle yanıtlar. |

---

## 10. Risk ve Hata Yönetimi

| Risk Adı | Neden Oluşur? | Belirti | Etkisi | Önleme Yöntemi | Çözüm / Kurtarma | Sorumlu |
| :--- | :--- | :--- | :--- | :--- | :--- | :---: |
| **Docker RAM / CPU Yetersizliği** | Kafka + Spark + ES + Kibana + MongoDB aynı anda ~7+ GB RAM ister. | Konteyner `Exit 137 (OOMKilled)`, Kibana veya ES açılmıyor. | Geliştirme ve canlı demo durur. | Docker Desktop RAM'i **en az 7–8 GB** yapmak; yalnızca toplu iş çalışırken `--profile arama/pano` kapalı tutmak. | ES JVM heap'i (`ES_JAVA_OPTS=-Xms512m -Xmx512m` `[Ek Öneri]`) kısıtlamak veya profilleri sırayla açmak. | Kişi 3 / Ortak |
| **Sıcak Nokta & Straggler** | Şablon 1'de birkaç IP trafiğin çoğunu üretir (Z3/H3/H5). | Spark UI'da görevlerin %90'ı biter, 1 görev uzun süre bekler ("iş %99'da takıldı"). | Toplu ve akış işleri yavaşlar, bellek tek görevde şişer. | Bölüm anahtarı olarak saf `ip` seçmemek; `yol` veya `ip + salt` kullanmak. | Tuzlama (*salting*) veya broadcast join ile shuffle'ı azaltmak. | Kişi 2 / Kişi 1 |
| **Küçük Dosya Problemi** | S3'e sık micro-batch veya çok bölümlü yazma (Z4/H4). | `s3://ham` veya `tablolar` altında binlerce KB'lık dosya; `LIST` ve okuma 40× yavaşlar. | Z5 toplu sorguları çok yavaşlar. | Spark yazarken `coalesce(N)` kullanmak, günlük/uygun bölümleme (`tarih=...`) yapmak. | Mevcut küçük dosyaları tek seferlik compaction işi ile ≥64–128 MB dosyalarda birleştirmek. | Kişi 1 |
| **Veri Kaybı / Tekrar Eden Kayıtlar** | Çökme sonrası offset kayması veya üreticinin bilerek ürettiği duplicate kayıtlar. | Toplam olay sayısı ile sonuç toplamı uyuşmaz (ör. 100 yerine 95 veya 105). | Z8 ve Z10 bulguları yanlış çıkar. | `acks=all`, idempotent üretici, Spark checkpoint ve deterministik tekilleştirme / `upsert`. | Topluda `dropDuplicates`, akışta checkpoint + MongoDB/ES deterministik `_id` kullanımı. | Kişi 2 |
| **Geç Veri & Watermark Dengesizliği** | Watermark çok kısa seçilirse geç gelen olay düşer; çok uzun seçilirse sonuç gecikir. | Yüksek `--gec-orani` altında pano/alarm eksik sayar veya state belleği büyür. | Yanlış alarm veya geç alarm. | Senaryo kartındaki uyarı süresi ile geç veri gecikmesi arasında ölçülü denge kurmak. | İki geç-veri oranında ölçüm yapıp watermark'ı karttaki kayıp sınırına göre kalibre etmek. | Kişi 2 |
| **Ölçülmemiş / Tutarsız Sayı Hatası** | Eski grup koduyla veya tek koşuyla alınan sayıların raporda farklı yazılması. | Rapordaki sayı ile `olcumler.csv` veya jüri kontrolü uyuşmaz. | **İlgili bileşenden 0 puan!** | Grup kodunu Aşama 1'de kilitlemek; her ölçümü 3 kez alıp doğrudan `olcumler.csv`'ye yazmak. | Aşama 7'de sayısal çapraz denetim yapmak; şüpheli ölçümü yeniden koşturmak. | Kişi 3 / Ortak |
| **Entegrasyon Çatışması** | Kişi 1, 2, 3'ün alan adları veya KVKK maskeleme formatını farklı yazması. | Akış veya toplu çıktı ES/MongoDB'ye yazarken şema hatası verir. | Son günlerde entegrasyon kilitlenir. | Aşama 2'de ortak veri sözleşmesi + `kvkk_ve_kalite.py` sabitlemesi. | Ortak şema yardımcı dosyasını güncelleyip uçtan uca duman testini çalıştırmak. | Ortak |
| **Zaman Yönetimi (10 Günlük Sprint)** | Teslim **11 Aralık 2026**; Z11 ve rapor sona sıkışabilir. | 10 Aralık'ta hâlâ akış veya kırılma deneyi bitmemiş olur. | Rapor kalitesi düşer veya `README` testi yapılamaz. | 8 Aralık akşamına kadar teknik kodları kilitleyip son 3 günü Z11 + Rapor + Sıfırdan test'e ayırmak. | Gerekirse isteğe bağlı derinleştirmeleri kesip Z0–Z12 zorunlu tabanını güvenceye almak. | Tüm Ekip |

---

## 11. Zaman Çizelgesi (2 Aralık – 11 Aralık 2026 Teslim + 13.–14. Hafta Sunum)

*(Mevcut tarih **2 Aralık 2026** ve kesin teslim **11 Aralık 2026 Cuma, 23:59** esas alınarak 10 günlük çalışma oturumlarına bölünmüştür. İsteğe bağlı olarak erken başlayan gruplar her 1 günü 1 haftaya yayabilir.)*

| Tarih / Oturum | Aşama | Paralel / Ortak İşler | Çıktı / Kilometre Taşı |
| :--- | :--- | :--- | :--- |
| **2 Ara (Gün 1)** | Aşama 1 | **Ortak:** Grup kodu, GitHub repo, kit klonlama, `./dogrula.sh --tam`, `senaryo.txt`, 4 soru & 4 kusur. | `ortam.png`, `senaryo.txt` |
| **3 Ara (Gün 2)** | Aşama 2 | **Kişi 3:** Z1 ölçek hesabı + `kvkk_ve_kalite.py` · **Ortak:** Z0 taslak şeması & veri sözleşmesi. | Z0 taslak, Z1 taslak, KVKK kuralı |
| **4–5 Ara (Gün 3–4)** | Aşama 3 *(Paralel)* | **Kişi 1:** S3 14 günlük veri + Z2/Z4 Parquet & kodek ölçümleri · **Kişi 2:** Z3 sıcak nokta + Z8 Kafka topic · **Kişi 3:** ES/Kibana/MongoDB kurulum + mapping + şema. | Parquet & kodek sayıları, sıcak nokta ölçümü, ES/Mongo hazır |
| **6–7 Ara (Gün 5–6)** | Aşama 4 *(Paralel)* | **Kişi 1:** Z5 `toplu_is.py` + `explain` + Spark UI + Z7 Delta deneyleri · **Kişi 2:** Z8 `akis_iskelet.py` + 2 geç-veri + restart deneyi · **Kişi 3:** Z6 p99 testi + Z9 Kibana panosu. | Çalışan toplu & akış hatları, Delta, ES/Kibana, MongoDB |
| **8 Ara (Gün 7)** | Aşama 5 | **Kişi 3:** Z10 bulgu grafikleri & kirli veri tablosu · **Ortak:** Tüm profiller açık uçtan uca entegrasyon duman testi. | `grafik-1/2.png`, tam entegre sistem |
| **9 Ara (Gün 8)** | Aşama 6 | **Ortak (Paralel Deneyler):** Z11 kırılma deneyleri (Kafka/hız, S3/küçük dosya, ES/geç veri) + Z11 tablo derlemesi. | `kirilma-deneyi-*.*`, tam `olcumler.csv` |
| **10 Ara (Gün 9)** | Aşama 7a | **Ortak:** Z0 finalizasyonu + Rapor bölümlerinin birleştirilmesi + Sayısal tutarlılık denetimi + Sunum slayt taslağı. | Taslak tam rapor + sunum PDF |
| **11 Ara (Gün 10, ≤23:59)** | Aşama 7b | **Çapraz Üye:** Boş klasörde `README` sıfırdan test · **Ortak:** Z12 & Katkı beyanı, `git tag teslim`, SABIS yüklemesi (**≤23:59**). | **TESLİM TAMAMLANDI** |
| **12–18 Ara (13.–14. Hf)** | Aşama 8 | **Ortak:** Ekran kaydı yedeği + 2 kez 12 dk zamanlı sunum ve çapraz soru provası. | Sunum günü |

---

## 12. İş Yükü Dengesi Analizi

| Kişi | Birincil Z Bileşenleri | Teknik Kodlama & Deney | Ortak / Rapor / Sunum | Tahmini Süre | Bağımlılık Riski |
| :--- | :--- | :--- | :--- | :---: | :--- |
| **Kişi 1** | Z2, Z4, Z5, Z7 (+ Z11 S3/Toplu) | S3 veri üretimi, Parquet/kodek benchmark, `toplu_is.py`, Spark UI/`explain()`, Delta zaman yolculuğu & `Ctrl+C` deneyi | Z0, Z11, Rapor Bölüm 5 & 7, Sunum 2 dk + soru | **~30 saat** | Düşük (sadece Gün 2'deki KVKK kuralını bekler) |
| **Kişi 2** | Z3, Z8 (+ Z11 Kafka/Geç veri) | Bölümleme/sıcak nokta/tuzlama deneyi, Kafka topic & `acks`, `akis_iskelet.py`, 2 geç-veri + restart deneyi | Z0, Z11, Rapor Bölüm 6 & 8, Sunum 3 dk + soru | **~30 saat** | Düşük (Gün 2 şemasından sonra bağımsız ilerler) |
| **Kişi 3** | Z1, Z6, Z9, Z10 (+ Z11 ES/Derleme) | Z1 ölçek & `kvkk_ve_kalite.py`, MongoDB modeli & `p99` testi, ES mapping/analizör/sorgular, Kibana panosu, Python/R grafikler | Z0, Z11 derleme, Rapor Bölüm 1,4,9,10, Sunum 3–4 dk + soru | **~30 saat** | Düşük (örnek veriyle ES/MongoDB kurar, final çıktıları entegre eder) |

**Denge Değerlendirmesi:**
* Üç üyenin de tahmini iş yükü **~30 saat** civarındadır ve herkes gerçek kod yazma, ölçüm alma ve sistem kırma sorumluluğu taşır.
* Kritik tek darboğaz **Aşama 2 (Gün 2)** içindeki ortak veri şeması ve KVKK maskeleme sözleşmesidir; bu 1 günlük kapı geçildikten sonra Aşama 3 ve Aşama 4 boyunca 3 üye birbirini beklemeden paralel çalışabilir.
* Entegrasyon (Gün 7), kırılma deneyleri (Gün 8) ve sıfırdan test + rapor (Gün 9–10) için son 4 gün toplu biçimde ayrılmıştır.

---

## 13. Bütün Proje İçin Kapsamlı Kontrol Listesi

### A. Kurulum, Z0 ve Z1
- [ ] **Yapılacak iş:** Grup kodu belirlendi, public GitHub deposu (`BSM461_Proje_<şube>_<grupkodu>`) açıldı, `./dogrula.sh --tam` hatasız çalıştı, `senaryo.txt` alındı. | **Sorumlu:** Ortak | **Kanıt:** `kanit/ortam.png`, `kanit/senaryo.txt` | **Kontrol:** Çıktıda `❌` yok, 3 üye commit atabiliyor.
- [ ] **Yapılacak iş:** Z0 doldurulmuş omurga şeması (ürün+sürüm), 6 oklu garanti tablosu ve kit sadeleştirmeleri/üretim karşılıkları tamamlandı. | **Sorumlu:** Ortak | **Kanıt:** Rapor Bölüm 3, Sunum Slayt 1 | **Kontrol:** Şemada `?` kalmadı, her okta 3 soru yanıtlandı.
- [ ] **Yapılacak iş:** Z1 ölçek hesabı (bayt, ortalama/tepe hız, saklama günü, Parquet tahmini, tek makine vs dağıtık kararı, 10× ve 100× analizi) yapıldı. | **Sorumlu:** Kişi 3 | **Kanıt:** Rapor Bölüm 4, `olcumler.csv` | **Kontrol:** Tüm sayılar birimli ve kaynaklı.

### B. Depolama, Biçim, Bölümleme ve Tablo (Z2, Z3, Z4, Z7)
- [ ] **Yapılacak iş:** Z2 JSON → Parquet dönüşümü; `snappy`, `zstd`, `gzip` boyut/süre ölçümü (3'er tekrar); `PushedFilters` ve `ReadSchema` doğrulaması. | **Sorumlu:** Kişi 1 | **Kanıt:** `kanit/olcumler.csv`, `kanit/explain-1.txt` | **Kontrol:** `SELECT *` kullanılmadığı ve pushdown satırlarının dolu olduğu doğrulandı.
- [ ] **Yapılacak iş:** Z3 aday bölüm anahtarları kıyaslandı, `ip` sıcak noktası (`en dolu ÷ ort.`) ve çözüm sonrası değer ölçüldü; çoğaltma, CAP/PACELC ve idempotentlik açıklandı. | **Sorumlu:** Kişi 2 | **Kanıt:** `kanit/olcumler.csv`, Rapor Bölüm 6 | **Kontrol:** Tekrarlı olay gönderiminde sonucun bozulmadığı test edildi.
- [ ] **Yapılacak iş:** Z4 S3 `tarih=` dizin düzeni, dosya sayısı ve ortalama boyutu ölçüldü; küçük dosya varsa birleştirildi; `LIST` ve atomik rename riski açıklandı. | **Sorumlu:** Kişi 1 | **Kanıt:** S3 dosya sayısı/boyut satırı (`olcumler.csv`), Rapor Bölüm 5 | **Kontrol:** SeaweedFS kovalarında (`ham`, `islenmis`, `tablolar`) nesneler doğrulandı.
- [ ] **Yapılacak iş:** Z7 Delta Lake tablosuna 2 sürüm yazıldı; `DESCRIBE HISTORY`, `versionAsOf` ve milyonlarca satırda `Ctrl+C` yarıda kesme atomik yazma deneyi yapıldı. | **Sorumlu:** Kişi 1 | **Kanıt:** `kanit/delta-history.txt`, Rapor Bölüm 5 | **Kontrol:** Kesilen yazma sonrası `spark.read.format("delta")` hatasız okundu.

### C. Toplu İşleme, Akış, Servis ve Arama/Pano (Z5, Z6, Z8, Z9)
- [ ] **Yapılacak iş:** Z5 `toplu_is.py` 2 toplu soruyu (`ip_bilgisi.csv` join dahil) çözüyor; `explain-1.txt` her `Exchange` yorumlandı; Spark UI görüntüsü ve 1 ölçülü performans kararı (önce/sonra) alındı. | **Sorumlu:** Kişi 1 | **Kanıt:** `is/toplu_is.py`, `kanit/explain-1.txt`, `kanit/spark-ui-*.png`, `olcumler.csv` | **Kontrol:** 3 tekrarlı süre ortalaması `olcumler.csv`'de mevcut.
- [ ] **Yapılacak iş:** Z6 erişim deseni tablosu (`p99` hedefli) hazırlandı; MongoDB modeli, shard anahtarı tartışması ve `p99` sorgu süresi ölçüldü. | **Sorumlu:** Kişi 3 | **Kanıt:** `analiz/servis_p99_test.py`, `olcumler.csv`, Rapor Bölüm 9 | **Kontrol:** 1.000 sorguda ölçülen p99 değeri senaryo kartıyla karşılaştırıldı.
- [ ] **Yapılacak iş:** Z8 Kafka konu bölümü/anahtar tasarımı; `acks=all`/idempotent analizi; 2 akış sorusu + watermark gerekçesi; 2 farklı `--gec-orani` kaçan olay ölçümü; restart (checkpoint) testi. | **Sorumlu:** Kişi 2 | **Kanıt:** `is/akis_iskelet.py`, `kanit/kafka-topic.txt`, `kanit/watermark-deneyi.csv`, `olcumler.csv` | **Kontrol:** Restart sonrası offset devamlılığı logdan doğrulandı.
- [ ] **Yapılacak iş:** Z9 (Şablon 1 zorunlu) Elasticsearch özel mapping & analizör kuruldu (analizör kıyaslamalı), 1 arama + 1 aggregation sorgusu ve Kibana panosu oluşturuldu. | **Sorumlu:** Kişi 3 | **Kanıt:** `arama_pano/es_mapping.json`, `kibana_dashboard.ndjson`, `kanit/kibana-pano.png` | **Kontrol:** Kibana panosu akış verisiyle canlı güncelleniyor.

### D. Veri Kalitesi, Kırılma, Rapor ve Teslim (Z10, Z11, Z12, Sunum)
- [ ] **Yapılacak iş:** Z10 KVKK notu ve kodu, kirli veri tablosu ve Python/R ile 2+ grafik + altlarında bulgu cümlesi hazırlandı. | **Sorumlu:** Kişi 3 | **Kanıt:** `analiz/toplu_grafikler.py`, `kanit/grafik-1/2.png`, Rapor Bölüm 10 | **Kontrol:** KVKK maskeleme hem akışta hem toplu çıktıda doğrulandı.
- [ ] **Yapılacak iş:** Z11 en az 3 kırılma noktası tablosu ve en az 1 (planlanan 3) gerçek kırılma deneyi belirti/tetikleyici/çözüm ile belgelendi. | **Sorumlu:** Ortak (Derleme: Kişi 3) | **Kanıt:** `kanit/kirilma-deneyi-*.*`, Rapor Bölüm 11 (≥2 sayfa) | **Kontrol:** Deney sonrası log/ekran görüntüleri `kanit/` altında duruyor.
- [ ] **Yapılacak iş:** Z12 Yapay zekâ beyanı ve 3 üyeli Katkı beyanı yazıldı; rapordaki tüm sayılar `olcumler.csv` ile doğrulandı; rapor ≤25 sayfa. | **Sorumlu:** Ortak | **Kanıt:** Rapor Bölüm 12 & 13 | **Kontrol:** `olcumler.csv` ile birebir sayı denetimi yapıldı.
- [ ] **Yapılacak iş:** Boş klasörde `README.md` adımlarıyla sıfırdan çalıştırma denemesi yapıldı; ham veriler depodan hariç tutuldu (`git tag teslim` atıldı). | **Sorumlu:** Çapraz Üye | **Kanıt:** GitHub `teslim` etiketi + kapaktaki `git rev-parse teslim` hash | **Kontrol:** Sıfırdan `up` + `toplu_is` + `akis` hatasız çalıştı.
- [ ] **Yapılacak iş:** **11 Aralık 2026 Cuma, 23:59** öncesi `BSM461_Proje_<şube>_<grupkodu>.pdf` ve `_sunum.pdf` SABIS'e yüklendi; 12 dk sunum provası ve yedek kayıt hazırlandı. | **Sorumlu:** 1 Yükleyici Üye / Ortak | **Kanıt:** SABIS teslim ekranı, yedek video | **Kontrol:** 10 dk sunum zaman tutularak prova edildi.

---

## 14. Projenin Başlaması İçin İlk Gün Yapılacak İşler (2 Aralık 2026)

1. **Saat 1 (Ortak):** 3 kişinin öğrenci numaralarından en küçüğünü **grup kodu** seçin, aynı şubede olduğunuzu kesinleştirin ve `BSM461_Proje_<şube>_<grupkodu>` adında **public** GitHub reposu açıp Kişi 1–2–3 rollerini (Bölüm 4) paylaşın.
2. **Saat 2 (Herkes Kendi Makinesinde):** Docker Desktop'ta bellek sınırını **≥ 7 GB** yapın, `https://github.com/sumeyyekaynak/bsm461-proje-kit.git` içeriğini klonlayıp kendi reponuza yükleyin; kitteki gerçek dosya adlarını, `uretici.py` bayraklarını, `ip_bilgisi.csv` sütunlarını ve `docker-compose.yml` servis/port/profil adlarını kontrol edip bu plandaki `[Varsayım]` noktalarını güncelleyin.
3. **Saat 3 (Herkes):** `docker compose up -d` ve `./dogrula.sh --tam` çalıştırıp ekran görüntüsünü `kanit/ortam.png` olarak kaydedin (en az bir güçlü makinede ES/Kibana/MongoDB profillerini de şimdi test edin!).
4. **Saat 4 (Kişi 3 liderliğinde Ortak):** `senaryo.py --grup <KOD> --sablon log > kanit/senaryo.txt` çalıştırın, 10–20 örnek log çekin ve **2 akış + 2 toplu soruyu**, **veri sözlüğünü** ve **KVKK IP maskeleme kuralını** netleştirip ilk commit'i atın.
