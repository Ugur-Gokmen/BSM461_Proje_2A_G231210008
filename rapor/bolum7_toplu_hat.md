# 7. Toplu Hat: Apache Spark (Z5 — H5, H6, H7)

Bu bölümde soğuk yol üzerindeki **PySpark 3.5.3** toplu işleme hattının (`is/toplu_is.py`) veri kalitesi, KVKK uyumu, iki toplu analiz sorusunun yürütülmesi, fiziksel yürütme planlarının (`explain`) yorumlanması, Spark UI (`localhost:4040`) görev metrikleri ve üç tekrarlı ölçülü join performans kararı (`is/z5_join_olcum.py`) sunulmaktadır.

---

## 7.1. Toplu İşleme Akışı, Veri Kalitesi ve Bellek Ayarı

`is/toplu_is.py` boru hattı `s3a://ham/log/` dizinindeki 14 günlük **3.000.000** ham JSONL kaydını şema çıkarımı (*schema inference*) maliyetine katlanmadan açık `StructType` (`araclar/kvkk_ve_kalite.py::spark_log_semasi`) ile `22,02 s` içinde okur. Ardından Python UDF serileştirme maliyeti doğurmayan yerel Catalyst ifadeleriyle (`spark_temiz_kosul()`) doğrulama ve tekilleştirme (`dropDuplicates`) uygulanır (**Tablo 7.1**).

**Tablo 7.1:** Toplu hat veri kalitesi ve tekilleştirme özeti (`kanit/kirli-veri-ozet.csv`).

| Kategori | Kayıt Sayısı | Oran (%) | Alınan Karar | Hedef Yol / Yöntem |
| :--- | :---: | :---: | :--- | :--- |
| **Toplam Ham Kayıt** | 3.000.000 | 100,00 | Açık şemayla okundu | `s3a://ham/log/` |
| **Kirli / Eksik / Aralık Dışı** | 5.957 | 0,20 | KVKK `/24` maskelenip karantinaya ayrıldı | `s3a://islenmis/log_karantina/` |
| **Tekrar Eden Kayıt** | 5.997 | 0,20 | Tam satır anahtarıyla elendi | `dropDuplicates(...)` |
| **Net Temiz Tekil Kayıt** | **2.988.046** | **99,60** | Parquet (`zstd`) ve Delta Lake'e yazıldı | `s3a://tablolar/log` |

* **Bellek Ayarı Bulgusu:** `spark-defaults.conf` içindeki varsayılan `spark.driver.memory=1g` ayarıyla 3 milyon satır üzerinde `.cache()` ve 8 paralel yazıcı çalıştırıldığında `WARN MemoryManager: Total allocation exceeds 95.00% (1,020,054,720 bytes) of heap memory` uyarısı alınmıştır. Resmi ölçümlerde `--driver-memory 2g` geçilerek bellek baskısı ve gereksiz döküm (*spill*) tamamen ortadan kaldırılmıştır.

---

## 7.2. İki Toplu Analiz Sorusu ve Bulguları

Temizlenen veri (`s3a://islenmis/log_parquet/`) ile `s3a://ham/boyut/log/ip_bilgisi.csv` (**2.000 satır**) boyut tablosu birleştirilmiştir. Üreticideki rastgele IP üretimi `G231210008` tohumunda `10.110.164.66` (`TR, ev`) adresini iki kez ürettiği için (**1.999 tekil IP**), join sırasında olay sayısının şişmesini önlemek adına boyut tablosuna `dropDuplicates(["ip"])` uygulanmıştır. Hemen ardından KVKK uyumu için ham `ip` sütunu düşürülüp yalnızca `/24` maskeli `ip_maskeli` (`a.b.c.0/24`) sütunu Delta Lake tablolarına yazılmıştır (`61,69 s`).

### 7.2.1. Toplu Soru 1 — Saatlik Trafik, Hata Oranı ve Kurum Türü Kırılımı (`s3a://tablolar/log_ozet_saatlik`)

14 günlük geçmiş veride günün saatine (`tr_saat`, UTC+3) ve `kurum_turu` boyutuna göre toplam istek sayısı, `4xx/5xx` hata oranı ve ortalama gecikme hesaplanmıştır. İlk saat dilimlerinin çıktısı **Tablo 7.2**'de verilmiştir.

**Tablo 7.2:** Toplu Soru 1 örnek çıktısı (`tr_saat` 00–01 UTC+3, `2.988.046` temiz olay).

| `tr_saat` (UTC+3) | `kurum_turu` | İstek Sayısı | `4xx/5xx` Hata | `5xx` Hata | Ort. Süre (ms) | Hata Oranı (%) |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: |
| **0** | `veri-merkezi` | 37.638 | 4.396 | 2.202 | 67,68 | 11,68 |
| **0** | `ev` | 10.623 | 1.197 | 587 | 65,96 | 11,27 |
| **0** | `mobil` | 4.633 | 527 | 266 | 66,31 | 11,37 |
| **0** | `kurumsal` | 2.111 | 239 | 118 | 66,25 | 11,32 |
| **1** | `veri-merkezi` | 25.156 | 3.256 | 1.868 | 70,73 | 12,94 |
| **1** | `ev` | 7.061 | 930 | 517 | 68,31 | 13,17 |
| **1** | `mobil` | 3.022 | 442 | 245 | 69,84 | 14,63 |
| **1** | `kurumsal` | 1.383 | 184 | 100 | 73,11 | 13,30 |

* **Bulgu:** Trafiğin çok büyük bölümü `veri-merkezi` kaynaklıdır; maskelenmiş alt ağ dağılımı kontrol edildiğinde tek başına **`10.5.250.0/24`** alt ağının **831.833 olay (%27,84)** ürettiği saptanmıştır. Bu bulgu Z3'te saf `ip` bölümlemesinin neden şiddetli sıcak nokta (*skew*) yaratacağını toplu katmanda da doğrulamaktadır.

### 7.2.2. Toplu Soru 2 — Hata Yükü ve Yanıt Süresi Maliyeti Pareto Analizi (`s3a://tablolar/log_ozet_hata_yol`)

`durum >= 400` hatalarının `(yol, yontem, ulke, kurum_turu)` bazında toplam hata adedi ve harcadığı toplam/ortalama yanıt süresi (`sure_ms`) hesaplanmış; toplam **13.666** grup elde edilmiştir (**Tablo 7.3**).

**Tablo 7.3:** Toplu Soru 2 en çok hata üreten ilk 10 grup (`kanit` 3M `toplu_is.py` çıktısı).

| `yol` | `yontem` | `ulke` | `kurum_turu` | Hata Sayısı | Toplam Süre (ms) | Ort. Süre (ms) |
| :--- | :---: | :---: | :--- | :---: | :---: | :---: |
| `/odeme` | `GET` | `NL` | `veri-merkezi` | 5.493 | 371.773,4 | 67,68 |
| `/api/arama` | `GET` | `NL` | `veri-merkezi` | 5.464 | **1.762.720,5** | **322,61** |
| `/urunler` | `GET` | `NL` | `veri-merkezi` | 5.461 | 358.622,8 | 65,67 |
| `/` | `GET` | `NL` | `veri-merkezi` | 5.427 | 353.696,0 | 65,17 |
| `/kampanya` | `GET` | `NL` | `veri-merkezi` | 5.422 | 358.024,6 | 66,03 |
| `/static/logo.png` | `GET` | `NL` | `veri-merkezi` | 5.403 | 366.330,4 | 67,80 |
| `/sepet` | `GET` | `NL` | `veri-merkezi` | 5.372 | **929.698,5** | **173,06** |
| `/hesabim` | `GET` | `NL` | `veri-merkezi` | 5.326 | 355.005,7 | 66,66 |
| `/giris` | `GET` | `NL` | `veri-merkezi` | 5.308 | 353.739,3 | 66,64 |
| `/yardim` | `GET` | `NL` | `veri-merkezi` | 5.281 | 353.932,7 | 67,02 |

* **Bulgu:** Tüm yollarda hata sayıları yakın görünse de harcanan toplam yanıt süresi açısından **`/api/arama`** (`322,61 ms`, toplam `1,76 milyon ms` — diğer uç noktaların **~4,9×** katı) ve **`/sepet`** (`173,06 ms`, toplam `929,7 bin ms` — **~2,6×** katı) kritik gecikme darboğazlarıdır ve senaryo kartındaki `p99 <= 200 ms` servis hedefini doğrudan tehdit etmektedir.

---

## 7.3. Fiziksel Yürütme Planı (`explain`) ve Spark UI Analizi

### 7.3.1. Map / Shuffle / Reduce Akışı ve `Exchange` Düğümleri (`kanit/explain-1.txt` vs `explain-2-sortmerge.txt`)

Toplu Soru 2'nin `BroadcastHashJoin` (`kanit/explain-1.txt`) ve zorlanmış `SortMergeJoin` (`kanit/explain-2-sortmerge.txt`) fiziksel planları karşılaştırıldığında **4 kritik fark** gözlenmektedir:

1. **İtilen Filtre ve Sütun Budama (Aşama 1–5):** Büyük Parquet tablosunda `PushedFilters: [IsNotNull(durum), GreaterThanOrEqual(durum,400)]` ile hata dışı satırlar erken elenir, `ReadSchema` ile yalnızca 5 sütun okunur. CSV boyut tablosunda ise `IsNotNull(ip)` filtresi ve `dropDuplicates(["ip"])` (`SortAggregate` + küçük boyut `Exchange`) uygulanır.
2. **Join Katmanı (`BroadcastExchange` vs. 3M-Satır `Exchange + Sort`):**
   - `BroadcastHashJoin` planında (`explain-1.txt`), yalnızca 2.000 satırlık tekilleştirilmiş `ip_bilgisi.csv` `(11) BroadcastExchange` ile sürücüden tüm görevlere yayınlanır (`HashedRelationBroadcastMode`) ve `(12) BroadcastHashJoin LeftOuter BuildRight` sayesinde **3 milyonluk Parquet olay tarafı hiç shuffle yapmadan harita (map) tarafında** birleşir.
   - `SortMergeJoin` planında (`explain-2-sortmerge.txt`) ise büyük Parquet koluna **`(4) Exchange (hashpartitioning(ip, 8))` + `(5) Sort [ip ASC]`** düğümleri eklenmiştir; yani 3 milyonluk veri kümesi yalnızca join için ağ/disk üzerinden karılıp sıralanmak zorunda kalmıştır (`(13) SortMergeJoin`).
3. **İki Aşamalı Toplulaştırma (Map-Side Partial Combine):** Her iki planda da önce görev içinde `(14)/(15) HashAggregate (partial_count, partial_sum, partial_avg)` çalışarak veri küçültülür; ardından `hashpartitioning(yol, yontem, ulke, kurum_turu, 8)` ile **`Exchange`** üzerinden nihai `HashAggregate` aşamasına taşınır.
4. **Sıralama Exchange'i:** Son `orderBy(desc("hata_sayisi"))` için **`Exchange (rangepartitioning(..., 8))`** ve ardından `Sort` çalışır. Özetle `BroadcastHashJoin` büyük olay tarafında sıfır join shuffle'ı üretirken (toplam 3 Exchange: 1 küçük CSV tekilleştirme + 2 agg/sort), `SortMergeJoin` ağır 3M Parquet shuffle'ıyla birlikte **4 `Exchange`** çalıştırır.

### 7.3.2. Spark UI (`localhost:4040`) Aşama ve Görev Metrikleri

`--bekle` bayrağıyla `localhost:4040` üzerinden alınan ekran görüntülerinde (`kanit/spark-ui-stages-1.png`, `spark-ui-stages-2.png`, `spark-ui-tasks-summary.png`, `spark-ui-tasks.png`):
* Tüm boru hattı boyunca **57 tamamlanan** ve önbellek/AQE yeniden kullanımı sayesinde işlenmeden geçilen **44 atlanan (`Skipped`)** aşama oluşmuştur (**Şekil 7.1**).
* Önemli map/shuffle yazma aşamalarından biri olan **Stage 19** (`8/8` tamamlanmış görev, tümü `PROCESS_LOCAL`) incelendiğinde (**Şekil 7.2**):
  * Toplam giriş: **15,0 MiB / 2.988.046 kayıt**; Shuffle yazma: **1927,3 KiB / 54.798 kayıt**.
  * 8 görev arasındaki süre dağılımı **Min: 10 s**, **Medyan: 11 s**, **Max: 12 s**, GC süresi **`0,0 ms`** olarak ölçülmüştür. Görev başına giriş (`370.471–376.467` kayıt) ve shuffle yazma (`6.755–6.910` kayıt) miktarları neredeyse eşit olduğundan, bu aşamada *straggler* (tek görevin takılması) oluşmamıştır.

*(Rapora eklenecek görseller: **Şekil 7.1** — `kanit/spark-ui-stages-1.png` ve `spark-ui-stages-2.png`; **Şekil 7.2** — `kanit/spark-ui-tasks-summary.png` ve `kanit/spark-ui-tasks.png`.)*

---

## 7.4. Ölçülü Performans Kararı: `SortMergeJoin` vs. `BroadcastHashJoin`

`ip_bilgisi.csv` boyut tablosunun yalnızca **2.000 satır** (kilobayt düzeyinde) olmasına karşılık olay tablosunun **2,99 milyon** satır olmasından hareketle, Spark'ın `SortMergeJoin` yerine `BroadcastHashJoin` kullanmasının etkisi `is/z5_join_olcum.py` ile ısınma turunun ardından aynı küme ve veri üzerinde **3 tekrarlı** ölçülmüştür (**Tablo 7.4**).

**Tablo 7.4:** Toplu Soru 2 üzerinde `SortMergeJoin` (Önce) ve `BroadcastHashJoin` (Sonra) 3 tekrarlı performans ölçümü (`kanit/olcumler.csv`).

| Join Stratejisi | Plan `Exchange` Sayısı | Tur 1 (s) | Tur 2 (s) | Tur 3 (s) | Ortalama Süre (s) | Hızlanma | 3 Tur Toplam Shuffle |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **SortMergeJoin** *(Önce — `autoBroadcast=-1`)* | 4 Exchange *(3M Parquet shuffle dâhil)* | 17,5520 | 11,6571 | 6,1077 | 11,7723 | 1,00× | *REST API 3s zaman aşımı nedeniyle okunamadı* |
| **BroadcastHashJoin** *(Sonra — Varsayılan / `F.broadcast`)* | **3 Exchange** *(Parquet shuffle = 0)* + `BroadcastExchange` | 3,9516 | 3,2241 | 2,4665 | **3,2141** | **3,66× (%72,70)** | **7,008 MB** *(tur başına ~2,336 MB)* |

*(Kaynak: `kanit/olcumler.csv`, satır 17–18; `kanit/explain-1.txt` ve `kanit/explain-2-sortmerge.txt`.)*

* **Karar ve Gerekçe:** Küçük boyut tablosunun (`1.999` tekil IP) `BroadcastHashJoin` ile her yürütücüye dağıtılması, büyük olay tablosunu `ip` anahtarına göre yeniden bölen ve sıralayan ağır **`Exchange` + `Sort`** aşamasını ortadan kaldırmıştır. Özellikle ilk çalıştırmada (Tur 1) süre **17,5520 s**'den **3,9516 s**'ye (**4,44×**), üç turun genel ortalamasında ise **11,7723 s**'den **3,2141 s**'ye düşerek **%72,70 hızlanma (`3,66×`)** sağlamıştır. Bu ölçüme dayanarak `is/toplu_is.py` içinde `F.broadcast(boyut_df)` açıkça sabitlenmiştir. Ayrıca özellikle `10.5.250.0/24` gibi çarpık IP yoğunlaşmalarında `SortMergeJoin` tüm aynı `ip` satırlarını tek reduce görevine yığarak *straggler* riskini büyütürken, `BroadcastHashJoin` her bölümde yerel çalıştığı için veri çarpıklığından etkilenmez.
