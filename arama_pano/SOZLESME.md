# ES İndeks ve MongoDB Şema Sözleşmesi (Kişi 3 → Kişi 2)

Akış (`is/akis_iskelet.py`) ve toplu işlerin Elasticsearch ile MongoDB'ye yazarken kullanacağı adlar,
alanlar ve kimlik (`_id`) kuralları. **Tek kaynak:** `arama_pano/sozlesme.py`. Adları elle yazmayın,
oradan içe aktarın (`import sozlesme as S`).

| Dosya | İçerik |
|---|---|
| `arama_pano/sozlesme.py` | Ad sabitleri, `_id` kuralları, belge üreticiler, Spark `olay_id` sütunu |
| `arama_pano/es_mapping.json` | ES ILM politikaları, ingest pipeline, 3 indeks şablonu |
| `arama_pano/mongo_sema.json` | 4 koleksiyon: `$jsonSchema` doğrulayıcı, indeksler, erişim desenleri |
| `arama_pano/kur_es_mongo.py` | Yukarıdakileri ES/MongoDB'ye kurar (tekrar çalıştırılabilir) |
| `testler/test_sozlesme.py` | Sözleşme testleri (birim + canlı ES/Mongo) |
| `arama_pano/CALISTIRMA.md` | Kişi 3'ün bütün adımlarının (Z1, Z6, Z9, Z10) çalıştırma sırası |

## 0. Kurulum

```bash
docker compose --profile arama --profile pano --profile servis up -d
docker compose exec araclar python arama_pano/kur_es_mongo.py              # şablon + koleksiyonlar
docker compose exec araclar python arama_pano/kur_es_mongo.py --ornek 1000 # + 1.000 örnek maskeli log
docker compose exec araclar python -m unittest testler/test_sozlesme.py -v
```

İndeksleri önceden açmak gerekmez. `web-loglari-2026.12.05` gibi bir ada ilk yazımda ES, şablondan
mapping'i ve analizörleri kendisi uygular.

## 1. Elasticsearch

| Ne | İndeks adı (desen) | Kim yazar | Zaman alanı (Kibana) | `_id` |
|---|---|---|---|---|
| Maskeli web logları | `web-loglari-YYYY.MM.DD` (günlük, `olay_zamani` UTC) | Kişi 2 (akış), Kişi 3 (örnek) | `olay_zamani` | `olay_id` |
| Akış Sorusu 1: 5xx alarmları | `log-alarmlar-YYYY.MM` (aylık) | Kişi 2 | `pencere_baslangic` | `<yol>\|<pencere_baslangic ISO>` |
| Akış Sorusu 2: en yavaş 10 yol | `log-yavas-yollar-YYYY.MM` (aylık) | Kişi 2 | `pencere_baslangic` | `<pencere_baslangic ISO>\|<sıra 2 hane>` |

İndeks adını `S.es_indeks_adi(S.ES_LOG_ONEK, olay_zamani)` üretir.

### 1.1 `web-loglari-*` alanları

Yazarın gönderdiği alanlar (`dynamic: strict`: listede olmayan alan gelirse belge **reddedilir**):

| Alan | ES tipi | Zorunlu | Not |
|---|---|---|---|
| `olay_id` | keyword | ✔ | `S.spark_olay_id_sutunu()` / `S.olay_id_hesapla()`; `_id` ile aynı değer |
| `olay_zamani` | date | ✔ | ISO-8601 UTC ya da epoch ms |
| `ip_maskeli` | keyword | ✔ | **KVKK:** `a.b.c.0/24` (`kvkk_ve_kalite.spark_kvkk_maskele`) |
| `yontem` | keyword (küçük harfe normalize) | ✔ | |
| `yol` | keyword + `yol.hiyerarsi` / `yol.parca` / `yol.std` (text) | ✔ | Ham yol, ör. `/urun/123` |
| `durum` | short | ✔ | |
| `bayt` | long | ✔ | |
| `sure_ms` | float | ✔ | |
| `ajan` | text (`ajan_analiz`) + `ajan.keyword` + `ajan.std` | ✔ | |
| `kaynak` | keyword | ✔ | `"akis"` · `"toplu"` · `"ornek"` |
| `islem_zamani` | date | — | Kafka `timestamp` (geç veri / gecikme analizi için) |
| `ulke`, `kurum_turu` | keyword | — | `ip_bilgisi.csv` ile stream-static join yapılırsa |

Ingest pipeline'ın (`web-loglari-hazirla`) kendisi eklediği alanlar. Bunları **göndermeyin**:

| Alan | Nasıl | Ne için |
|---|---|---|
| `yol_sablon` | `/urun/123` → `/urun/{id}` | "En yavaş ilk 10 yol" panelinde 500 farklı ürün yolu tek satırda toplanır |
| `durum_sinifi` | `503` → `"5xx"` | 2xx/3xx/4xx/5xx dağılım paneli |
| `ip_ag` (ip tipi) | `10.42.19.0/24` → `10.42.19.0` | CIDR sorgusu: `{"term": {"ip_ag": "10.42.0.0/16"}}` |
| `bot_mu` | `ajan` içinde bot/curl/spider/crawl | Arama Senaryosu 2 (bot/şüpheli istemci) |
| `es_alinma_zamani` | ES'e ulaştığı an | uçtan uca gecikme ölçümü |

**KVKK emniyet kemeri:** belgeye yanlışlıkla `ip` alanı konsa bile pipeline onu siler, ham IP indekse
girmez (test: `test_pipeline_turetilmis_alanlar_ve_kvkk`). Pipeline hata verirse belge kaybolmaz,
`hatali-web-loglari` indeksine gider.

**Analizörler (Z9 karşılaştırması için):**

| Analizör | `/api/stok/42` girdisinin belirteçleri | Kullanım |
|---|---|---|
| `yol_hiyerarsi` (sorguda `yol_arama`) | `/api`, `/api/stok`, `/api/stok/42` | `match yol.hiyerarsi "/api"` → `/api` altındaki her şey |
| `yol_parca` | `api`, `stok`, `42` | "odeme" kelimesi geçen yollar |
| `standard` (`yol.std`) | `api`, `stok`, `42` | karşılaştırma tabanı |
| `ajan_analiz` | `Googlebot/2.1` → `googlebot`, `2.1` | bot arama |

### 1.2 `log-alarmlar-*` alanları
`alarm_id, pencere_baslangic, pencere_bitis, yol, toplam_istek, hata_5xx_sayisi, hata_orani (0–1),
esik (0–1), alarm_durumu ("ALARM"|"NORMAL"), parti_id, yazilma_zamani`

### 1.3 `log-yavas-yollar-*` alanları
`kayit_id, pencere_baslangic, pencere_bitis, sira (1–10), yol, istek_sayisi, ort_sure_ms,
p95_sure_ms, toplam_bayt, ort_bayt, parti_id, yazilma_zamani` (her pencere için en fazla 10 belge)

### 1.4 Ayarlar ve gerekçeler
- **1 birincil shard, 0 replika:** kit tek düğümlü. Üretimde replika ≥ 1 olur (Z0 garanti tablosu).
- **Günlük indeks + ILM:** loglar ES'te 30 gün tutulur, özetler 90 gün. Silme işi indeksi düşürmekle
  yapılır (`delete_by_query` gerekmez). Ham veri 365 gün S3'tedir (senaryo kartı).
- **`refresh_interval: 5s`:** kartta uyarı süresi 120 sn. 5 sn tazelik yeter ve yazma yükünü azaltır.

## 2. MongoDB (veritabanı `bsm461`)

| Koleksiyon | Kaynak | Kim yazar | `_id` | Model |
|---|---|---|---|---|
| `canli_alarmlar` | Akış Sorusu 1 | Kişi 2 | `<yol>\|<pencere_baslangic ISO>` | (yol, pencere) başına 1 belge |
| `yavas_yollar` | Akış Sorusu 2 | Kişi 2 | `<pencere_baslangic ISO>` | pencere başına 1 belge, `yollar[]` **gömülü** (≤10) |
| `saatlik_analiz` | Toplu Soru 1 (`s3a://tablolar/log_ozet_saatlik`) | Kişi 3 yükler | `<tr_saat 2 hane>\|<kurum_turu>` | satır başına 1 belge |
| `yol_saglik_ozeti` | Toplu Soru 2 (`s3a://tablolar/log_ozet_hata_yol`) | Kişi 3 yükler | `<yol>\|<yontem>\|<ulke>\|<kurum_turu>` | satır başına 1 belge |

Alan listeleri, tipleri ve erişim desenleri (sorgu, sıklık, kullandığı indeks) `mongo_sema.json`
içindedir. Önemli kurallar:

- **Zaman alanları BSON `Date` olmalı** (Python `datetime`). ISO metin gönderirseniz doğrulayıcı
  yazımı reddeder (`validationAction: error`). `S.alarm_belgesi()` bu dönüşümü kendisi yapar.
- **Yazım her zaman `replace_one(filtre, belge, upsert=True)`** ile yapılır, `insert_one` kullanılmaz.
  Spark checkpoint'ten yeniden başlayıp aynı micro-batch'i ikinci kez işlerse aynı `_id`'nin üzerine
  yazılır, kopya belge oluşmaz (at-least-once teslim + idempotent sink = etkin exactly-once).
- **TTL:** `canli_alarmlar` (`pencere_bitis`) ve `yavas_yollar` (`yazilma_zamani`) 7 gün sonra
  otomatik silinir (sıcak servis deposu).
- **Shard anahtarı notu (Z6 raporu):** tek başına `pencere_baslangic` monoton artar. Bu anahtarla
  bütün yeni yazımlar aynı (son) chunk'a düşer ve sıcak nokta oluşur. Bölmek gerekirse
  `canli_alarmlar` için `{yol: "hashed"}` ya da `{yol: 1, pencere_baslangic: 1}` kullanılır.

## 3. Kişi 2 için `foreachBatch` örneği

```python
import sys; sys.path.insert(0, "/kit/arama_pano"); sys.path.insert(0, "/kit/araclar")
import sozlesme as S
from kvkk_ve_kalite import spark_kvkk_maskele, spark_temiz_kosul
from elasticsearch import Elasticsearch, helpers   # Spark kapsayıcısında: pip install elasticsearch==8.15.1 pymongo==4.10.1
from pymongo import MongoClient, ReplaceOne

ES = "http://elasticsearch:9200"; MONGO = "mongodb://mongo:27017"
ESIK = 0.05   # senaryo kartına göre Kişi 3 ile kesinleştirilecek

# (a) Ham logları ES'e yaz: maskele → olay_id → yalnızca sözleşmedeki alanlar
loglar = (olaylar.filter(spark_temiz_kosul())
          .transform(lambda d: spark_kvkk_maskele(d, "ip"))
          .withColumn("olay_id", S.spark_olay_id_sutunu())
          .withColumn("kaynak", F.lit("akis")))

def es_log_yaz(df, parti_id):
    es = Elasticsearch(ES)
    eylemler = (S.es_log_belgesi(r.asDict(), kaynak="akis") for r in df.toLocalIterator())
    helpers.bulk(es, eylemler, chunk_size=2000)

# (b) Akış Sorusu 1 → Mongo canli_alarmlar + ES log-alarmlar
def alarm_yaz(df, parti_id):
    satirlar = [dict(r.asDict(), pencere_baslangic=r.window.start, pencere_bitis=r.window.end)
                for r in df.collect()]                       # pencere×yol: küçük
    mongo_ops, es_ops = [], []
    for s in satirlar:
        filtre, belge, es_e = S.alarm_belgesi(s, ESIK, parti_id)
        mongo_ops.append(ReplaceOne(filtre, belge, upsert=True)); es_ops.append(es_e)
    if mongo_ops:
        MongoClient(MONGO)[S.MONGO_DB][S.MONGO_CANLI_ALARMLAR].bulk_write(mongo_ops, ordered=False)
        helpers.bulk(Elasticsearch(ES), es_ops)
```

> ⚠️ `collect()` / `toLocalIterator()` zaman damgalarını saat dilimi bilgisi **olmayan** `datetime`
> olarak döndürür. `sozlesme.py` bunları UTC kabul eder. Spark kapsayıcısı UTC'de çalıştığı için kitte
> sorun çıkmaz. Kapsayıcı dışında çalıştırırsanız `spark.sql.session.timeZone=UTC` ve `TZ=UTC` verin.

`es_log_belgesi()` ham `ip` gelirse de maskeler ve `olay_id`'yi Python'da hesaplar. Spark tarafındaki
`spark_olay_id_sutunu()` ile **birebir aynı** değeri verdiği Spark 3.5.3 kapsayıcısında doğrulandı.
Yani kimliği Spark'ta da Python'da da hesaplasanız aynı belgeye yazarsınız.

## 4. Değişiklik kuralı

Yeni alan ya da ad değişikliği gerekirse önce `sozlesme.py` + ilgili JSON güncellenir,
`kur_es_mongo.py` yeniden çalıştırılır, `testler/test_sozlesme.py` geçmelidir. Strict mapping
yüzünden, şablonda olmayan alanı ES'e göndermek belgeyi reddettirir.

## 5. Ek (Kişi 2): ön / kesin alarm alanları

Akış işi (`is/akis_iskelet.py`) update modunda çalıştığı için bir (yol, pencere) önce geçici ("ön"),
pencere kesinleşince "kesin" sonuç verir. Bunu göstermek için `log-alarmlar-*` ve `canli_alarmlar`
belgelerine **isteğe bağlı** iki alan eklendi (mevcut belgeler ve `S.alarm_belgesi()` değişmez):

| Alan | Tip | Anlamı |
|---|---|---|
| `alarm_asamasi` | keyword · Mongo enum `on`, `kesin`, `geri_cekildi`, `null` | `on`: pencere henüz kesinleşmedi · `kesin`: kesinleşti, koşul sürüyor · `geri_cekildi`: kesinleşti, ön alarm vardı, koşul artık yok |
| `kesinlesme_zamani` | date · Mongo `date` ya da `null` | Pencerenin kesinleştiği an; `on` iken yok |

`alarm_durumu` aynen kalır: `"ALARM"` ⇔ aşama `on` ya da `kesin`; diğer her şey `"NORMAL"`.
Sabitler: `S.ES_ALARM_ISTEGE_BAGLI`, `S.ALARM_ASAMALARI`. Şablon güncellemesi **var olan** bir
`log-alarmlar-*` indeksinin mapping'ini değiştirmez; indeks önceden açıldıysa silinmeli ya da
`put_mapping` ile iki alan eklenmelidir.


## 6. Kişi 2 yükleyicisi (akış çıktıları → ES + MongoDB)

```bash
docker compose exec araclar python is/akis_es_mongo_yukleyici.py --aralik-sn 15          # döngü, Ctrl+C
docker compose exec araclar python is/akis_es_mongo_yukleyici.py --tek-sefer             # bir tur
docker compose exec araclar python is/akis_es_mongo_yukleyici.py --say                   # yazmaz; kaynak / ES / Mongo sayımı
```

Kaynaklar: `s3a://tablolar/akis_alarm`, `s3a://tablolar/akis_yavas_yol` (Delta), `s3a://islenmis/akis/log/`
(Parquet, `_spark_metadata`). Her yazım `_id` ile idempotenttir; `--tam` her şeyi yeniden yükler.
