# Z0 — Mimari şema: Kişi 2 okları için garanti tablosu ve ürün sürümleri

Grup G231210008, Şablon 1. Bu tablo yalnızca akış hattının oklarını kapsar: Üretici → Kafka → Spark akış → Delta/Parquet → yükleyici → ES/Mongo. Garanti sözcükleri **yalnızca sınadığımız arıza türleri** için geçerlidir; sınanmayanlar "ölçülmedi" diye yazıldı. Ölçümler tek makinede, tek broker'la, 200 olay/s ile alındı.

Tablo Z0.1 — Okların garantileri

| ok | kopya sayısı (kit → üretim önerisi) | sıra garantisi | teslim garantisi (ölçülen) | ağ bölünmesi / bağlantı kaybında ne olur |
|---|---|---|---|---|
| **Üretici → Kafka** (`acks=all`, idempotent) | kit: konu kopyası 1; üretim önerisi: 3 + `min.insync.replicas=2` (öneri, ölçülmedi) | yalnızca bölüm içinde; anahtar `ip` olduğundan aynı IP sıralı | en az bir kez: üretici bazı olayları bilerek iki kez gönderir (200 olay/s koşularında 20–21 mesaj fazla); teslim geri çağrısı yok | Kafka 146,1 s erişilemezken üretici yerel kuyruğa yazmayı sürdürdü, kayıp 0 (76.400 olay). Kafka kapalıyken süreç biterse kuyruktaki olaylar **sessizce kaybolur**: 3/3 tekrarda 4.000 olay, çıkış kodu 0 (`kanit/kirilma-deneyi-kafka.log`) |
| **Kafka → Spark akış** (offset checkpoint'te) | kit: 1 (tek broker); üretim önerisi: 3 | bölüm içi sıra; bölümler arası yok; `minPartitions=32` bölüm içi sırayı da böler (sorularımız sıradan bağımsız) | yeniden başlatmada (SIGTERM, `kill -9`) kayıp 0, tekrar 0; boş checkpoint ile en fazla bir kez (29.135 olay kayıp) | Broker erişilemezse Spark 60 s sonra zaman aşımıyla durur ve **kendiliğinden dönmez** (K1); checkpoint'ten elle başlatınca kayıp 0. `failOnDataLoss=true`: offset silinmişse iş sessizce atlamaz, durur |
| **Spark akış → Delta/Parquet** (S3) | kit: S3 deposu tek sunucu, tek kopya; üretim önerisi: çok bölgeli nesne deposu | Delta: anahtar başına tek satır, sıra gerekmez; Parquet: yığın sırası, dosya sink günlüğü | tam bir kez *etkisi*: Delta `MERGE`/`replaceWhere` idempotent, dosya sink'i `_spark_metadata` günlüğüyle (R1, R2, R5: kayıp 0, tekrar 0). Günlük atlanarak okunursa yetim dosyalardan 5.232 fazla satır görünür; idempotent olmayan düz ekleme 5.990 tekrar üretti (R4) | S3 erişilemezken akışın davranışı ölçülmedi (S3 kesintisi Kişi 1'in Z11 deneyidir). Yazma yarıda kalırsa Delta işlemi tamamlanmaz, dosya sink'inde yetim dosya kalır (R5: 7 dosya) |
| **Delta/Parquet → yükleyici → ES / MongoDB** | kit: ES ve Mongo tek düğüm; üretim önerisi: ES 3 düğüm + replica, Mongo 3 düğümlü replica set | belge anahtarı `_id`; sıraya bağlı değil | en az bir kez gönderim + deterministik `_id` = tam bir kez etkisi: `--tam` yükleme iki kez koşuldu, sayılar değişmedi (ES olay 103.511, alarm 23.873; Mongo alarm 23.873) | Durum dosyası yalnızca iki yazım da başarılı olunca ilerler (tasarım); yükleyici ya da ES/Mongo arızasında davranış **ölçülmedi**. Yetim dosyalar (R5) yükleyicide atlanır: klasörde 111, günlükte 104 dosya |

Kaynak: `kanit/kafka-olcum.log`, `kanit/kirilma-deneyi-kafka.log`, `kanit/restart-deneyi.csv`, `kanit/restart-deneyi.log`, `kanit/es-mongo-entegrasyon.log`.

## Akış kutularının ürün ve sürümleri

Sürümler çalışan konteynerlerden komutla okundu (`kanit/akis-urun-surumleri.txt`).

Tablo Z0.2 — Ürünler ve sürümler

| kutu | ürün | sürüm |
|---|---|---|
| Kafka | Apache Kafka (KRaft, tek düğüm) | 4.0.0 |
| Akış işleme | Apache Spark Structured Streaming (Scala 2.12.18, OpenJDK 17.0.12) | 3.5.3 |
| Kafka bağlayıcısı | spark-sql-kafka-0-10_2.12 | 3.5.3 |
| Durum deposu | RocksDB (rocksdbjni) | 8.3.2 |
| Tablo biçimi | Delta Lake (delta-spark_2.12) | 3.2.1 |
| S3 erişimi (Spark) | hadoop-aws | 3.3.4 |
| Nesne deposu | SeaweedFS | 4.48 |
| Arama | Elasticsearch | 8.15.3 |
| Pano | Kibana | 8.15.3 |
| Servis deposu | MongoDB | 7.0.50 |
| Üretici ve yükleyici | Python 3.12.16; confluent-kafka 2.6.1; elasticsearch (Python) 8.15.1; pymongo 4.10.1 | — |
