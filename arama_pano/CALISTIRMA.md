# Kişi 3: Çalıştırma Sırası (Z1, Z6, Z9, Z10)

Bütün komutlar repo kökünden çalıştırılır. Her betik tekrar çalıştırılabilir: aynı veriyi ikinci kez
yazmak kopya oluşturmaz.

## 0. Ön koşul

```bash
docker compose build araclar          # matplotlib eklendi (araclar/Dockerfile), bir kez gerekli
docker compose --profile arama --profile pano --profile servis up -d
```

Docker'a en az 7 GB bellek ayrılmalı. Toplu verinin üretilmiş ve Kişi 1'in toplu işinin çalışmış
olması gerekir (Delta tabloları `s3a://tablolar/log*`):

```bash
docker compose exec araclar python araclar/uretici.py --grup G231210008 --sablon log --toplu 3000000 --gun 14
docker compose exec spark spark-submit is/toplu_is.py --sablon log
```

## 1. Z1: Ölçek hesabı (makineden bağımsız)

```bash
docker compose exec araclar python analiz/z1_olcek_hesabi.py
```

Girdiler `kanit/senaryo.txt` ve `kanit/olcumler.csv` (Z1 olay boyutu, Z2 Parquet boyutları).
Çıktılar `kanit/z1-olcek.txt` ve `olcumler.csv` içindeki `Z1,hesap,...` satırları.

## 2. Şema kurulumu (ES şablonları + Mongo koleksiyonları)

```bash
docker compose exec araclar python arama_pano/kur_es_mongo.py
```

## 3. Z6: Servis deposu

```bash
docker compose exec araclar python analiz/mongo_yukle.py                 # Delta özetleri → MongoDB
docker compose exec araclar python analiz/servis_p99_test.py --kaydet --not "MacBook Pro, Docker 7 GB"
```

Çıktılar `kanit/servis-p99.txt` ve `olcumler.csv` içindeki `Z6,mongo_gecikme_*` satırları
(3 tur × 1.000 sorgu). Tablo, indeksli sorguları ve aynı sorgunun indekssiz (COLLSCAN) hâlini
yan yana gösterir.

## 4. Z9: Arama ve pano

```bash
docker compose exec araclar python arama_pano/es_yukle.py        # maskeli Delta logları → web-loglari-* (~3 dk)
docker compose exec araclar python arama_pano/es_sorgular.py     # → kanit/es-sorgu.txt
docker compose exec araclar python arama_pano/kibana_kur.py      # panoyu içe aktarır
```

Pano adresi: http://localhost:5601/app/dashboards#/view/e-ticaret-web-log-panosu
Zaman aralığını verinin günlerine göre ayarlayıp ekran görüntüsünü `kanit/kibana-pano.png` olarak
kaydedin. 6. panel (akış alarmları), Kişi 2'nin akış işi `log-alarmlar-*` indeksine yazınca dolar.

Panoyu değiştirdiyseniz `python arama_pano/kibana_kur.py --olustur` komutu panoyu koddan yeniden
kurar ve `kibana_dashboard.ndjson` dosyasını günceller.

## 5. Z10: Grafikler

```bash
docker compose exec araclar python analiz/toplu_grafikler.py
```

Çıktılar `kanit/grafik-1.png`, `kanit/grafik-2.png`, bunların tabloları (`grafik-*-tablo.csv`) ve
`kanit/grafik-bulgular.txt`. Bulgu cümleleri veriden hesaplanır, rapora doğrudan alınabilir.

## Testler

```bash
docker compose exec araclar python -m unittest testler/test_sozlesme.py testler/test_kvkk_kalite.py -v
```

## Bilinen not (Kişi 1'e iletildi)

`ip_bilgisi.csv` boyut tablosunda bir IP iki kez geçiyor (G231210008 verisinde `10.110.164.66`).
`toplu_is.py` içindeki sol join bu IP'nin olaylarını iki kez sayıyor. Örnek çalıştırmada
2.988.062 temiz satır, Delta tablosunda 2.990.399 satır oldu. Çözüm: `toplu_is.py` dosyasında
boyut tablosu okunduktan sonra `boyut_df = boyut_df.dropDuplicates(["ip"])`. ES tarafı bundan
etkilenmez: deterministik `olay_id` sayesinde 2.990.399 yazım 2.988.062 belgeye iner.
