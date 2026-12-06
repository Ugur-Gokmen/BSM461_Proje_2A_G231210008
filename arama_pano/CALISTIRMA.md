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

## 6. Z11: ES kırılma deneyi (yazma yükü + bellek baskısı)

Panodaki `web-loglari-*` verisine dokunmaz; yazma ayrı `z11-es-deney` indeksine yapılır ve sonunda silinir.
Tur başına 1.000.000 belge × 3 tur × 4 seviye, yaklaşık 10 dk/faz.

```bash
# A: normal heap (768 MB)
docker compose exec araclar python -u analiz/z11_es_kirilma.py --asama yuk --adet 1000000

# B: heap 256 MB. ES_JAVA_OPTS'u -Xms256m -Xmx256m yapan bir override ile ES'i yeniden başlatın.
# Ağır sorgu bu bellekte düğümü OOM ile öldürüyor (B0), bu yüzden yazma ölçümünde atlanır.
docker compose exec araclar python -u analiz/z11_es_kirilma.py --asama bellek --agir-atla --adet 1000000

# Sonra ES'i normal heap ile yeniden başlatın. Yalnızca raporu yeniden üretmek için:
docker compose exec araclar python analiz/z11_es_kirilma.py --rapor
```

Çıktılar: `kanit/kirilma-deneyi-es.{json,txt,png}`, `kanit/kirilma-deneyi-es-log.txt` (ES günlüğü alıntısı) ve
`kanit/olcumler.csv` içindeki `Z11,es_*` satırları.

## Testler

```bash
docker compose exec araclar python -m unittest testler/test_sozlesme.py testler/test_kvkk_kalite.py -v
```

## Not: boyut tablosundaki tekrar eden IP (düzeltildi)

`ip_bilgisi.csv` boyut tablosunda bir IP iki kez geçiyordu (G231210008 verisinde `10.110.164.66`) ve
`toplu_is.py` içindeki sol join bu IP'nin olaylarını iki kez sayıyordu (2.988.079 temiz satır yerine
2.990.414). Kişi 1 `main` dalında (`44f4fe7`) boyut tablosuna `dropDuplicates(["ip"])` ekledi; bu daldaki
kanıtlar düzeltilmiş tablolardan üretildi. ES tarafı zaten etkilenmiyordu: deterministik `olay_id`
tekrarlanan yazımları aynı belgeye indiriyordu.
