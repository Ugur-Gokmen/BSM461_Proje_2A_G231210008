# Sunum notları — Kişi 2 payı (3:30–9:00)

Her slaytta tek sayı vurgulanır; sayının kaynağı parantezde. Ölçülmeyen bir şeyi sorarlarsa "ölçmedik" demek doğru cevaptır.

## Bölüm A — 3:30–5:00 · Sıcak nokta ve watermark / teslim garantisi (1,5 dk)

**Slayt 1 — Sıcak nokta** (vurgulanan sayı: **2,698**)
- Bölüm anahtarı `ip`: en dolu bölüm ortalamanın 2,698 katı; tek IP satırların %27,842'si (`kanit/bolumleme-olcum.log`).
- `ip+yol` 1,253'e indiriyor; tuzlama (N=9) 1,926'da kaldı ve süreyi iyileştirmedi (düz 4,678 s, tuzlu 6,150 s).
- Neden: Spark shuffle'dan önce kısmi toplulaştırma yapıyor, sıcak nokta zaten büyük ölçüde gizleniyor.
- Karar: yük için `ip+yol` öneriyoruz; üretici `ip` göndermeye devam ediyor (ekip kararı).

**Slayt 2 — Watermark ve teslim garantisi** (vurgulanan sayı: **0 kayıp**, W = 11 dk)
- 120 s uyarı ile 10 dk geç veri çelişir → `update` modu: ön alarm hemen, kesin sonuç watermark sonrası.
- W=11 dk, 200 olay/s'de kaçan olay 0; W=2 dk'da %9,405–9,412 (3 tekrar; `kanit/watermark-deneyi.csv`).
- Ön alarm 36,7–41,8 s'de geliyor; kesin sonuç ≈729 s'de (W + 68–69 s).
- Yeniden başlatmada (SIGTERM, `kill -9`) kayıp 0, tekrar 0: tam bir kez *etkisi* (`kanit/restart-deneyi.csv`).

## Bölüm B — 5:00–7:00 · Canlı demo (2 dk)

**Hazırlık (sunumdan önce):** `docker compose ps` ile tüm konteynerler açık; `web-loglari` 16 bölümlü; Kibana panosu bir sekmede, zaman aralığı "Son 15 dakika"; iki PowerShell penceresi hazır. Komutlar tek satırdır.

**Pencere 1 — akış işi** (arka planda, sunumdan 1 dk önce başlat):
```powershell
docker compose exec spark spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi demo
```
**Pencere 2 — sırayla:**
```powershell
docker compose ps
docker compose exec araclar python araclar/uretici.py --grup G231210008 --sablon log --hiz 50 --sure 60
docker compose exec araclar python is/akis_es_mongo_yukleyici.py --tek-sefer --deney-etiketi demo
docker compose exec araclar python is/akis_es_mongo_yukleyici.py --say --deney-etiketi demo
```
Sonra Kibana panosunda 6. paneli (akış alarmları) göster. Anlatı: üretici → Kafka → Spark (30 s tetik) → S3 → yükleyici → ES/Mongo → pano. Sayı: kaynak ile ES/Mongo farkı 0 (`--say` çıktısı).

Not: 50 olay/s'lik kısa demoda yol başına istek sayısı düşük kalır (alarm için `istek ≥ 30` gerekir), bu yüzden canlı koşuda yeni alarm çıkmayabilir; olay sayıları (kaynak = ES = Mongo) yine görünür. Alarm tablosu için Kibana'da zaman aralığını 2026-12-10 15:00–16:10 UTC yap (ES/Mongo aktarım koşusu; `kanit/kibana-pano-akis.png` ile aynı görünüm).

**Yedek ekran kaydında görünmesi gerekenler:**
- `docker compose ps`: kafka, s3, spark, es, mongo, kibana "Up/healthy".
- Akış işinin başlangıç satırı: watermark=11 dk, tetik=30 s, eşik=0.166667, minPartitions=32.
- Spark UI (`localhost:4040`) Structured Streaming sekmesinde yığınların akması.
- Yükleyici çıktısında yüklenen belge sayıları; `--say` çıktısında fark 0.
- Kibana 6. panelde dolu alarm tablosu (yol, alarm sayısı, en yüksek 5xx oranı); ön/kesin ayrımı için `alarm_asamasi`.
- Kayıtta IP görünmemeli (çıktılarda yalnızca /24 maskeli); terminal geçmişinde parola yok.

**Demo çökerse:** yedek kaydı oynat ve `kanit/kibana-pano-akis.png` ile `kanit/es-mongo-entegrasyon.log` sayılarını göster (ES 103.511 olay, 23.873 alarm; fark 0).

## Bölüm C — 7:00–9:00 · Kırılma (2 dk)

**Slayt 3 — Spark Kafka kesintisinde ölüyor** (vurgulanan sayı: **376,1 s**)
- Kafka 146,1 s kapalı; Spark ≈62 s sonra zaman aşımıyla durdu, kendiliğinden dönmedi (K1).
- Yeniden başlatınca kayıp 0; ama ilk ön alarm 376,1 s sonra (sınır 120 s).
- Çözüm: süpervizör + "sorgu durdu" alarmı; ≥3 broker, RF=3.

**Slayt 4 — Üretici sessiz kayıp** (vurgulanan sayı: **4.000 / 4.000**)
- Kafka kapalıyken üretici "toplam 4.000 olay" yazıp çıkış kodu 0 ile bitti; Kafka'da 0 mesaj (3/3 tekrar, K1b).
- Çözüm: `flush()` dönüşü ve teslim geri çağrısı denetimi, hata koduyla çıkış, yerel kalıcı tampon.

**Slayt 5 — Tepe yük** (vurgulanan sayı: **36.675 olay/s**)
- 18.494 olay/s'de sınırda (S2 yığın 32,38 s > tetik 30 s); 36.675 olay/s'de kesin kırılma: yığın 73–80 s, lag 3.993.910, ilk ön alarm 166,1 s.
- İlk tıkanan bileşen Spark CPU (%1.462 / %1.600). 48.000 olay/s hiç denenmedi, tek makine.

**Slayt 6 — Geç veri watermark'ı aşınca** (vurgulanan sayı: **%9,18**)
- Gecikme 15 dk, W=11 dk: 5.496 olay çıktıda yok, hata verilmedi; alarm kararı bozulmadı (12/12) ama sayılar yer gerçeğinden saptı.
- Çözüm: W'yi gerçek dağılımdan seç, aşanları ayrı yola yaz, `numRowsDroppedByWatermark` için alarm.

## Hocanın sorabileceği sorular ve cevaplar

1. **Neden watermark 11 dk?** Kart en fazla 10 dk geç veri diyor, 1 dk pay ekledik. 200 olay/s'de W=11 ile kaçan olay 0, W=2 ile %9,405–9,412 çıktı (3 tekrar; `watermark-deneyi.csv`).
2. **Watermark'ı küçültüp 120 s'ye sığdıramaz mıydınız?** Kesin sonuç yaklaşık W + 68–69 s'de geliyor; 120 s için W en çok ≈51–52 s olmalı, bu da W=2 dk'dan küçük ve kayıp en az %9,405 olur. Bu yüzden ön alarmı 120 s içinde, kesin sonucu sonra veriyoruz. W < 2 dk ölçülmedi.
3. **Ön alarm ne kadar güvenilir?** Küçük patlamalarda ön alarmların %31–45'i geri çekildi (`watermark-deneyi.log`); gerçek büyük kesintide 7.540 ön alarmın 84'ü, yani yaklaşık %1,1 (`akis-buyuk-patlama.log`; tek koşu). Panoda "ön" etiketiyle gösterilmeli.
4. **Tam bir kez garantisini nasıl sağladınız?** Offset ve durum checkpoint'te; Delta yazımı `MERGE` ile idempotent; dosya çıktısı `_spark_metadata` günlüğüyle. SIGTERM ve `kill -9` koşularında kayıp 0, tekrar 0 (`restart-deneyi.csv`). Sınanmayan: broker, S3 ve makine arızası.
5. **Checkpoint olmasa ne olurdu?** Boş checkpoint ile yeniden başlatınca 29.135–29.951 olay kayboldu (en fazla bir kez); idempotent olmayan düz ekleme ise 5.985–5.990 tekrar üretti (en az bir kez). İkisi de 3 tekrar.
6. **Neden 16 bölüm?** Hızdan hesap 1 bölüm çıkıyor (üretici 243.091 kayıt/s); ama Spark 16 çekirdekli, paralellik için 16 seçtik. Bedeli: en dolu bölüm ortalamanın 5,238 katı (`kafka-olcum.log`).
7. **Neden `acks=all`?** Kayıp sınırı 0. Kitte ISR=1 olduğundan fark küçük: azami hızda yaklaşık %9 düşük hız, p99 78 ms yüksek; senaryo hızında fark yok. RF=3'te farkın büyümesi beklenir, ölçmedik.
8. **Tuzlama neden işe yaramadı?** Düz `groupBy` 4,678 s, tuzlu 6,150 s. Spark shuffle'dan önce kısmi toplulaştırma yapıyor; tuzlama ham satır taşınan yerlerde (Kafka bölümü, join) işe yarar. Dengede 2,698 → 1,926 iyileşme oldu.
9. **Sıcak noktayı Kafka'da çözdünüz mü?** Hayır; `ip+yol` yalnızca öneri (1,253). Üretici `ip` anahtarını kullanıyor ve değiştirmedik; bu ekip kararı.
10. **6.000 ve 48.000 olay/s'de çalıştı mı?** 6.000'e yakın iki kademe (5.331 ve 7.358 olay/s) sağlam: yığın 16–18 s, lag 0. 36.675 olay/s'de kırıldı; 48.000 olay/s denenmedi, tek üretici süreci 25.370 olay/s'den ileri gidemedi.
11. **Hangi bileşen önce tıkandı?** Spark: CPU %1.462 / %1.600, yığın süresinin %98'i `addBatch`. Kafka CPU %268 ve S3 %179 ile tavandan uzaktı. Üreticiler aynı CPU'yu paylaştığı için eşik alt sınırdır.
12. **Neden ES/Mongo'ya Spark içinden yazmadınız?** Spark'a bağlayıcı paketi kurmadık, akış işine dokunmadık, S3 tek doğruluk kaynağı kaldı. Bedeli ek süreç ve gecikme: ön alarm ES'te ortalama 10,03 s, olay ortalama 27,05 s sonra göründü (tek koşu).
13. **Tekrar gelen olay sonucu bozar mı?** Evet, tekilleştirmeden sayarsak: `/static/app.js` 153.782 yerine 153.455 çıktı (fark 327). Olay kimliği (8 alanın özeti) ile tekilleştiriyoruz; ikinci kez teslim edilen veri sonucu değiştirmedi.
14. **KVKK: IP nerede?** Çıktılarda yalnızca /24 maskeli IP var. Olay kimliği ham IP içerdiğinden hiçbir çıktıya yazılmıyor: maske ve diğer alanlar bilinirse 256 denemeyle IP bulunur.
15. **Kafka kesilirse ne olur?** Spark ≈62 s sonra durur ve kendiliğinden dönmez; elle başlatınca checkpoint'ten devam eder, kayıp 0. Üretici ise 146,1 s boyunca kuyruğa yazdı, kayıp 0; ama Kafka kapalıyken süreç biterse 4.000 olay sessizce kayboldu.
16. **Geç veri W'yi aşarsa?** 15 dk gecikmeyle 5.496 olay (%9,18) kayboldu ve hata verilmedi; alarm kararı doğru kaldı (12/12), sayılar saptı. İzlemek için `numRowsDroppedByWatermark`.
17. **Kayıp 0 şartı sağlandı mı?** Yalnızca sınadığımız koşullarda: W=11, 200 olay/s, süreç durdurma/öldürme. Broker kaybı, yüksek hız ve üretici teslimi bu iddianın dışında.
18. **Küçük dosya sorunu var mı?** Var: 3 dk'da 56 Parquet dosyası, ortalama 16.558 bayt. Öneri tetiği büyütmek ve birleştirmek; denenmedi.
19. **Bellek yetti mi?** Beş servis birlikte en çok 5.690,2 MiB kullandı, Docker sınırı 7.820,3 MiB; OOM olmadı.
20. **CAP/PACELC'de seçiminiz ne?** Kafka'da C (kayıp 0, `acks=all` ve `min.insync.replicas=2`), PC/EC. Bu üretim önerisidir; kit tek düğümdür ve bölünme ölçülmedi.

## Diğer üyelerin kararlarından sorulabilecekler (kısa not)

- **Parquet / Delta, zstd, broadcast join (Kişi 1):** toplu hat, `README.md` §5.1 ve `kanit/olcumler.csv` (Z2, Z4, Z5, Z7). Ayrıntıyı o üye anlatır; benim payım değil.
- **ES/Mongo sözleşmesi ve Kibana panosu (Kişi 3):** `arama_pano/SOZLESME.md`. Benim eklediğim yalnızca iki alan: `alarm_asamasi`, `kesinlesme_zamani`; `alarm_durumu = ALARM` ⇔ aşama `on` ya da `kesin`.
- **Ön alarmın panoda gösterimi:** ekip kararı; ben ön/kesin ayrımını veriyorum, pano sorgusu `alarm_durumu: "ALARM"`.
- **S3 kesintisi ve ES kırılma deneyleri:** `kanit/kirilma-deneyi-s3.txt`, `kanit/kirilma-deneyi-es.txt`; sorulursa "o deney arkadaşımın" deyip dosyayı göster.
