# Z11 — "Bu sistem nerede kırılır?" — Kişi 2 deneyleri (rapor Bölüm 11 taslağı, Kişi 2 kısmı)

Grup G231210008, Şablon 1 (web sunucu log'u). Ölçüm tarihi: 2026-12-09 (ilk koşular) ve 2026-12-10/11 gecesi (ek tekrarlar; ES, Kibana ve Mongo kapsayıcıları durdurulmuş, 2026-12-10T17:26:56Z–2026-12-10T23:25:26Z, `kanit/ek-olcumler-ortam.log`). Ortam: tek makine (16 çekirdek, Docker 7,64 GiB), tek Kafka 4.0 broker (KRaft, `web-loglari` 16 bölüm, kopya 1), Spark 3.5.3 `local[*]` (sürücü 1 g), SeaweedFS S3.
Kaynaklar: `kanit/kirilma-deneyi-kafka.log`, `kanit/kirilma-deneyi-tepe.{log,csv}`, `kanit/kirilma-deneyi-tepe-ilk-alarm.txt`, `kanit/kirilma-deneyi-gecveri.{log,csv}`, `kanit/olcumler.csv` (`bilesen=Z11`, `deney=kirilma_kafka|kirilma_tepe|kirilma_gecveri`).
Senaryo kartı (`kanit/senaryo.txt`): ortalama 6.000 olay/s, tepe 8× = 48.000 olay/s, uyarı en geç 120 s, geç veri %15 (en fazla 10 dk), kayıp sınırı 0.
Kişi 1 (S3, `kanit/kirilma-deneyi-s3.txt`) ve Kişi 3 (ES, `kanit/kirilma-deneyi-es.*`) deneyleri bu notta tekrarlanmadı; tabloda yalnızca Kişi 2'nin satırları var.

**Kapsam ve sapmalar (dürüstlük notu).** İlk gün süre sınırı yüzünden K1, K2 ve K3b tek koşu yapılmıştı. Ek gecede (2026-12-10/11) şunlar **tamamlandı**: K1, K3b, `k2-t1b` ve `k2-t3` için 3 koşu (ilk koşu + 2 yeni; K1b zaten 3 tekrardı), K3a (`--gec-orani 0.5`, kart sınırı 10 dk) için 3 koşu ve `k2-t3` yükünde minPartitions 0 ↔ 32 karşılaştırması (`k2-t3-mp0`, ardından aynı yük ve tohumla `k2-t3-mp32`). **Hâlâ tek koşu:** `k2-t1` ve `k2-t2`. **Ölçülmedi:** 48.000 olay/s kademesi (bu makinede ulaşılamadığı ölçüldü, yeniden denenmedi) ve K3b'de kesinleşme / geri çekilme oranı (K3b'de düşük hızlı "kuyruk" kullanılmadı; P5'te yalnızca pencerelerin kesinleşmesi içindi). K2 tekrarlarında üretici tohumları farklıdır (tekrar 2: 2001+n, tekrar 3: 3001+n; ilk koşu 1001+n); K1, K3a ve K3b tekrarlarında varsayılan tohum kullanıldı (aynı veri dizisi, yalnızca zamanlama değişir).

## Z11 tablosu — Kişi 2 satırları

| kırılma noktası | tetikleyen | belirti / neye bakınca | ne yaparız |
|---|---|---|---|
| **K1 · Spark akışı Kafka kesintisinde ölüyor, kendiliğinden dönmüyor** | `docker compose stop kafka` (3 koşuda 138,7–146,1 s erişilemez) | durdurmadan 61–96 s sonra (62 / 96 / 61 s) Kafka zaman aşımı, `Task ... failed 1 times; aborting job`, üç sorgu `terminated with error`; 3/3 koşuda Kafka dönünce de süreç ölü (kendiliğinden toparlanma 0/3); ilk ön alarm patlamadan **376,1 / 343,4 / 341,4 s** sonra (ort. 353,6 s; sınır 120 s); kayıp 0 (3/3) | süpervizör (K8s/systemd yeniden başlatma) + "sorgu durdu" alarmı; çok broker, RF=3; küme kipinde `spark.task.maxFailures` > 1; Kafka sağlık izleme |
| **K1b · Üretici kesintide sessizce olay kaybediyor** | Kafka erişilemezken üretici süreci sona eriyor (`--sure` biter ya da süreç kapanır) | üretici `✓ toplam 4.000 olay` basıp **çıkış kodu 0** ile bitiyor; yalnızca stderr'de `Producer terminating with 4004 messages ... still in queue`; Kafka'da 0 mesaj (3/3 tekrar) | `flush()` dönüş değerini ve teslim geri çağrısını denetle, kalan > 0 ise hata kodu ile çık; hata sayacı/alarm; kalıcı tampon (outbox) |
| **K2 · Tepe yük** | giriş hızı ≈18,5 bin olay/s'yi (3 üretici, tek koşu) aşınca sınırda, ≈36,7–41,6 bin olay/s'de (6 üretici, 3 koşu) kesin; ilk tıkanan bileşen Spark (`local[*]`, çekirdekler) | S2 yığın süresi 18,5 bin/s'de ort. 32,4 s (tetik 30 s'yi aşıyor, tek koşu); 6 üreticiyle S1 yığını 58,3–73,2 s (ort. 63,5 s) · S2 62,6–80,2 s; Kafka'da lag 3,89–3,99 M (S1) offset'e çıkıyor; gecikme üst sınırı 127,3–151,3 s (ort. 136,7 s); ilk ön alarm 155,4–166,1 s (sınır 120 s; tanım notu aşağıda); 5 dk yük + 120 s beklemede ≈1,11 M offset işlenmemiş kalıyor; `docker stats`: Spark CPU %1.462 (16 çekirdeğin ≈14,6'sı), `addBatch` yığın süresinin %98'i; OOMKilled yok, sorgu ölmedi, olay kaybı yok | `local[*]` yerine ayrı yürütücülü küme (çekirdek ve bölüm sayısı ölçekle), üç sorgunun aynı konuyu üç kez okumasını tek okumaya indirmek, üreticiyi ayrı makineye almak; lag ve `yığın süresi > tetik` alarmı; `maxOffsetsPerTrigger`/tetik ayarı ve durum belleği planı |
| **K3b · Gecikme watermark'ı aşıyor** | `--gec-orani 0.5 --gec-en-fazla-dk 15`, W = 11 dk | 3 koşuda `numRowsDroppedByWatermark` 5.492–5.503; yer gerçeğine göre **5.485–5.496 olay (ort. 5.490; %9,17) çıktıda yok**; 5.310 (pencere, yol) sayımı yer gerçeğinden farklı (ilk koşu); alarm kararı bozulmadı (kaçan 0, yanlış 0; 3/3). **K3a kontrolü** (aynı oran, gecikme ≤ 10 dk): 3/3 koşuda kaçan 0 | W'yi gerçek geç veri dağılımından seç; watermark'ı aşan olayları atmak yerine ayrı yola (yan çıkış / soğuk yol) yaz; kayıp sayacı ve alarm |

---

## K1 — Kafka düğüm kaybı

**Düzenek.** Akış `spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi k1` (W=11 dk, tetik 30 s, minPartitions 32, `maxOffsetsPerTrigger` 1.440.000, varsayılanlar). Tek üretici `uretici.py --hiz 200` (76.400 olay, 10:06:32–10:12:56 UTC). 10:09:30,474 UTC'de `docker compose stop kafka` (komut 10:09:33,034'te döndü); 10:11:34,594'te `docker compose start kafka`; TCP 10:11:54,297'de, offset sorgusu 10:11:56,560'ta yanıt verdi → Kafka stop komutundan offset yanıtına kadar **146,1 s** erişilemezdi. Kesinti 10:09:30'a (:X9:30) denk getirildi ki 10:10:00 hata patlaması kesintinin içine düşsün. Başlangıç / bitiş offset'leri, üretici çıktısı ve Spark çıktısı `kanit/kirilma-deneyi-kafka.log`'da.

**Ne gördük, neye bakınca.**

| gözlem | değer | kaynak |
|---|---|---|
| üretici (kesinti boyunca çalışmayı sürdürdü) | 7 `FAIL` satırı: önce `Disconnected (after 177604ms in state UP)`, `Connection refused`, sonra `Failed to resolve 'kafka:29092': Name or service not known` (Docker DNS durmuş kapsayıcıyı çözmüyor); çıkış kodu 0; toplam 76.400 | log, "üretici çıktısı" |
| kayıp (üretici toplamı ↔ Kafka) | üretici 76.400 · offset farkı 76.549 · farklı ham mesaj 76.400 → **kayıp 0**; fazla 149 = üreticinin kendi tekrarları (`--tekrar-orani` 0,002) | log, "referans" |
| Spark ilk hata | 10:10:32 (durdurmadan ≈62 s sonra): `TimeoutException ... before the position for partition web-loglari-3 could be determined`; `Task 29 in stage 400.0 failed 1 times; aborting job`; `Failed to construct kafka consumer / No resolvable bootstrap urls given in bootstrap.servers` (4 kez); `Query olaylar/akis_yavas_yol/akis_alarm ... terminated with error` | log, "Spark spark-1.out" bölümü |
| kesinti boyunca yığın | 0 (kesinti öncesi son yığın 10:09:13'te bitti; en uzun yığınlar arası boşluk 372,3 s) | log, "zaman çizelgesi" |
| kendiliğinden toparlanma | **hayır**: Kafka döndükten 180 s sonra (10:14:59) akış süreci ölü; OOMKilled=false | log |
| toparlanma (elle/otomatik yeniden başlatma, aynı checkpoint) | yeniden başlatma 10:15:01,870; ilk yığın hedef offset'e ulaştı → **74,7 s** (komuttan), Kafka dönüşünden (offset yanıtı) **260,0 s** | log, "toparlanma" |
| ön alarm gecikmesi | 10:10:00 patlaması → ilk ön alarm **376,1 s** sonra (Delta yazımı 10:16:16) — 120 s sınırının 3,1 katı | log, "ilk ön alarm" |
| sonuç doğruluğu | kayıp 0, tekrar 0, `s1_gercek_uyumsuz` 0, `akis_alarm` anahtar tekrarı 0 (checkpoint'ten devam edildi; yeniden başlatmadan sonraki ilk yığın batch 6, 6.014 satır) | log |

**Tekrarlar (ek gece; `k1` = yukarıdaki koşu, `k1-2` ve `k1-3` aynı düzenekle).** Kaynak: `kanit/kirilma-deneyi-kafka.log` ("EK ÖLÇÜMLER" bölümü), `kanit/olcumler.csv` (`kirilma_kafka`, `*_3tekrar`).

| ölçü | k1 | k1-2 | k1-3 | ortalama |
|---|---|---|---|---|
| Kafka erişilemez süre (s; stop komutundan offset yanıtına) | 146,1 | 140,9 | 138,7 | 141,9 |
| Spark ilk zaman damgalı hata (s; durdurmadan sonra, saniye çözünürlüklü) | 62 | 96 | 61 | 73 |
| kendiliğinden toparlanma | hayır | hayır | hayır | 0/3 |
| toparlanma, Kafka dönüşünden (s) | 260,0 | 232,1 | 232,7 | 241,6 |
| toparlanma, yeniden başlatma komutundan (s) | 74,7 | 45,4 | 46,2 | 55,4 |
| ilk ön alarm gecikmesi (s; sınır 120) | 376,1 | 343,4 | 341,4 | 353,6 |
| kayıp (olay) / ureticinin kendi tekrarı | 0 / 149 | 0 / 146 | 0 / 98 | 0 / 131 |

Sonuç üç koşuda da aynı: süreç ölüyor, kendiliğinden dönmüyor, yeniden başlatınca kayıp 0 ve ön alarm 120 s sınırının 2,8–3,1 katı. Sayısal ayrıntılar değişiyor: `k1-2`'de ilk hata, Spark'ın konu bilgisini (`describeTopics`) alamayıp KafkaAdminClient oluşturamamasıyla 96 s sonra geldi (`k1` ve `k1-3`'te tüketici konum zaman aşımıyla ≈61–62 s), yani ilk hatanın türü ve süresi kesinti anındaki yığın aşamasına bağlı. Üretici toplamı koşular arasında farklıdır (76.400 / 75.400 / 53.600) çünkü üreticinin kesintiden önceki çalışma süresi (yük penceresine hizalama beklemesi yüzünden) farklıydı: `k1-3`'te üretici kesintiden yalnızca ≈1 dk 11 s önce başladı; kayıp her koşuda kendi üretici toplamına göre hesaplandı.

**Tetikleyen.** Tek broker durdu. Spark Kafka tüketicisi 60 s beklemeden sonra zaman aşımı verir; `local[*]` kipinde `spark.task.maxFailures=1` olduğundan tek görev hatası işi durdurur. Üretici ise kuyruğa yazmayı sürdürür (tampon 100.000 mesaj, `message.timeout.ms` 300 s), bu yüzden 146 s'lik kesintide üretici tarafı kayıp vermedi.

**Gerçek üretimde.** (1) Tek broker yerine ≥3 broker, RF=3, `min.insync.replicas=2`, `acks=all`: tek düğüm kaybında konu erişilebilir kalır. (2) Akış işini süpervizörün (Kubernetes `restartPolicy`, systemd) otomatik yeniden başlatması ve `StreamingQueryListener.onQueryTerminated` ile "sorgu durdu" alarmı; checkpoint sayesinde devam tam-bir-kez etkisiyle olur (bu deneyde kayıp 0, tekrar 0). (3) 120 s uyarı süresi için kesinti süresi izlenir: Kafka kullanılabilirlik alarmı ve yedek hat. (4) Bu deneyde yeniden başlatmayı betik yaptı; ölçülen toparlanma süreleri bu süpervizörün gecikmesini içermez.

**Sınırlar.** 3 koşu; tek makine; kesinti 139–146 s (300 s'lik `message.timeout.ms` aşılmadı, o durumda üretici tamponunun da kaybı beklenir — **ölçülmedi**). Yeniden başlatmayı süpervizör değil orkestratör betiği yaptı.

## K1b — Kapalı Kafka'ya üretici (P3'te bulunan risk gerçekleşti)

P3'te `uretici.py`'nin teslimi doğrulamadığı (`flush(10)` dönüşü denetlenmiyor, teslim geri çağrısı yok) belirtilmişti. Burada ölçüldü: Kafka kapalıyken `uretici.py --hiz 200 --sure 20` (3 tekrar, her tekrarda Kafka önce durduruldu, üretici bitince başlatıldı).

| tekrar | üretici toplamı | çıkış kodu | Kafka offset farkı | kaybolan |
|---|---|---|---|---|
| 1 | 4.000 | 0 | 0 | 4.000 |
| 2 | 4.000 | 0 | 0 | 4.000 |
| 3 | 4.000 | 0 | 0 | 4.000 |

Üretici bu üç koşuda da `✓ toplam 4.000 olay` yazdı ve başarıyla (kod 0) bitti; tek ipucu stderr'deki `Producer terminating with 4004 messages (715242 bytes) still in queue or transit: use flush() to wait for outstanding message delivery` satırı. **Kayıp sınırı 0 olan bir senaryoda bu sessiz kayıptır.** Tetikleyen: Kafka erişilemezken üreticinin 10 s'lik `flush`'ı süresiz bekleyemeden süreç bitmesi. Üretimde: `flush()` dönüşü ve her mesajın `on_delivery` sonucu denetlenir, teslim edilemeyen sayısı > 0 ise süreç hata koduyla çıkar, mesajlar yerel kalıcı tampona (outbox/disk) yazılır, hata sayacı alarm üretir.

## K3b — Geç veri patlaması, gecikme watermark'ı aşıyor

**Düzenek.** W = 11 dk, `uretici.py --hiz 200 --sure 300 --gec-orani 0.5 --gec-en-fazla-dk 15` (60.000 olay, 10:26:32–10:31:34 UTC; geç olay gecikmesi 30 s ile 15 dk arası düzgün dağılır). Akış `--deney-etiketi k3b`, gerçek eşik 0,166667. Yer gerçeği: `is/akis_referans.py --alarm-dogruluk` (Kafka'dan akıştan bağımsız toplu okuma; geç gelenler dahil tekil temiz olaylardan 5/1 dk (pencere, yol) sayımı ve alarmı).

| ölçü | K3b (0,5 · 15 dk) | P5 referansı (0,30 · ≤10 dk · 3 tekrar) | kaynak |
|---|---|---|---|
| gönderilen / offset farkı / farklı ham mesaj | 60.000 / 60.117 / 60.000 | — | `kirilma-deneyi-gecveri.csv` |
| tekil temiz olay (yer gerçeği) | 59.870 | 68.202–68.210 | csv / `watermark-deneyi.csv` |
| çıktıda yazılan | 54.374 | = tekil temiz | csv |
| **kaçan olay** | **5.496 (%9,180)** | **0** | csv |
| `numRowsDroppedByWatermark` (tekilleştirme operatörü) | 5.503 (toplulaştırma operatörü: 0) | 0 | csv |
| `s1_gercek_uyumsuz` (istek/5xx sayısı yer gerçeğinden farklı (pencere, yol)) | 5.310 (tabloda 17.830 satır) | — | log |
| **alarm doğruluğu** | yer gerçeği 12 alarm, tabloda 12, **kaçan 0, yanlış 0** | — | csv |
| ilk ön alarm (10:30:00 patlaması) | 43,2 s | 38,8–40,4 s | csv |
| S1 yığın süresi ort. | 12,02 s | 11,05–11,09 s | csv |
| durum (tekilleştirme) | 54.374 satır, 10,6 MB | — | csv |
| durum (S1: tekilleştirme + toplulaştırma, toplam) | 83.842 satır, 22,3 MB | — | csv |

**Kırılma.** Gecikmesi watermark'ı aşan olaylar tekilleştirme operatöründe atılıyor: 5.496 olay (%9,18) çıktıda yok. P5'te W=11 ile aynı yük (200 olay/s, ≤10 dk) 0 kayıp veriyordu; kayıp, gecikme üst sınırı 15 dk'ya çıkınca ortaya çıktı. Hesapla beklenen oran ≈ %13,8'di (geç olayların (900−660)/(900−30) ≈ %27,6'sı, olayların yarısı geç); ölçülen bunun ≈0,67 katı. Farkın nedeni doğrulanmadı (P5'teki W=2 koşularında da ölçülen kayıp hesaptaki beklentinin ≈0,74 katıydı); olası katkılar (ilk yığınlarda watermark'ın henüz ilerlememiş olması, watermark'ın bir önceki yığından hesaplanması) **sınanmadı**.

**Dürüst sonuç: alarm kararı bozulmadı.** Yer gerçeğindeki alarmların hepsi yakalandı (12/12, 13/13, 13/13; üç koşu), yanlış alarm 0. Kırılma burada alarm kararında değil, **sayılarda**: 5.310 (pencere, yol) anahtarında istek ya da 5xx sayısı yer gerçeğinden farklı; S2'deki yavaş yol sıralaması ve yol istatistikleri de aynı atılan olayları yok sayar. Küçük, eşiğe yakın pencerelerde (istek ≈ 30, oran ≈ 0,1667) aynı kayıp alarmı kaçırtabilir; üç koşuda da öyle bir pencere denk gelmedi.

**Tetikleyen.** Geç veri gecikmesi (15 dk) > W (11 dk). Watermark ilerledikten sonra daha eski olay tekilleştirme durumundan ve toplulaştırmadan dışlanır; Spark bunu hata vermeden atar. Neye bakınca görülür: yalnızca `numRowsDroppedByWatermark` > 0 ve Kafka'daki ile çıktıdaki olay sayısı farkı (referans betiği); iş hata vermez.

**Gerçek üretimde.** Gecikme dağılımının üst kuyruğunu ölç ve W'yi buna göre seç (daha büyük W durum belleğini ve kesin sonucun gecikmesini artırır: P5 W=2 → ≈189 s, W=11 → ≈729 s); watermark'ı aşan olayları atmak yerine ayrı bir yan çıkışa (soğuk yol / geç olay kuyruğu) yaz ve toplu işte düzelt; `numRowsDroppedByWatermark` için izleme ve alarm; kayıp sınırı 0 ise "kaçan olay" sayacı panoda gösterilir.

**Tekrarlar ve K3a kontrolü (ek gece, 3'er koşu; ilk sütun yukarıdaki koşu).** Kaynak: `kanit/kirilma-deneyi-gecveri.csv`, `kanit/olcumler.csv` (`kirilma_gecveri`, `k3a|k3b ..._3tekrar`).

| ölçü | K3b (0,5 · ≤15 dk) k3b / k3b-2 / k3b-3 | ort. | K3a (0,5 · ≤10 dk) k3a / k3a-2 / k3a-3 | ort. |
|---|---|---|---|---|
| gönderilen | 60.000 ×3 | 60.000 | 60.000 ×3 | 60.000 |
| **kaçan olay** | **5.496 / 5.485 / 5.489** | **5.490** | **0 / 0 / 0** | **0** |
| kaçan yüzde | 9,1799 / 9,1615 / 9,1682 | 9,1699 | 0 ×3 | 0 |
| `numRowsDroppedByWatermark` (tekilleştirme) | 5.503 / 5.492 / 5.496 | 5.497 | 0 ×3 | 0 |
| alarm kaçan / yanlış | 0 / 0 (×3) | 0 / 0 | 0 / 0 (×3) | 0 / 0 |
| yer gerçeği alarm sayısı | 12 / 13 / 13 | — | 5 / 15 / 16 | — |
| ilk ön alarm (s) | 43,2 / 40,2 / 40,9 | 41,4 | 39,7 / 42,7 / 41,5 | 41,3 |
| S1 yığın ort. (s) | 12,02 / 11,56 / 11,61 | 11,73 | 10,61 / 10,78 / 10,60 | 10,66 |

**K3a sonucu.** Geç olayların gecikmesi W'nin (11 dk) içinde kaldığında (≤10 dk, olayların yarısı geç) üç koşuda da kaçan olay 0, düşen satır 0, alarm kaçan/yanlış 0: kayıp sınırı 0 korunuyor. Kırılma gecikme dağılımının W'yi aşmasıyla başlıyor: yalnızca üst sınırı 10 dk'dan 15 dk'ya çıkarmak kayıbı 0'dan ≈%9,17'ye (5.490 olay) çıkardı; K3b'nin üç koşusu 5.485–5.496 aralığında tutarlı. Hesapla beklenen K3b kaybı ≈%13,8 idi, ölçülen bunun ≈0,66 katı; farkın nedeni hâlâ doğrulanmadı. Yer gerçeği alarm sayısı koşudan koşuya değişir (K3a'da 5–16) çünkü kısa koşunun kaç 10 dakikalık küçük patlamaya denk geldiği başlangıç zamanına bağlıdır; bu bir ölçüm hatası değil, yük zamanlaması.

**Sınırlar.** Üç koşu; kuyruk kullanılmadığından ön/kesin/geri çekilen alarm oranı bu koşularda ölçülmedi; yük 200 olay/s; tohum her koşuda aynı (aynı veri dizisi).

## K2 — Tepe yük

**Düzenek.** Akış her koşuda temiz checkpoint ile `spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi k2-*` (W=11 dk, tetik 30 s, minPartitions 32, `maxOffsetsPerTrigger` 1.440.000, üç sorgu: `akis_alarm` = S1, `akis_yavas_yol` = S2, `olaylar`). Üretici `uretici.py` (ayrı süreçler, her birine farklı `--tohum`), yük ≈300 s, `kill -INT` ile kesilir; ardından ≤120 s boşaltma beklemesi. Üretici sürecin kendi uyku payı yüzünden gerçek hız hedefin altında kalır, bu yüzden **gerçekleşen hız Kafka offset farkından** ölçüldü. Her 6 s'de `docker stats` ve Kafka bitiş offset'i örneklendi. Kırılma ölçütleri koşudan önce sabitlendi: (i) ort. yığın süresi > 30 s, (ii) lag ≥ 5 yığında kesintisiz artıyor, (iii) OOM / sorgu ölümü, (iv) alarm gecikmesi > 120 s.

**Ölçülen sonuçlar** (kaynak: `kanit/kirilma-deneyi-tepe.csv`, `kanit/kirilma-deneyi-tepe.log`; `k2-t1` ve `k2-t2` tek koşu, `k2-t1b` ve `k2-t3` için aşağıdaki "tekrarlar" tablosu).

| koşu | üretici × hedef hız | **gerçekleşen hız (offset farkı ÷ yük süresi)** | S1 yığın ort. / en çok (s) | S2 yığın ort. (s) | olaylar yığın ort. (s) | gecikme üst sınırı en çok (s) | lag en çok (offset) | boşaltma |
|---|---|---|---|---|---|---|---|---|
| `k2-t1` | 1 × 6.700 | **5.331/s** (1.604.550 / 301 s) | 16,42 / 18,75 | 17,24 | 7,40 | 48,75 | 0 | 20 s |
| `k2-t1b` | 2 × 4.300 | **7.358/s** (2.214.780 / 301 s) | 17,98 / 20,73 | 18,55 | 8,46 | 50,73 | 0 | 36 s |
| `k2-t2` | 3 × 10.000 | **18.494/s** (5.585.204 / 302 s) | 29,64 / 37,72 | **32,38** | 14,02 | 73,48 | 0 | 33 s |
| `k2-t3` | 6 × 11.000 | **36.675/s** (11.039.140 / 301 s) | **73,21** / 77,60 | **80,23** | 31,61 | **151,28** | **3.993.910** (S1) · 5.001.330 (S2) | **yapılamadı** (1.113.926 / 1.113.916 offset eksik) |

**Tekrarlar (ek gece).** `k2-t1b` ve `k2-t3` aynı düzenekle iki kez daha koşuldu (`-2`: üretici tohumları 2001+n, `-3`: 3001+n; ilk koşu 1001+n). Kaynak: `kanit/kirilma-deneyi-tepe.csv`, `kanit/olcumler.csv` (`kirilma_tepe`, `*_3tekrar`).

| ölçü | `k2-t1b` (2 × 4.300): ilk / -2 / -3 | ort. | `k2-t3` (6 × 11.000): ilk / -2 / -3 | ort. |
|---|---|---|---|---|
| gerçekleşen hız (olay/s) | 7.358 / 7.555 / 7.562 | 7.492 | 36.675 / 41.556 / 41.393 | 39.875 |
| S1 yığın ort. (s) | 17,98 / 15,01 / 15,39 | 16,13 | 73,21 / 58,27 / 59,03 | 63,50 |
| S1 yığın en çok (s) | 20,73 / 19,27 / 17,85 | 19,28 | 77,60 / 68,34 / 68,60 | 71,51 |
| S2 yığın ort. (s) | 18,55 / 16,49 / 16,28 | 17,11 | 80,23 / 62,62 / 62,95 | 68,60 |
| olaylar yığın ort. (s) | 8,46 / 7,79 / 7,07 | 7,77 | 31,61 / 29,23 / 26,59 | 29,14 |
| lag en çok (offset) | 0 / 0 / 0 | 0 | 3.993.910 / 3.910.893 / 3.889.779 | 3.931.527 |
| gecikme üst sınırı en çok (s) | 50,73 / 49,27 / 47,85 | 49,28 | 151,28 / 131,38 / 127,32 | 136,66 |
| ilk ön alarm, `akis_kontrol` tanımı (a) (s) | 49,3 / 43,8 / 16,0 | 36,4 | — / 155,4 / 156,5 | — |
| Spark CPU en çok (%) | 1.350 / 1.203 / 1.301 | 1.285 | 1.462 / 1.387 / 1.423 | 1.424 |

Sonuç değişmedi: `k2-t1b` (≈7,5 bin/s, senaryo ortalamasının üstü) üç koşuda da sağlam (yığın 15–18 s, lag 0, gecikme üst sınırı < 51 s); `k2-t3` (≈37–42 bin/s) üç koşuda da kırıldı (S1 yığını 58–73 s, tetiğin ≈2–2,4 katı; lag ≈3,9 M offset; gecikme üst sınırı 127–151 s > 120 s). İlk `k2-t3` koşusu diğer ikisinden yavaş çıktı (36.675 ↔ ≈41.500 olay/s; yığın 73,2 s ↔ ≈58,7 s); nedeni doğrulanmadı (üretici hızı da farklı, ilk koşuda diğer kapsayıcıların durumu aynı olmayabilir), bu yüzden 36,7 bin/s tek başına temsil değerdir demiyorum: üç koşunun ortalaması 39,9 bin/s ve yığın 63,5 s. `k2-t1b-3`'ün 16,0 s'lik ön alarm süresi (öbürleri 43,8–49,3 s) yük ile patlama dakikasının tetik aralığındaki göreli konumundan gelebilir; sınanmadı. `k2-t3` ilk ön alarm gecikmesi (a) tanımıyla 155,4 / 156,5 s (ilk koşuda damga tanımı (b) ile 166,1 s; iki tanım karıştırılmadı): üç koşuda da 120 s sınırı aşıldı. Bu sefer `akis_kontrol` t3 türü koşularda `--driver-memory 2g` ile çalıştırıldığı için OOM vermedi (yalnız analiz adımı; akış etkilenmedi).

**minPartitions 0 ↔ 32 karşılaştırması.** `k2-t3` yükü (6 × 11.000, tohum 1001–1006) önce `--min-bolum 0` (`k2-t3-mp0`), hemen ardından varsayılan 32 (`k2-t3-mp32`, kontrol) ile koşuldu; `k2-t3` ilk koşusu ve `-2`, `-3` de mp 32'dir. Kaynak: `kanit/kirilma-deneyi-tepe.csv`.

| ölçü | mp 32 · `k2-t3` | mp 0 · `k2-t3-mp0` | mp 32 · `k2-t3-mp32` (kontrol) | mp 32 · `-2` / `-3` |
|---|---|---|---|---|
| gerçekleşen hız (olay/s) | 36.675 | 40.729 | 40.438 | 41.556 / 41.393 |
| S1 yığın ort. / en çok (s) | 73,21 / 77,60 | 60,53 / 64,06 | 61,90 / 72,99 | 58,27 / 68,34 · 59,03 / 68,60 |
| S2 yığın ort. (s) | 80,23 | 64,45 | 70,22 | 62,62 / 62,95 |
| olaylar yığın ort. (s) | 31,61 | 30,56 | 30,07 | 29,23 / 26,59 |
| lag en çok (offset) | 3.993.910 | 3.836.804 | 3.634.231 | 3.910.893 / 3.889.779 |
| gecikme üst sınırı en çok (s) | 151,28 | 127,44 | 134,64 | 131,38 / 127,32 |
| Spark CPU en çok (%) | 1.462 | 1.471 | 1.277 | 1.387 / 1.423 |

**Sonuç: bu yükte minPartitions 0 ile 32 arasında ayırt edilebilir fark yok.** Aynı yük ve sırayla (mp0 → mp32) S1 ortalama yığın 60,53 s ↔ 61,90 s, gerçekleşen hız 40.729 ↔ 40.438 olay/s; `mp0` değerleri mp 32'nin dört koşusunun aralığında (S1 yığın 58,27–73,21 s, gecikme üst sınırı 127,32–151,28 s) kalıyor. İkisi de kırıldı (yığın > 30 s, gecikme üst sınırı > 120 s). "minPartitions=32 sıcak bölümü böler ve kırılmayı geciktirir" hipotezi bu ölçümle **desteklenmedi**; desteklenmeyen de, çürütülen de ayrı şeydir: tek makinede 16 çekirdek ve 16 bölümle darboğaz toplam CPU idi (Spark CPU ≈%1.300–1.470), sıcak bölüm etkisi (P3: 5,238×) bu yük düzeyinde yığın süresini ayırt edecek kadar baskın çıkmadı. Sıra etkisi: kontrol koşusu (mp32, ikinci) ile ilk mp32 koşuları arasındaki fark (73,21 ↔ 61,90 s) mp0 ↔ mp32 farkından (1,4 s) büyük; yani koşudan koşuya değişim karşılaştırılan etkiden büyük.

- **Hedef hızlara ulaşılamadı.** `k2-t1` hedefi 6.000/s'ye ulaşmadı (5.331/s); bu yüzden `k2-t1b` (2 üretici) eklendi ve 7.358/s ile senaryo ortalamasının (6.000/s) üstüne çıkıldı. `k2-t2` hedefi 24.000/s'ye ulaşmadı (18.494/s). `k2-t3` hedefi senaryonun tepesi olan 48.000/s'ye **ulaşmadı**: ilk koşuda 36.675/s, ek koşularda 40.438–41.556/s (tepenin ≈%76–87'si). Yani senaryonun 48.000/s tepesi bu düzenekte **hiç denenmedi**; kırılma ölçümü 36,7–41,6 bin/s aralığında yapıldı. Üreticiler Spark, Kafka ve S3 ile aynı 16 çekirdeği paylaştığından gerçek bir tepe (ayrı üretici makineleri) bu sayıların **üst değil alt** sınırını verir.
- **Ön alarm gecikmesi** (patlama dakikasının başından, 120 s sınırına karşı). İki tanım var ve ikisi de verilir: (a) `akis_kontrol` "ilk ön alarm yığınının Delta yazımı bitti" anı; (b) alarm satırına damgalanan `ilk_alarm_zamani` (Delta kopyasından hesaplandı; çıktı `kanit/kirilma-deneyi-tepe-ilk-alarm.txt`). `k2-t1`: (a) 48,5 s · (b) 37,8 s; `k2-t1b`: (a) 49,3 s; `k2-t2`: (a) 43,4 s · (b) 26,3 s; `k2-t3`: (b) **166,1 s** (≈1,4× sınır); ilk koşuda (a) üretilemedi: `akis_kontrol` işi 1 g sürücü belleğinde `java.lang.OutOfMemoryError: Java heap space` ile düştü (log: `k2-t3` kontrol bölümü; bu **analiz işinin** OOM'u, akışın değil: `spark.out` OOM/Traceback sayısı 0, `OOMKilled=false`); ek koşularda 2 g sürücüyle (a) = 155,4 s (`-2`), 156,5 s (`-3`). t2'nin t1'den kısa çıkması yükle ters orantılı görünüyor; olası neden patlamanın 30 s'lik tetik aralığında düştüğü yer (bu **doğrulanmadı**, tek koşu). Yalnızca t3'ün 166,1 s'si yükle birlikte belirgin biçimde ayrışıyor. (b) için `k2-t1b` ölçülmedi.
- **Durum (state) boyutu:** `k2-t1` 1,60 M satır / 70,2 MB (tekilleştirme) ve 1,63 M satır / 91,8 MB (S1); `k2-t2` 5,56 M satır / 78,2 MB ve 5,60 M / 98,3 MB; `k2-t3` 10,99 M satır / 88,8 MB ve 11,03 M / 105,9 MB. Yük 5 dk sürdüğü için watermark (W=11 dk) hiçbir satır düşürmedi (`watermark_dusen` 0): durum, yük süresince **yalnızca büyüdü**; kırılma durum belleğinden değil işlem hızından geldi.
- **Kaynaklar (`docker stats` en yüksek):** Spark CPU %1.033 (t1) · %1.350 (t1b) · %1.301 (t2) · **%1.462 (t3)** (16 çekirdek = %1.600), Spark bellek 3.455 / 4.409 / 4.134 / 4.098 MiB (kapsayıcı sınırı 7,637 GiB); Kafka CPU en çok %188 / %233 / %230 / %268, Kafka bellek 761 / 745 / 718 / 920 MiB; S3 CPU %126 / %211 / %168 / %179; `araclar` (üreticiler) %47 / %67 / %263 / %438. OOMKilled **false**, sorgu ölümü **0** her koşuda.

**Kırılma ölçütlerinin değerlendirmesi.**

| ölçüt | t1 / t1b (5,3–7,4 bin/s) | t2 (18,5 bin/s) | t3 (36,7 bin/s) |
|---|---|---|---|
| (i) ort. yığın süresi > 30 s | hayır (16,4–18,6 s) | **S2: evet (32,38 s)**; S1 29,64 s sınırda | **evet** (S1 73,21 · S2 80,23 s) |
| (ii) lag ≥ 5 yığında kesintisiz artıyor | hayır (lag 0) | hayır (lag 0) | **hayır, resmî ölçüt sağlanmadı**: lag 4 yığın boyunca arttı (0 → 897.257 → 2.163.661 → 3.359.768 → 3.993.910), yük bitince 2.553.920 → 1.113.926 → 0 |
| (iii) OOM / sorgu ölümü | hayır | hayır | hayır (akış tarafında) |
| (iv) alarm gecikmesi > 120 s | hayır | hayır (gecikme üst sınırı 73,5 s) | **evet** (gecikme üst sınırı 151,3 s; ilk ön alarm 166,1 s) |

**İlk kırılan kademe.** Senaryo ortalaması (5,3–7,4 bin/s) sağlam: yığın süreleri tetiğin (30 s) çok altında, lag 0. **≈18,5 bin/s'de sınırda**: yalnızca S2'nin ortalama yığın süresi 30 s'yi aşıyor (32,38 s), lag birikmiyor ve alarm sınırın içinde (73,5 s); bunu tek koşu ve tek ölçütle "kırıldı" demek yerine "kırılmanın eşiği" olarak okuyorum. **≈36,7–41,6 bin/s'de kesin kırılma** (3 koşu): yığın süreleri tetiğin 2,4–2,7 katı, lag ≈4–5 M offset, alarm sınırı aşıldı, 120 s'lik boşaltma yetmedi.

**İlk tıkanan bileşen: Spark işlem hızı (tek `local[*]` süreci, CPU).** Gerekçe: (1) `k2-t3`'te yığın süresinin ortalama 51,41 s'si 50,54 s `addBatch`'te geçti (≈%98); okuma, planlama ve commit payı ihmal edilebilir; (2) Spark kapsayıcısı CPU'da ilk dayanan: %1.462 / %1.600; Kafka (%268), S3 (%179) ve bellek (4,1 GiB / 7,6 GiB) tavandan uzak; (3) lag yalnızca Spark'ın tükettiği hızın (≈19 bin satır/s `processedRowsPerSecond`, S1) altında kalan girişten oluştu; (4) durum belleği (≈106 MB) ve disk değil. Sınırlı kanıt: üreticiler aynı CPU'yu paylaştı (t3'te `araclar` %438), bu da Spark'ın CPU payını azaltmış olabilir; bu nedenle "Spark tıkanır" sonucu doğru, ama tıkanma **eşiği** ayrı makinelerle farklı çıkar. **Üç sorgu aynı konuyu ayrı ayrı okuyor** (her biri tüm akışı yeniden okuyor ve tekilleştiriyor); t3'te üçünün de yığın süresi tetiği aştı (S1 73,2 · S2 80,2 · olaylar 31,6 s), yani darboğaz tek sorguya değil toplam işe bağlı.

**Tetikleyen.** Giriş hızının Spark'ın sürdürülebilir işlem hızını (≈18–19 bin satır/s, `processedRowsPerSecond` 19.156–19.433) aşması: t2 sınırda, t3'te giriş (36.675/s) bu hızın yaklaşık 1,9 katı.

**Gerçek üretimde.** (1) `local[*]` yerine ayrı yürütücüleri olan bir kümede çalıştırmak; çekirdek ve Kafka bölüm sayısını tepe hızına göre boyutlandırmak (tepe 8× için kapasite, ortalama için değil); (2) üç sorgu aynı Kafka konusunu üç kez okuyup tekilleştirdiğinden tek okuma + `foreachBatch` ya da ortak tekilleştirilmiş ara tabloyla işi azaltmak; (3) üreticileri ayrı makinelere almak; (4) "yığın süresi > tetik" ve "Kafka lag > eşik" alarmları, lag büyüyünce otomatik ölçekleme; (5) `maxOffsetsPerTrigger` ve tetik süresini kapasiteye göre ayarlamak (yığın boyutu sınırı lag'i yığın başına sınırlıyor, tüketimi hızlandırmıyor); (6) durum belleği için W ile hız çarpımından bütçe (ölçülen: t3'te ≈106 MB / 11 M satır, 5 dk yükte).

**Sınırlar.** `k2-t1b` ve `k2-t3` üç koşu, `k2-t1` ve `k2-t2` hâlâ tek koşu; üreticiler Spark/Kafka/S3 ile CPU paylaştı; hedef hızlara (6.000 / 24.000 / 48.000) ulaşılamadı (gerçekleşen hızlar tabloda); `k2-t3`, `k2-t2`'den önce koştu (sıra etkisi olabilir: Kafka günlüğü ve S3 yük görmüştü); ekran görüntüsü (`kirilma-deneyi-*.png`) kaydedilmedi, kanıt log/csv dosyalarıdır; **ölçülmedi:** 48.000/s kademesi, ayrı üretici makineleri; minPartitions için yalnız tek yük düzeyi (6 × 11.000) ve tek tekrar çifti denendi. Ek koşularda ES, Kibana ve Mongo kapalıydı. Ek koşular ilk koşulardan bir gün sonra, aynı makinede yapıldı.

## Ölçmediğim ama önceki ölçümlere dayanan kırılma noktaları

Bu başlıktaki maddeler bu oturumda yeniden ölçülmedi; kaynak dosyadaki sayılara dayanır.

| nokta | dayandığı ölçüm | beklenen belirti | ne yaparız |
|---|---|---|---|
| Üretici teslim doğrulaması yok | P3 (`rapor/kisi2_z8_kafka_notlar.md`): `uretici.py`'de teslim geri çağrısı yok; K1b ile kısmen ölçüldü | Kafka kısmen erişilemezse ya da tampon dolarsa olay sessizce düşer | `on_delivery` ve `flush()` dönüşü denetimi (K1b) |
| Geri çekilen ön alarm oranı yüksek | P5 (`kanit/watermark-deneyi.csv`, `kanit/akis-on-kesin-alarm.log`): W=11 gerçek eşikte geri çekilme %42,2–44,8 (kart), %31,2–32,0 (0,30); test eşiği 0,06'da %14,8 | Pano/alarm kanalında "yanlış alarm" gibi görünür; operatör güveni düşer | ön alarmı panoda ayrı göster, yalnızca kesin alarmda bildirim gönder |
| Sıcak bölüm | P3: 16 bölümde en dolu / ortalama bölüm 5,238× (3 bölümde 1,526×) | en yoğun IP'nin bölümü tek göreve düşer, yığın süresini o görev belirler | `ip+yol` anahtarı ya da tuzlama; K2'de minPartitions 0 ↔ 32 karşılaştırması ölçüldü ve 6 × 11.000 yükünde fark göstermedi (yukarıdaki tablo) |
| Tek broker, RF=1 | P3 (`kanit/kafka-topic.txt`: `ReplicationFactor: 1`) | disk ya da düğüm kaybında veri kaybı; K1'de erişilebilirlik kaybı gözlendi | ≥3 broker, RF=3, `min.insync.replicas=2` |
