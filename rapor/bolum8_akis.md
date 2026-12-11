# Bölüm 8 — Akış işleme hattı: Kafka, Spark ve servis katmanına aktarım (Z8)

Grup G231210008, Şablon 1 (web sunucu logu). Senaryo kartı (`kanit/senaryo.txt`): ortalama 6.000 olay/s, tepe 8× = 48.000 olay/s, uyarı en geç 120 s, olayların %15'i en fazla 10 dk geç, kayıp sınırı 0. **Ölçümlerin tamamı tek makinede ve çoğunlukla 200 olay/s ile alındı; 6.000 ve 48.000 olay/s için süre sayısı vermiyoruz** (tepe yük Bölüm 11'de). Saatler UTC.

## 8.1 Kafka konusu ve üretici ayarları

Konu `web-loglari`, mesaj anahtarı `ip`, olay boyutu ortalama 178,509 bayt. Bir bölümün kapasitesini ölçtük: üretici 243.091 kayıt/s, tüketici 732.594 kayıt/s (`kanit/kafka-olcum.log`). Hızdan hesaplanan bölüm sayısı 1'dir, ama Spark 16 çekirdekle çalıştığı için **16 bölüm** seçtik (gerekçe paralellik; kopya 1). Bedeli: en yoğun IP bölünmediğinden 16 bölümde en dolu ÷ ortalama 5,238 çıktı (3 bölümde 1,526); en sıcak bölüm mesajların yaklaşık %33'ünü alıyor. Bölüm sayısı sonradan artırılırsa anahtar → bölüm eşlemesi değişir ve sıra garantisi geçişte bozulur.

Tablo 8.1 — `acks` ve idempotentlik (1 bölüm, 3 tur ortalaması)

| ayar | azami hız (kayıt/s) | azami hızda p99 | 6.000/s'de p99 |
|---|---|---|---|
| `acks=all`, idempotent (seçilen) | 243.091 | 626,67 ms | 18,67 ms |
| `acks=1`, idempotent değil | 267.241 | 548,67 ms | 17,67 ms |
| `acks=all`, idempotent değil | 238.708 | 680,33 ms | 17,00 ms |

Kaynak: `kanit/kafka-olcum.log`. Kayıp sınırı 0 olduğu için `acks=all` + idempotent seçtik; bedel azami hızda yaklaşık %9 düşük hız ve 78 ms yüksek p99, senaryo ortalamasında fark yok. Kopya 1 olduğundan `acks=all` yalnızca liderin onayını bekler; üretimde RF=3 ve `min.insync.replicas=2` gerekir (ölçülmedi). Tek üretici süreci 48.000 olay/s hedefine ulaşamadı (25.370 olay/s ölçüldü). Üretici teslim geri çağrısı kullanmadığı için "gönderildi" sayısı teslim kanıtı değildir (Bölüm 11, K1b).

## 8.2 İki akış sorusu, pencere ve watermark

Tablo 8.2 — Akış soruları

| | S1 — 5xx alarmı | S2 — en yavaş yollar |
|---|---|---|
| pencere | kayan 5 dk, 1 dk adım | sabit 5 dk |
| gruplama | yol | yol |
| koşul | `istek ≥ 30` ve 5xx oranı > 0,166667 | `istek ≥ 30`, p95'e göre ilk 10 |

S1'de kayan pencere seçtik: sabit pencerede sınıra denk gelen patlama ikiye bölünür; bedeli her olayın 5 pencereye girmesidir. S2'de sabit pencere seçtik: sıralama "son 5 dakikanın tablosu"dur. Eşik 0,166667, patlama saatleri dışındaki pencerelerin 5xx oranının p99'udur (n = 141.421 pencere; `kanit/akis-esik-hesabi.log`). Olay saatini hariç tutmasaydık p99 0,50 çıkacaktı.

**Ana çelişki: kayıp 0 + 10 dk geç veri ↔ 120 s uyarı.** Üç alternatif düşündük. (1) `append` modu + kısa watermark: geç olayları atar, kayıp 0 çiğnenir. (2) `append` + 11 dk watermark: sonuç pencere bittikten 11 dk sonra çıkar, 120 s çiğnenir. (3) **`update` modu + watermark 11 dk + tetik 30 s (seçilen):** sonuç her yığında yazılır, geç olay aynı satırı günceller, watermark pencere sonunu geçince sonuç sabitlenir. Ödün: erken sonuç geçicidir. Watermark 11 dk = kartın 10 dk'sı + 1 dk pay. Tetik 30 s: en kötü gecikme ≈ tetik + yığın süresi, 120 s sınırında yığına 90 s pay kalır.

Tekilleştirme için olay kimliği (8 alanın SHA-256 özeti) ve `dropDuplicatesWithinWatermark` kullandık. Kimlik ham IP içerdiğinden hiçbir çıktıya yazılmaz (KVKK: /24 maske bilinirse 256 denemeyle IP geri bulunur); olay akışında yalnızca `ip_maskeli` vardır.

## 8.3 Watermark deneyi: kayıp ↔ kesin sonuç gecikmesi

Her koşu kendi tablolarıyla başladı; 5 dk'lık ana üretimin ardından düşük hızlı kuyruk watermark'ı ilerletti. Yer gerçeği, aynı Kafka offset aralığının akıştan bağımsız okunmasıdır.

Tablo 8.3 — Watermark (W) deneyi, 200 olay/s

| W | geç oranı | koşu | kaçan olay | ilk ön alarm | kesinleşme |
|---|---|---|---|---|---|
| 11 dk | 0,15 (kart) | 3 tekrar | 0 (%0) | 36,7–39,3 s | 728,5–729,3 s |
| 11 dk | 0,30 | 3 tekrar | 0 (%0) | 38,8–40,4 s | 728,0–728,8 s |
| 2 dk | 0,15 | 3 tekrar | 5.908–5.911 (%9,405–9,412) | 38,5–41,8 s | 187,7–189,1 s |
| 2 dk | 0,30 | 3 tekrar | 11.676–11.693 (%18,589–18,613) | 38,4–41,5 s | 188,1–188,8 s |

Kaynak: `kanit/watermark-deneyi.csv`.

Bulgular: W=11 dk ile 200 olay/s'de kayıp 0; W=2 dk'da kayıp var ve geç oranıyla orantılı. Kesin sonuç gecikmesi yaklaşık W + 68–69 s'dir (hesap), yani **kesin sonuç 120 s'lik uyarı süresine W=11'de de W=2'de de yetişmez**. 120 s'de kesinleşme için W ≈ 51–52 s'den küçük olmalıdır ve bu aralık ölçülmedi. Bu yüzden ön ve kesin alarmı ayırdık: **ön alarm W'ye bağlı değildir** (ilk ön alarm 36,7–41,8 s, sınırın içinde), kesin sonuç sonradan gelir. Ölçülen kayıp, hesaptaki beklentinin yaklaşık 0,74 katıdır; fark açıklanmadı.

## 8.4 Ön alarmın güvenilirliği: küçük patlama ↔ gerçek büyük kesinti

Ön alarmlar update modunun geçici sonuçlarıdır; kesinleşince `kesin` ya da `geri_cekildi` olurlar. Geri çekilme oranı = geri çekilen ÷ (kesin + geri çekilen).

Tablo 8.4 — Ön alarmların geri çekilme oranı

| koşul | ön alarm | geri çekilen | oran |
|---|---|---|---|
| küçük patlamalar, geç oranı 0,15 (3 tekrar) | 98–104 | 38–43 | %42,2–44,8 |
| küçük patlamalar, geç oranı 0,30 (3 tekrar) | 86–88 | 24 | %31,2–32,0 |
| **gerçek büyük kesinti** (15 dk, 5xx %80; tek koşu) | 7.540 | 84 | **%1,1** (hesap: 84 ÷ 7.540) |

Kaynak: ilk iki satır `kanit/watermark-deneyi.log`; üçüncü satır `kanit/akis-buyuk-patlama.log`.

Yorum: küçük patlamalarda (her 10 dk'nın ilk dakikası) eşik yalnızca patlama dakikası gelmişken aşılır, pencere dolunca oran düşer; ön alarmların %31–45'i geri çekilir ve pano "ön" etiketiyle ayırmalıdır. Gerçek büyük kesintide oran %1,1'e iner: kesinti pencereyi baştan sona doldurur. Geri çekilmelerin 83'ü patlamanın son dakikasındaki tek pencerededir. Büyük kesintide ilk ön alarm patlamadan 35,5 s sonra damgalandı, Delta yazımı 42,4 s sonra bitti (tek koşu, 200 olay/s). Sınır: gerçek kesinti tek koşu; 6.000/48.000 olay/s'de denenmedi.

## 8.5 Yeniden başlatma ve teslim garantisi

Üretici çalışırken iş durduruldu ya da öldürüldü, yaklaşık 2 dk sonra aynı checkpoint ile yeniden başlatıldı.

Tablo 8.5 — Yeniden başlatma deneyi (200 olay/s)

| koşu | arıza | kayıp | tekrar | garanti |
|---|---|---|---|---|
| R1 (3 tekrar) | SIGTERM | 0 | 0 | tam bir kez |
| R2 (3 tekrar) | `kill -9`, MERGE sonrası | 0 | 0 | tam bir kez |
| R3 (3 tekrar) | boş checkpoint | 29.135–29.951 | 0 | en fazla bir kez |
| R4 (3 tekrar) | düz ekleme, `kill -9` | 0 | 5.985–5.990 | en az bir kez |
| R5 (3 tekrar) | `kill -9`, dosya yazarken | 0 | 0 | tam bir kez |

Kaynak: `kanit/restart-deneyi.csv`, `kanit/restart-deneyi.log`. Ortalama toparlanma: R1 31,4 s, R2 41,5 s, R4 35,3 s, R5 46,7 s (R3'te toparlanma süresi ölçülmedi: boş checkpoint ile geri alınacak durum yoktu).

Hattımız, Kafka'ya yazılmış olaydan çıktıya kadar, sınanan arızalarda (süreç durdurma ve öldürme) **tam bir kez etkisi** verir. Mekanizma: offset ve durum checkpoint'te; S1/S2 yazımı idempotent (Delta `MERGE`, `replaceWhere`); olay çıktısı dosya sink'inin `_spark_metadata` günlüğüyle. R4, checkpoint'in tek başına yetmediğini gösterdi: idempotent olmayan yazma üç koşuda 5.985–5.990 tekrar üretti. R5'te öldürülen yazma her koşuda 7 yetim dosya bıraktı; klasör günlük atlanarak okunursa 5.198–5.232 fazladan satır görünür. R3'te kayıp 29.135–29.951 olay (ort. 29.541). Sınanmayanlar: yüksek hız, broker/S3/makine arızası.

## 8.6 Servis ve arama katmanına aktarım (ES ve MongoDB)

Akış S3'e (Delta ve Parquet) yazar; ayrı bir yükleyici süreci (`is/akis_es_mongo_yukleyici.py`) 15 s aralıkla ES ve MongoDB'ye taşır. **Neden Spark içinden değil:** Spark'a ES/Mongo bağlayıcı paketi kurmadık, akış işine dokunmadık, S3 çıktısı tek doğruluk kaynağı kaldı. Bedeli: ek süreç ve ek gecikme.

Tablo 8.6 — Aktarım doğrulaması (etiket `p7`, tek koşu, 200 olay/s)

| kaynak | satır | ES | MongoDB | fark |
|---|---|---|---|---|
| olaylar (Parquet) | 103.511 | 103.511 | — | 0 |
| alarm (Delta) | 23.873 | 23.873 | 23.873 | 0 |
| yavaş yol (Delta) | 60 | 60 | 6 belge (pencere başına 1) | 0 |

Kaynak: `kanit/es-mongo-entegrasyon.log`. Zincir: Kafka 103.939 mesaj = kirli 229 + tekrar 199 + tekil 103.511. Yazımlar sözleşmedeki `_id` ile yapıldığından yükleme tekrarlanabilir: `--tam` iki kez koşuldu, sayılar değişmedi (tam yükleme 23,36 s ve 22,58 s). ES'te `ip` ya da `olay_kimligi` alanı olan belge 0. **Ek gecikme** (tek koşu): ön alarm, yığının MERGE bitişinden ES'te görünmeye ortalama 10,03 s (en çok 12,16 s); olay, Kafka zamanından ES'e ortalama 27,05 s (p95 44,03 s). Beş servis birlikte en çok 5.690,2 MiB bellek kullandı (Docker sınırı 7.820,3 MiB).

## 8.7 Sınırlar

Tüm sayılar tek makine, tek broker (kopya 1) ve 200 olay/s içindir. 6.000 ve 48.000 olay/s'de kayıp, yığın süresi ve tekilleştirme durumu bu bölümde ölçülmedi; tepe yük kırılması Bölüm 11'dedir (tek üretici düzeneğiyle 48.000 olay/s'ye ulaşılamadı). W için 2 ile 11 dk arası ve 51 s altı değerler ölçülmedi; `minPartitions` etkisi yalnızca tepe yük koşusunda sınandı ve fark göstermedi (Bölüm 11). Ek ayrıntılar (retention, küçük dosya, bellek, W=2 durum boyutları): `rapor/ek_kisi2.md`.
