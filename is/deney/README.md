# Kişi 2 deney betikleri (Z8 ve Z11)

Bu klasördeki betikler `kanit/` altındaki akış deneylerini yeniden üretmek içindir. Hepsi **Git Bash** (ya da WSL) ister ve repo kökünden ya da herhangi bir yerden çalıştırılabilir (betik kendi konumundan repo köküne geçer). Çıktılar `deney_cikti/` altına (git'e girmez) yazılır; **`kanit/` altındaki özgün kanıt dosyalarının üzerine yazılmaz**: sonuç günlükleri ve CSV'ler varsayılan olarak `deney_cikti/kanit/` içine gider. Başka bir klasör için `KANIT_CIKTI=...` ortam değişkenini verin.

Önkoşul: `docker compose up -d` ile kafka, s3, spark ve araclar ayakta; `web-loglari` konusu 16 bölümlü; S3 kovaları (`ham`, `islenmis`, `tablolar`) var. ES/Mongo deneyi (`p7`) için ayrıca `docker compose --profile arama --profile pano --profile servis up -d` ve `araclar/` `kur_es_mongo.py`.

| betik | ne yeniden üretir | süre (kabaca) | komut |
|---|---|---|---|
| `watermark/watermark_kos.sh` | P5: watermark deneyi (W=11 ve W=2, geç oranı 0,15 ve 0,30) ve `MOD=dogrulama` ile ön/kesin alarm doğrulaması | sekiz koşu, saatler | `nohup bash is/deney/watermark/watermark_kos.sh > deney_cikti/watermark/kos.log 2>&1 < /dev/null &` (kısa deneme: `MOD=duman`) |
| `restart/restart_kos.sh` | P6: yeniden başlatma deneyi (R1–R5) | saatler | `nohup bash is/deney/restart/restart_kos.sh > deney_cikti/restart/kos.log 2>&1 < /dev/null &` (kısa deneme: `MOD=duman`) |
| `p7/p7_kos.sh` | P7: akış + ES/Mongo yükleyici uçtan uca, `MOD=ana` / `MOD=gecikme` / `MOD=duman`; `p7/olcum.sh` tam yükleme ve gecikme ölçümü | 10–25 dk | `MOD=duman bash is/deney/p7/p7_kos.sh` |
| `buyuk_patlama/kos.sh` | P4b: büyük 5xx patlaması üretimi (200 olay/s, ardından 10 olay/s kuyruk). Akışı ayrıca başlatın; ilk argüman 200 olay/s bitiş saati (UTC) | patlama saatine bağlı | `bash is/deney/buyuk_patlama/kos.sh "2026-12-12 17:30:00"` |
| `p8/kafka_kos.sh` | Z11 K1, K1b: Kafka durdurma, kapalı Kafka'ya üretici | ≈25 dk | `nohup bash is/deney/p8/kafka_kos.sh > deney_cikti/p8/kafka-kos.log 2>&1 < /dev/null &` |
| `p8/tepe_kos.sh`, `p8/tepe_t1b.sh` | Z11 K2: tepe yük kademeleri | ≈30 dk | `nohup bash is/deney/p8/tepe_kos.sh > deney_cikti/p8/tepe-kos.log 2>&1 < /dev/null &` |
| `p8/gecveri_kos.sh` | Z11 K3b: geç veri W'yi aşıyor | ≈15 dk | `nohup bash is/deney/p8/gecveri_kos.sh > deney_cikti/p8/gecveri-kos.log 2>&1 < /dev/null &` |

| `ek/ek_kuyruk.sh` | Ek ölçümler (tekrarlar, K3a, minPartitions 0↔32): yukarıdaki betikleri ortam değişkenleriyle sırayla koşar; tamamlananları atlar, 11 Aralık 08:30'dan sonra yeni kalem başlatmaz | ≈8–9 saat | `nohup bash is/deney/ek/ek_kuyruk.sh > deney_cikti/ek/kos.log 2>&1 < /dev/null &` (liste: `DRY=1 bash is/deney/ek/ek_kuyruk.sh`) |
| `ek/ek_ekle.py` | Ek koşuların çıktısını (`deney_cikti/ek/kanit/`) `kanit/` dosyalarına yalnızca ekleme ile aktarır; `olcumler.csv` için tur1–3 + ortalama satırları | saniyeler | `python is/deney/ek/ek_ekle.py --kuru` |

Ek ölçüm ortam değişkenleri: `tepe_kos.sh` için `KADEME_LISTE="etiket:nproc:hiz:tohum_taban:ek_bayrak"` (ek bayrakta boşluk yerine `;`, örn. `--min-bolum;0`) ve `KONTROL_BELLEK=2g`; `gecveri_kos.sh` için `K3_LISTE="etiket:W:gec_orani:gec_en_fazla_dk"` (K3a = `k3a:11:0.5:10`); `kafka_kos.sh` için `MOD=k1-tekrar K1_ETIKETLER="k1-2 k1-3"`; `watermark_kos.sh` ve `restart_kos.sh` için `SIRA`. `MOD=duman` gecveri ve tepe için de vardır (kısa deneme).

Yardımcılar: `watermark/yardimci.py` ve `restart/yardimci.py` (`araclar` kapsayıcısında çalışır: checkpoint ve Delta günlüğü okuma, S3 deney önekini temizleme), `p8/p8yard.py`, `p7/yoklayici.py` (ES'i saniyede bir yoklayıp alarm gecikmesini ölçer), `p7/gecikme.py`, `p7/sayim_kisa.py`, `p7/oldur.py` (`araclar`'da `pkill` olmadığı için süreç öldürür).

Notlar:

- Her deney kendi etiketiyle (`--deney-etiketi`) `s3a://tablolar/akis_deney/<etiket>/` ve `s3a://islenmis/akis_deney/<etiket>/` altına yazar; üretim yolları (`akis_alarm`, `akis/log`, `_checkpoint/log`) etkilenmez. Betikler başlangıçta kendi etiketinin S3 yollarını siler.
- Deneyler tek makine ve 200 olay/s için ayarlıdır; tepe yük betiği (`tepe_kos.sh`) birden çok üretici süreci başlatır ve makinede 16 çekirdek varsayar.
- Betikler **yerel yol-ve-yol-adı düzeltmeleriyle** bu klasöre taşındı; tamamı yeniden koşulmadı. `bash -n` / `py_compile` ile sözdizimi denetlendi; uçtan uca doğrulanan, README'deki kısa akış koşusudur (`kanit/sifirdan-test-kisi2.log`).
