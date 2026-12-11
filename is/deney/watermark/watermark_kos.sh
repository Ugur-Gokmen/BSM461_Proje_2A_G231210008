#!/bin/bash
# P5 B: watermark deneyi orkestratörü (git dışı). Git Bash'ten, oturumdan bağımsız:
#   nohup bash is/deney/watermark/watermark_kos.sh > deney_cikti/watermark/kos.log 2>&1 < /dev/null &
# Duman koşusu (kısa, kanit/'a yazmaz; etiket her seferinde YENİ olmalı: silinmiş S3 öneki yeniden kullanılırsa Delta tablosu açılmaz, DELTA_TABLE_NOT_FOUND):  DUMAN_ETIKET=duman2 MOD=duman bash is/deney/watermark/watermark_kos.sh
# A doğrulama koşusu (18 dk, esik 0.06):  MOD=dogrulama bash is/deney/watermark/watermark_kos.sh
# Durum dosyası: deney_cikti/watermark/durum.txt (son satır = son durum). Hata olursa betik durur ve nedeni oraya yazar.
cd "$(dirname "${BASH_SOURCE[0]:-$0}")/../../.." || exit 1
KANIT_CIKTI="${KANIT_CIKTI:-deney_cikti/kanit}"; mkdir -p "$KANIT_CIKTI"
export MSYS_NO_PATHCONV=1
W=deney_cikti/watermark
DURUM=$W/durum.txt
SPARK="docker compose exec -T -e PYTHONIOENCODING=utf-8 spark"
ARAC="docker compose exec -T araclar"
KAFKA_OFS="docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic web-loglari"
URETICI="python araclar/uretici.py --grup G231210008 --sablon log"
YARD="python is/deney/watermark/yardimci.py"
mkdir -p $W

simdi() { date -u +%Y-%m-%dT%H:%M:%SZ; }
dur() { echo "$(simdi) $*" | tee -a $DURUM; }
hata() { dur "HATA ${E:-?}: $*"; exit 1; }
# IPv4 son okteti 0'a çekilir (Spark uyarılarındaki konteyner adresleri dahil): KVKK
maske() { sed -E 's/\b([0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3})\.[0-9]{1,3}\b/\1.0/g'; }
ofset_json() {
  $KAFKA_OFS 2>/dev/null | grep '^web-loglari:' | awk -F: 'BEGIN{printf "{\"web-loglari\":{"} {printf "%s\"%s\":%s", (NR>1?",":""), $2, $3} END{printf "}}"}'
}
ofset_toplam() { echo "$1" | grep -oE '"[0-9]+":[0-9]+' | awk -F: '{s+=$2} END{print s}'; }
uretici_toplam() { grep 'toplam' "$1" | tail -1 | tr -dc '0-9'; }
bekle_until() { # epoch hedefe kadar uyu
  local hedef=$1
  while [ "$(date +%s)" -lt "$hedef" ]; do sleep 0.5; done
}

kos() {
  E=$1; Wdk=$2; GEC=$3
  local D=$W/$E
  if [ -f "$D/tamam" ]; then dur "ATLA $E (tamam)"; return 0; fi
  local GECBAYRAK="" GECYAZI="0.15"
  if [ -n "$GEC" ]; then GECBAYRAK="--gec-orani $GEC"; GECYAZI=$GEC; fi
  local ANA_HIZ=200 ANA_SURE=300 KUYRUK_HIZ=10 HIZALA=510 ESIKBAYRAK="" KUYRUK_VAR=1
  local LOGF=${KANIT_CIKTI:-deney_cikti/kanit}/watermark-deneyi.log CSVF=${KANIT_CIKTI:-deney_cikti/kanit}/watermark-deneyi.csv
  case "$MOD" in
    duman) ANA_HIZ=50; ANA_SURE=120; ESIKBAYRAK="--esik 0.06"; LOGF=$D/log.txt; CSVF=$D/satir.csv ;;
    dogrulama) ANA_SURE=1080; HIZALA=540; ESIKBAYRAK="--esik 0.06"; KUYRUK_VAR=0
               LOGF=${KANIT_CIKTI:-deney_cikti/kanit}/akis-on-kesin-alarm.log; CSVF=$D/satir.csv ;;
  esac
  dur "BASLA $E W=$Wdk dk geç_oranı=$GECYAZI"

  # 0) yarım kalmış koşu kalıntısı
  $SPARK pkill -f akis_iskelet >/dev/null 2>&1; sleep 2
  $ARAC $YARD temizle "$E" >/dev/null 2>&1 || hata "S3 temizliği başarısız"
  rm -rf "$D"; mkdir -p "$D"

  # 1) akışı başlat (kapsayıcıda ayrık), üç sorgunun ilk yığınını bekle (latest offset'ler sabitlenir)
  docker compose exec -T -d -e PYTHONIOENCODING=utf-8 spark bash -c "exec spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi $E --watermark-dk $Wdk $ESIKBAYRAK --ilerleme-dosya deney_cikti/watermark/$E/ilerleme.jsonl > deney_cikti/watermark/$E/spark.out 2>&1" \
    || hata "akış işi başlatılamadı"
  local i ok=0
  for i in $(seq 1 60); do
    sleep 5
    if grep -qE "Traceback|OutOfMemoryError" "$D/spark.out" 2>/dev/null; then hata "akış işi açılışta hata verdi (bkz. $D/spark.out)"; fi
    if $ARAC $YARD ilk-yigin /kit/$D/ilerleme.jsonl >/dev/null 2>&1; then ok=1; break; fi
  done
  [ $ok = 1 ] || hata "ilk yığınlar 300 s içinde gelmedi"
  dur "$E: akış başladı (üç sorgu batch 0)"

  # 2) bir sonraki :X8:30 (UTC); duman kipinde hemen
  local simdi_s hedef
  simdi_s=$(date +%s)
  if [ "$MOD" = "duman" ]; then hedef=$((simdi_s + 12)); else
    hedef=$(( simdi_s - ((simdi_s - HIZALA) % 600) + 600 ))
    [ $((hedef - simdi_s)) -lt 25 ] && hedef=$((hedef + 600))
  fi
  dur "$E: ana üretim $(date -u -d @$hedef +%H:%M:%S) UTC'de başlayacak (bekleme $((hedef - simdi_s)) s)"
  bekle_until $((hedef - 8))

  # 3) başlangıç offset'leri, ana üretici
  local BAS BIT
  BAS=$(ofset_json)
  [ "$(echo "$BAS" | grep -o '"[0-9]*":' | wc -l)" = "16" ] || hata "başlangıç offset'i 16 bölüm değil: $BAS"
  echo "$BAS" > "$D/bas.json"
  bekle_until "$hedef"
  local ANA_BAS ANA_BIT
  ANA_BAS=$(simdi)
  $ARAC $URETICI --hiz $ANA_HIZ --sure $ANA_SURE $GECBAYRAK > "$D/uretici-ana.txt" 2>&1 || hata "ana üretici hata verdi"
  ANA_BIT=$(simdi)
  local GOND_ANA
  GOND_ANA=$(uretici_toplam "$D/uretici-ana.txt")
  [ -n "$GOND_ANA" ] || hata "ana üretici toplamı okunamadı"
  dur "$E: ana üretim bitti ($ANA_BAS – $ANA_BIT), gönderilen $GOND_ANA"

  # 4) kuyruk: düşük hızda, watermark'ın patlama pencerelerini geçmesine yetecek süre
  local X0=$((hedef + 90)) bitis_t kalan
  if [ "$MOD" = "duman" ]; then bitis_t=$(( $(date +%s) + 170 )); else bitis_t=$((X0 + 300 + Wdk * 60 + 90)); fi
  kalan=$((bitis_t - $(date +%s) - 3))
  local GOND_KUYRUK=0
  if [ $KUYRUK_VAR = 1 ] && [ $kalan -gt 5 ]; then
    $ARAC $URETICI --hiz $KUYRUK_HIZ --sure $kalan $GECBAYRAK > "$D/uretici-kuyruk.txt" 2>&1 || hata "kuyruk üreticisi hata verdi"
    GOND_KUYRUK=$(uretici_toplam "$D/uretici-kuyruk.txt")
    [ -n "$GOND_KUYRUK" ] || hata "kuyruk üreticisi toplamı okunamadı"
  fi
  dur "$E: kuyruk bitti, gönderilen $GOND_KUYRUK"

  # 5) bitiş offset'leri; üç sorgu da oraya ulaşana dek bekle, +75 s (≥ 2 tetik), akışı durdur
  BIT=$(ofset_json)
  [ "$(echo "$BIT" | grep -o '"[0-9]*":' | wc -l)" = "16" ] || hata "bitiş offset'i 16 bölüm değil: $BIT"
  echo "$BIT" > "$D/bit.json"
  ok=0
  for i in $(seq 1 120); do
    if $ARAC $YARD ofset-ulasti /kit/$D/ilerleme.jsonl "$BIT" > "$D/ulasti.txt" 2>&1; then ok=1; break; fi
    sleep 5
  done
  [ $ok = 1 ] || hata "sorgular bitiş offset'ine 600 s içinde ulaşmadı: $(cat "$D/ulasti.txt")"
  dur "$E: sorgular bitiş offset'ine ulaştı; 75 s bekleniyor (kesinleştirme yığınları)"
  sleep 75
  $ARAC $YARD bitenler /kit/$D/ilerleme.jsonl > "$D/bitenler.txt" 2>&1 || hata "bir sorgu beklenmedik şekilde sonlandı: $(cat "$D/bitenler.txt")"
  grep -qE "Traceback|OutOfMemoryError" "$D/spark.out" && hata "spark.out içinde Traceback/OOM"
  [ "$(docker inspect bsm461-spark --format '{{.State.OOMKilled}}')" = "false" ] || hata "spark konteyneri OOMKilled"
  $SPARK pkill -f akis_iskelet >/dev/null 2>&1
  for i in $(seq 1 30); do $SPARK pgrep -f akis_iskelet >/dev/null 2>&1 || break; sleep 2; done
  dur "$E: akış durduruldu"

  # 6) referans + kontrol
  cat > "$D/meta.env" <<EOF
ETIKET=$E
W=$Wdk
GEC=$GECYAZI
GOND_ANA=$GOND_ANA
GOND_KUYRUK=$GOND_KUYRUK
ANA_BAS=$ANA_BAS
ANA_BIT=$ANA_BIT
EOF
  local GOND=$((GOND_ANA + GOND_KUYRUK))
  {
    echo
    echo "== $E · W=$Wdk dk · geç oranı=$GECYAZI · gönderilen=$GOND (ana $GOND_ANA + kuyruk $GOND_KUYRUK)"
    echo "ana üretim (UTC): $ANA_BAS – $ANA_BIT · ana üretici: $URETICI --hiz $ANA_HIZ --sure $ANA_SURE $GECBAYRAK"
    echo "kuyruk: $URETICI --hiz $KUYRUK_HIZ --sure $kalan $GECBAYRAK"
    echo "akış: spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi $E --watermark-dk $Wdk $ESIKBAYRAK --ilerleme-dosya deney_cikti/watermark/$E/ilerleme.jsonl"
    echo "başlangıç offset'leri: $(cat "$D/bas.json")"
    echo "bitiş offset'leri:     $(cat "$D/bit.json")"
    echo "toplam offset farkı: $(( $(ofset_toplam "$(cat "$D/bit.json")") - $(ofset_toplam "$(cat "$D/bas.json")") ))"
    echo
    echo "-- referans: spark-submit is/akis_referans.py --deney-etiketi $E --baslangic-offset @bas.json --bitis-offset @bit.json --gonderildi $GOND"
    $SPARK bash -c "set -o pipefail; spark-submit is/akis_referans.py --deney-etiketi $E --baslangic-offset @deney_cikti/watermark/$E/bas.json --bitis-offset @deney_cikti/watermark/$E/bit.json --gonderildi $GOND --json deney_cikti/watermark/$E/referans.json 2>&1 | cat"
    echo
    echo "-- kontrol: spark-submit is/akis_kontrol.py --deney-etiketi $E --ana-bas $ANA_BAS --ana-bit $ANA_BIT"
    $SPARK bash -c "set -o pipefail; spark-submit is/akis_kontrol.py --deney-etiketi $E --ilerleme-dosya deney_cikti/watermark/$E/ilerleme.jsonl --ana-bas $ANA_BAS --ana-bit $ANA_BIT --json deney_cikti/watermark/$E/kontrol.json 2>&1 | cat"
  } 2>&1 | maske >> "$LOGF"
  [ -f "$D/referans.json" ] && [ -f "$D/kontrol.json" ] || hata "referans/kontrol JSON'u oluşmadı (bkz. $LOGF)"
  # uyum kontrolleri: offset farkı okunan mesaja, farklı ham mesaj gönderilene eşit olmalı
  grep -q '"uyum_offset": true' "$D/referans.json" || hata "okunan_mesaj != offset_farki"
  grep -q '"uyum_gonderildi": true' "$D/referans.json" || hata "farkli_ham_mesaj != gönderilen (üretici toplamı)"
  $ARAC $YARD csv-yaz /kit/$D/meta.env /kit/$D/referans.json /kit/$D/kontrol.json "/kit/$CSVF" || hata "csv satırı yazılamadı"
  touch "$D/tamam"
  if [ -z "$MOD" ]; then
    :
  fi
  dur "TAMAM $E"
}

case "$MOD" in
  duman) kos ${DUMAN_ETIKET:-duman} 2 ""; exit 0 ;;
  dogrulama) kos dogrulama 11 ""; exit 0 ;;
esac

# SIRA ortam değişkeniyle değiştirilebilir (ek ölçümler: SIRA="W2-kart-2:2: W2-g30-2:2:0.30 ...")
SIRA=${SIRA:-"W11-kart-1:11: W11-g30-1:11:0.30 W11-kart-2:11: W11-g30-2:11:0.30 W11-kart-3:11: W11-g30-3:11:0.30 W2-kart-1:2: W2-g30-1:2:0.30"}
dur "KOSU BASLADI (pid $$)"
for kayit in $SIRA; do
  IFS=: read -r e w g <<< "$kayit"
  kos "$e" "$w" "$g"
done
dur "TUM KOSULAR TAMAM"
