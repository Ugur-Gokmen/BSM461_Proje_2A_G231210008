#!/bin/bash
# P6: yeniden başlatma deneyi orkestratörü (git dışı). Git Bash'ten, oturumdan bağımsız:
#   nohup bash is/deney/restart/restart_kos.sh > deney_cikti/restart/kos.log 2>&1 < /dev/null &
# Duman (kısa R2, R4, R5; kanit/'a yazmaz):  MOD=duman bash is/deney/restart/restart_kos.sh
# Durum: deney_cikti/restart/durum.txt (son satır = son durum). Hata olursa betik durur ve nedeni oraya yazar.
cd "$(dirname "${BASH_SOURCE[0]:-$0}")/../../.." || exit 1
KANIT_CIKTI="${KANIT_CIKTI:-deney_cikti/kanit}"; mkdir -p "$KANIT_CIKTI"
export MSYS_NO_PATHCONV=1
R=deney_cikti/restart
DURUM=$R/durum.txt
SPARK="docker compose exec -T -e PYTHONIOENCODING=utf-8 spark"
ARAC="docker compose exec -T -e PYTHONIOENCODING=utf-8 araclar"
KAFKA_OFS="docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic web-loglari"
URETICI="python araclar/uretici.py --grup G231210008 --sablon log"
YARD="python is/deney/restart/yardimci.py"
LOGF=${KANIT_CIKTI:-deney_cikti/kanit}/restart-deneyi.log
CSVF=${KANIT_CIKTI:-deney_cikti/kanit}/restart-deneyi.csv
mkdir -p $R

simdi() { date -u +%Y-%m-%dT%H:%M:%SZ; }
ksimdi() { $SPARK date -u +%Y-%m-%dT%H:%M:%S.%3NZ | tr -d '\r\n'; }
dur() { echo "$(simdi) $*" | tee -a $DURUM; }
uretici_durdur() { # araclar konteynerinde pkill yok
  [ -n "$PID_U" ] && { kill $PID_U 2>/dev/null; wait $PID_U 2>/dev/null; PID_U=""; }
  $ARAC sh -c 'for p in /proc/[0-9]*; do tr "\0" " " < $p/cmdline 2>/dev/null | grep -q "^python araclar/uretici.py" && kill ${p#/proc/}; done; true'
}
hata() { dur "HATA ${E:-?}: $*"; uretici_durdur; exit 1; }
maske() { sed -E 's/\b([0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3})\.[0-9]{1,3}\b/\1.0/g'; }
ofset_json() {
  $KAFKA_OFS 2>/dev/null | tr -d '\r' | grep '^web-loglari:' | awk -F: 'BEGIN{printf "{\"web-loglari\":{"} {printf "%s\"%s\":%s", (NR>1?",":""), $2, $3} END{printf "}}"}'
}
uretici_toplam() { grep 'toplam' "$1" | tail -1 | tr -dc '0-9'; }
bekle_until() { while [ "$(date +%s)" -lt "$1" ]; do sleep 0.5; done; }
surec_var() { $SPARK pgrep -f 'is/akis_iskele[t].py' >/dev/null 2>&1; }
surec_bekle_yok() { local i; for i in $(seq 1 40); do surec_var || return 0; sleep 2; done; return 1; }
log() { echo "$*" | maske >> "$LOGF"; }

komut_satiri() { # etiket ekbayrak
  echo "spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi $1 --ilerleme-dosya deney_cikti/restart/$E/ilerleme.jsonl $2"
}
baslat() { # etiket ekbayrak çıktı-dosyası
  docker compose exec -T -d -e PYTHONIOENCODING=utf-8 spark bash -c "exec $(komut_satiri "$1" "$2") > deney_cikti/restart/$E/$3 2>&1" \
    || hata "akış işi başlatılamadı"
}
acilis_bekle() { # çıktı-dosyası koşul...
  local out=$1 i; shift
  for i in $(seq 1 72); do
    sleep 5
    grep -qE "Traceback|OutOfMemoryError" "$R/$E/$out" 2>/dev/null && hata "akış işi hata verdi (bkz. $R/$E/$out)"
    $ARAC $YARD "$@" >/dev/null 2>&1 && return 0
  done
  return 1
}

# kos <deney> <tekrar> <etiket> <tür: r1|r2|r3|r4|r5>
kos() {
  local DENEY=$1 TEKRAR=$2 TUR=$4
  E=$3
  local D=$R/$E
  if [ -f "$D/tamam" ]; then dur "ATLA $E (tamam)"; return 0; fi
  local HIZ=200 SURE=480 DUR_AT=150 KESINTI=120 MAXOFF=1440000 EK="" EK2="" MAXYAZ="" DURDURMA="SIGTERM (tetikler arasinda)"
  local E2=$E
  case "$TUR" in
    r2) DURDURMA="kill -9 (merge_bitti sonrasi)" ;;
    r3) E2=$E-sonra ;;
    r4) DURDURMA="kill -9 (olay_yazildi sonrasi)"; EK="--olay-yazimi duz-ekleme --yazma-sonrasi-bekle-sn 15" ;;
    r5) DURDURMA="kill -9 (dosya sink yazarken)"; EK="--olay-bekle-isareti /kit/deney_cikti/restart/$E/bekle --olay-bekle-sn 30" ;;
  esac
  EK2="$EK"
  if [ "$DENEY" = "R1-sinir" ]; then SURE=600; MAXOFF=12000; EK2="$EK --max-offset 12000"; fi
  local LOGF=$LOGF CSVF=$CSVF
  if [ "$MOD" = "duman" ]; then SURE=210; DUR_AT=60; KESINTI=45; LOGF=$D/log.txt; CSVF=$D/satir.csv; fi
  dur "BASLA $E ($DENEY tekrar $TEKRAR, $DURDURMA)"

  # 0) kalıntı
  uretici_durdur
  $SPARK pkill -9 -f 'is/akis_iskele[t].py' >/dev/null 2>&1; surec_bekle_yok || hata "eski akış süreci kapanmadı"
  $ARAC $YARD temizle "$E" >/dev/null 2>&1 || hata "S3 temizliği başarısız"
  [ "$E2" != "$E" ] && { $ARAC $YARD temizle "$E2" >/dev/null 2>&1 || hata "S3 temizliği başarısız"; }
  rm -rf "$D"; mkdir -p "$D"

  # 1) akış, ardından başlangıç offset'i ve üretici
  baslat "$E" "$EK" spark-1.out
  acilis_bekle spark-1.out ilk-yigin /kit/$D/ilerleme.jsonl || hata "ilk yığınlar 360 s içinde gelmedi"
  local BAS BIT BAS_RESTART T0
  BAS=$(ofset_json)
  [ "$(echo "$BAS" | grep -o '"[0-9]*":' | wc -l)" = "16" ] || hata "başlangıç offset'i 16 bölüm değil: $BAS"
  echo "$BAS" > "$D/bas.json"
  T0=$(date +%s)
  local URET_BAS
  URET_BAS=$(simdi)
  $ARAC $URETICI --hiz $HIZ --sure $SURE > "$D/uretici.txt" 2>&1 &
  PID_U=$!
  dur "$E: akış ve üretici başladı"
  bekle_until $((T0 + DUR_AT))

  # 2) durdurma
  local T_STOP T_STOP_EPOCH
  case "$TUR" in
    r1|r3)
      $ARAC $YARD tetik-arasi /kit/$D/ilerleme.jsonl > "$D/durdurma.txt" 2>&1 || hata "tetik arası yakalanamadı"
      T_STOP=$(ksimdi)
      $SPARK pkill -f 'is/akis_iskele[t].py' ;;
    r2|r4)
      local ASAMA=merge_bitti; [ "$TUR" = "r4" ] && ASAMA=olay_yazildi
      $SPARK bash -c "F=deney_cikti/restart/$E/ilerleme.jsonl; n=\$(grep -c $ASAMA \$F); s=\$((SECONDS+150)); while [ \$(grep -c $ASAMA \$F) -le \$n ]; do [ \$SECONDS -gt \$s ] && exit 7; sleep 0.05; done; pkill -9 -f 'is/akis_iskele[t].py'; date -u +%Y-%m-%dT%H:%M:%S.%3NZ" > "$D/durdurma.txt" 2>&1 \
        || hata "$ASAMA izleyicisi başarısız: $(cat "$D/durdurma.txt")"
      T_STOP=$(tail -1 "$D/durdurma.txt" | tr -d '\r') ;;
    r5)
      touch "$D/bekle"
      if $ARAC $YARD r5-bekle "$E" /kit/$D/bekle > "$D/durdurma.txt" 2>&1; then :; fi
      T_STOP=$(ksimdi)
      $SPARK pkill -9 -f 'is/akis_iskele[t].py'
      rm -f "$D/bekle" "$D/bekle.bekliyor" ;;
  esac
  T_STOP_EPOCH=$(date +%s)
  surec_bekle_yok || hata "akış süreci durmadı"
  dur "$E: akış durduruldu ($T_STOP)"

  # 3) durdurma anındaki kanıt ve geçerlilik
  $ARAC $YARD checkpoint "$E" /kit/$D/cp-once.json > "$D/cp-once.txt" 2>&1 || hata "checkpoint okunamadı"
  $ARAC $YARD delta-log "$E" /kit/$D/delta-once.json > "$D/delta-once.txt" 2>&1 || hata "delta günlüğü okunamadı"
  [ "$TUR" != "r4" ] && $ARAC $YARD yetim "$E" > "$D/yetim-once.txt" 2>&1
  if ! $ARAC $YARD gecerli "$TUR" "$E" /kit/$D > "$D/gecerli.txt" 2>&1; then
    log ""; log "== $E GEÇERSİZ: $(cat "$D/gecerli.txt") $(cat "$D/durdurma.txt")"
    dur "GECERSIZ $E: $(tail -1 "$D/gecerli.txt")"
    uretici_durdur
    return 9
  fi

  # 4) kesinti, sonra yeniden başlatma
  bekle_until $((T_STOP_EPOCH + KESINTI))
  BAS_RESTART=$(ofset_json)
  local T_RESTART
  T_RESTART=$(ksimdi)
  baslat "$E2" "$EK2" spark-2.out
  dur "$E: yeniden başlatıldı ($T_RESTART)"
  wait $PID_U || hata "üretici hata verdi"
  PID_U=""
  local URET_BIT GOND
  URET_BIT=$(simdi)
  GOND=$(uretici_toplam "$D/uretici.txt")
  [ -n "$GOND" ] || hata "üretici toplamı okunamadı"
  BIT=$(ofset_json)
  echo "$BIT" > "$D/bit.json"
  dur "$E: üretici bitti, gönderilen $GOND"
  acilis_bekle spark-2.out ofset-ulasti /kit/$D/ilerleme.jsonl "$BIT" || hata "sorgular bitiş offset'ine ulaşmadı"
  sleep 45
  $ARAC $YARD bitenler /kit/$D/ilerleme.jsonl > "$D/bitenler.txt" 2>&1 || hata "sorgu sonlandı: $(cat "$D/bitenler.txt")"
  grep -qE "Traceback|OutOfMemoryError" "$D/spark-2.out" && hata "spark-2.out içinde Traceback/OOM"
  [ "$(docker inspect bsm461-spark --format '{{.State.OOMKilled}}')" = "false" ] || hata "spark konteyneri OOMKilled"
  $SPARK pkill -f 'is/akis_iskele[t].py'
  surec_bekle_yok || hata "akış süreci durmadı"
  $ARAC $YARD checkpoint "$E2" /kit/$D/cp-sonra.json > "$D/cp-sonra.txt" 2>&1 || hata "checkpoint okunamadı"
  $ARAC $YARD delta-log "$E2" /kit/$D/delta-sonra.json > "$D/delta-sonra.txt" 2>&1 || hata "delta günlüğü okunamadı"

  # 5) kayıt
  local KESINTI_S
  KESINTI_S=$(( $(date -d "$T_RESTART" +%s) - $(date -d "$T_STOP" +%s) ))
  cat > "$D/meta.env" <<EOF
DENEY=$DENEY
TEKRAR=$TEKRAR
ETIKET=$E
TUR=$TUR
DURDURMA=$DURDURMA
T_STOP=$T_STOP
T_RESTART=$T_RESTART
KESINTI_S=$KESINTI_S
MAXOFF=$MAXOFF
BAS_RESTART=$BAS_RESTART
EOF
  local ETIKETLER=$E; [ "$E2" != "$E" ] && ETIKETLER="$E $E2"
  local IDLER
  IDLER=$($ARAC $YARD kosular /kit/$D/ilerleme.jsonl | tr -d '\r')
  {
    echo
    echo "════════ $E · $DENEY tekrar $TEKRAR · $DURDURMA"
    echo "ilk başlatma: $(komut_satiri "$E" "$EK")"
    echo "yeniden başlatma: $(komut_satiri "$E2" "$EK2")"
    echo "üretici: $URETICI --hiz $HIZ --sure $SURE · $URET_BAS – $URET_BIT · gönderilen $GOND"
    echo "durdurma (UTC): $T_STOP · yeniden başlatma: $T_RESTART · kesinti $KESINTI_S s"
    cat "$D/durdurma.txt" 2>/dev/null
    echo "başlangıç offset'leri: $(cat "$D/bas.json")"
    echo "bitiş offset'leri:     $(cat "$D/bit.json")"
    echo "-- checkpoint, durdurmadan sonra"; cat "$D/cp-once.txt"
    echo "-- akis_alarm sürümleri, durdurmadan sonra (son 6)"; cat "$D/delta-once.txt"
    [ -f "$D/yetim-once.txt" ] && { echo "-- olay klasörü ve _spark_metadata, durdurmadan sonra"; if [ "$TUR" = "r5" ]; then cat "$D/yetim-once.txt"; else grep -vE '^  _spark_metadata/' "$D/yetim-once.txt"; fi; }
    cat "$D/gecerli.txt"
    echo "-- checkpoint, koşu sonunda"; cat "$D/cp-sonra.txt"
    echo "-- yeniden başlatma"; $ARAC $YARD toparlanma /kit/$D
    if [ "$TUR" = "r5" ]; then echo "-- olay klasörü ve _spark_metadata, koşu sonunda"; $ARAC $YARD yetim "$E"; fi
    echo
    echo "-- referans: spark-submit is/akis_referans.py --deney-etiketi $ETIKETLER --baslangic-offset @bas.json --bitis-offset @bit.json --gonderildi $GOND"
    $SPARK bash -c "set -o pipefail; spark-submit is/akis_referans.py --deney-etiketi $ETIKETLER --baslangic-offset @deney_cikti/restart/$E/bas.json --bitis-offset @deney_cikti/restart/$E/bit.json --gonderildi $GOND --json deney_cikti/restart/$E/referans.json 2>&1 | cat"
    local et n=0 id
    for et in $ETIKETLER; do
      n=$((n + 1))
      if [ "$E2" != "$E" ]; then id=$(echo "$IDLER" | cut -d' ' -f$n); else id=$(echo "$IDLER" | awk '{print $NF}'); fi
      echo
      echo "-- kontrol: spark-submit is/akis_kontrol.py --deney-etiketi $et --kosu $id"
      $SPARK bash -c "set -o pipefail; spark-submit is/akis_kontrol.py --deney-etiketi $et --ilerleme-dosya deney_cikti/restart/$E/ilerleme.jsonl --kosu $id --json deney_cikti/restart/$E/kontrol$n.json 2>&1 | cat"
    done
    if [ "$TUR" = "r2" ]; then
      local V1 V2 K
      read -r V1 V2 K <<< "$($ARAC $YARD surumler /kit/$D | tr -d '\r')"
      echo
      echo "-- sürüm: spark-submit is/akis_kontrol.py --deney-etiketi $E --surum-karsilastir $V1 $V2 --yigin $K"
      $SPARK bash -c "set -o pipefail; spark-submit is/akis_kontrol.py --deney-etiketi $E --surum-karsilastir $V1 $V2 --yigin $K --json deney_cikti/restart/$E/surum.json 2>&1 | cat"
    fi
  } 2>&1 | maske >> "$LOGF"
  [ -f "$D/referans.json" ] && [ -f "$D/kontrol1.json" ] && [ -f "$D/toparlanma.json" ] || hata "referans/kontrol JSON'u oluşmadı (bkz. $LOGF)"
  grep -q '"uyum_offset": true' "$D/referans.json" || hata "okunan_mesaj != offset_farki"
  grep -q '"uyum_gonderildi": true' "$D/referans.json" || hata "farkli_ham_mesaj != gönderilen"
  $ARAC $YARD csv-yaz /kit/$D "/kit/$CSVF" || hata "csv satırı yazılamadı"
  touch "$D/tamam"
  if [ -z "$MOD" ]; then
    :
  fi
  dur "TAMAM $E"
}

# Geçersiz olan koşu yeni etiketle en çok 2 kez yinelenir. Yarıda kalmış bir denemenin etiketi de yeniden
# kullanılmaz: aynı S3 yollarında yeniden başlatmada Delta tabloları oluşmadı (R1-1, 2026-12-07 22:55).
kos_tekrarli() { # deney tekrar etiket tür
  local t e deneme=0
  for t in "" b c d e f; do
    e=$3$t
    [ -f "$R/$e/tamam" ] && { dur "ATLA $e (tamam)"; return 0; }
    [ -d "$R/$e" ] && continue
    kos "$1" "$2" "$e" "$4"
    [ $? != 9 ] && return 0
    deneme=$((deneme + 1))
    [ $deneme -ge 3 ] && break
  done
  hata "$3: geçerlilik koşulu sağlanamadı"
}

PID_U=""
if [ "$MOD" = "duman" ]; then
  SIRA=${SIRA:-"R2:1:duman-r2:r2 R4:1:duman-r4:r4 R5:1:duman-r5:r5"}
else
  SIRA=${SIRA:-"R1:1:R1-1:r1 R2:1:R2-1:r2 R1:2:R1-2:r1 R2:2:R2-2:r2 R1:3:R1-3:r1 R2:3:R2-3:r2 R3:1:R3:r3 R1-sinir:1:R1-sinir:r1 R4:1:R4:r4 R5:1:R5:r5"}
fi
dur "KOSU BASLADI (pid $$, MOD=${MOD:-asil})"
for kayit in $SIRA; do
  IFS=: read -r deney tekrar etiket tur <<< "$kayit"
  kos_tekrarli "$deney" "$tekrar" "$etiket" "$tur"
done
dur "TUM KOSULAR TAMAM"
