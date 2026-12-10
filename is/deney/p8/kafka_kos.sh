#!/bin/bash
# P8 K1 (Kafka düğüm kaybı) + K1b (kapalı Kafka'ya üretici, 3 tekrar).
#   MOD=k1-tekrar K1_ETIKETLER="k1-2 k1-3"  yalnız K1 tekrarları (ek ölçüm)
#   nohup bash is/deney/p8/kafka_kos.sh > deney_cikti/p8/kafka-kos.log 2>&1 < /dev/null &
source "$(dirname "$0")/ortak.sh"
LOGF=${KANIT_CIKTI:-deney_cikti/kanit}/kirilma-deneyi-kafka.log
[ "$MOD" = "duman" ] && LOGF=$P/duman-kafka.log
log() { echo "$*" | maske >> "$LOGF"; }
logd() { maske >> "$LOGF"; }

k1() { # [etiket]: k1 (ilk koşu) ya da k1-2, k1-3 (tekrarlar)
  local ET=${1:-k1}; E=$ET; local D=$P/$ET
  bitis_kontrolu K1 || return 1
  on_kontrol
  rm -rf "$D"; mkdir -p "$D"
  $ARAC $YARD temizle $E >/dev/null 2>&1 || hata "S3 temizligi basarisiz"
  local KESINTI=120 URET_UZUN=900 KESME_SAAT=570   # X9:30 (epoch % 600 == 570)
  [ "$MOD" = "duman" ] && KESINTI=30
  dur "BASLA $ET (kesinti ${KESINTI} s)"
  log "================================================================================"
  log "K1 KAFKA DÜĞÜM KAYBI · $ET · başlangıç $(simdi) · ortam: docker compose ps (başlangıç):"
  docker compose ps -a --format 'table {{.Name}}\t{{.Status}}' | logd
  log "komut (akış): spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi $ET --ilerleme-dosya deney_cikti/p8/$ET/ilerleme.jsonl"
  docker compose exec -T -d -e PYTHONIOENCODING=utf-8 spark bash -c "exec spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi $ET --ilerleme-dosya deney_cikti/p8/$ET/ilerleme.jsonl > deney_cikti/p8/$ET/spark-1.out 2>&1" || hata "akis baslatilamadi"
  local i ok=0
  for i in $(seq 1 60); do
    sleep 5
    grep -qE "Traceback|OutOfMemoryError" "$D/spark-1.out" 2>/dev/null && hata "akis acilista hata verdi"
    $ARAC $YARD ilk-yigin /kit/$D/ilerleme.jsonl >/dev/null 2>&1 && { ok=1; break; }
  done
  [ $ok = 1 ] || hata "ilk yiginlar 300 s icinde gelmedi"
  dur "K1: akis basladi (uc sorgu batch 0)"
  [ "$MOD" = "duman" ] || pencere_bekle
  local BAS; BAS=$(ofset_json)
  [ "$(echo "$BAS" | grep -o '"[0-9]*":' | wc -l)" = "16" ] || hata "baslangic offset'i 16 bolum degil"
  echo "$BAS" > $D/bas.json
  local S_EPOCH S; S_EPOCH=$(date +%s); S=$(ksimdi)
  $ARAC $URETICI --hiz 200 --sure $URET_UZUN > $D/uretici.txt 2>&1 &
  PID_U=$!
  dur "K1: uretici basladi ($S)"
  # X9:30'a kadar (duman: +45 s) bekle, Kafka'yi durdur
  local STOP_EP
  if [ "$MOD" = "duman" ]; then STOP_EP=$((S_EPOCH + 45)); else
    STOP_EP=$(( S_EPOCH - (S_EPOCH % 600) + KESME_SAAT )); [ $STOP_EP -lt $((S_EPOCH + 50)) ] && STOP_EP=$((STOP_EP + 600))
  fi
  bekle_until $STOP_EP
  local T_STOP_BAS T_STOP_BIT T_START T_TCP T_OFS
  T_STOP_BAS=$(ksimdi)
  docker compose stop kafka >> $D/docker-stop.txt 2>&1
  T_STOP_BIT=$(ksimdi)
  local STOP_BIT_EP; STOP_BIT_EP=$(date +%s)
  dur "K1: kafka durduruldu ($T_STOP_BAS -> $T_STOP_BIT)"
  echo "EKRAN_GORUNTUSU_ANI K1-kafka-kapali $(simdi)" | tee -a $DURUM
  docker compose ps -a --format 'table {{.Name}}\t{{.Status}}' > $D/ps-kesinti.txt
  sleep 55
  $SPARK tail -n 25 deney_cikti/p8/$ET/spark-1.out > $D/spark-kesinti-1.txt 2>&1
  tail -n 6 $D/uretici.txt > $D/uretici-kesinti-1.txt 2>&1
  bekle_until $((STOP_BIT_EP + KESINTI))
  $SPARK tail -n 40 deney_cikti/p8/$ET/spark-1.out > $D/spark-kesinti-2.txt 2>&1
  tail -n 6 $D/uretici.txt > $D/uretici-kesinti-2.txt 2>&1
  T_START=$(ksimdi)
  docker compose start kafka >> $D/docker-stop.txt 2>&1
  read -r T_TCP T_OFS <<< "$(kafka_hazir_bekle)"
  dur "K1: kafka geri geldi (start $T_START, tcp $T_TCP, offset yaniti $T_OFS)"
  # kendiliğinden toparlanma: 180 s izle; üretici 60 s daha çalışsın
  local OTO=hayir RESTART="" T_RESTART="" j
  bekle_until $(( $(date +%s) + 60 ))
  uretici_hepsini_durdur INT; wait $PID_U; local RC_U=$?; PID_U=""
  local U_BIT BIT GOND; U_BIT=$(ksimdi); GOND=$(uretici_toplam $D/uretici.txt)
  BIT=$(ofset_json); echo "$BIT" > $D/bit.json
  dur "K1: uretici durdu (cikis kodu $RC_U, toplam ${GOND:-yok})"
  # T_OFS + 180 s'ye kadar kendiliğinden toparlanma izle
  local IZLE_BIT=$(( $(date -d "$T_OFS" +%s) + 180 ))
  while [ "$(date +%s)" -lt "$IZLE_BIT" ]; do
    if $ARAC $YARD canli /kit/$D/ilerleme.jsonl "$T_OFS" >/dev/null 2>&1 && surec_var; then OTO=evet; break; fi
    sleep 5
  done
  local OLU="hayir"; surec_var || OLU="evet"
  $ARAC $YARD bitenler /kit/$D/ilerleme.jsonl > $D/bitenler-1.txt 2>&1
  dur "K1: kendiliginden toparlanma=$OTO (surec olu=$OLU)"
  if [ "$OTO" = "hayir" ]; then
    $SPARK pkill -9 -f 'is/akis_iskele[t].py' >/dev/null 2>&1; surec_bekle_yok
    T_RESTART=$(ksimdi)
    docker compose exec -T -d -e PYTHONIOENCODING=utf-8 spark bash -c "exec spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi $ET --ilerleme-dosya deney_cikti/p8/$ET/ilerleme.jsonl > deney_cikti/p8/$ET/spark-2.out 2>&1" || hata "yeniden baslatilamadi"
    dur "K1: akis ayni checkpoint ile yeniden baslatildi ($T_RESTART)"
  fi
  ok=0
  for i in $(seq 1 100); do
    $ARAC $YARD ofset-ulasti /kit/$D/ilerleme.jsonl "$BIT" > $D/ulasti.txt 2>&1 && { ok=1; break; }
    sleep 5
  done
  [ $ok = 1 ] || dur "K1: sorgular bitis offset'ine 500 s icinde ulasmadi: $(cat $D/ulasti.txt)"
  local T_ULASTI; T_ULASTI=$(ksimdi)
  sleep 45
  $SPARK pkill -f 'is/akis_iskele[t].py' >/dev/null 2>&1; surec_bekle_yok
  local OOM; OOM=$(docker inspect bsm461-spark --format '{{.State.OOMKilled}}')
  # kanıt
  {
    echo "ev: kesinti_bas=$T_STOP_BAS kesinti_bit=$T_STOP_BIT start=$T_START tcp=$T_TCP offset_yaniti=$T_OFS restart=${T_RESTART:-yok}"
    echo "uretici başlangıç=$S bitiş=$U_BIT çıkış_kodu=$RC_U gönderilen=${GOND:-yok}"
    echo "başlangıç offset: $BAS"
    echo "bitiş offset:     $BIT"
    echo "toplam offset farkı: $(( $(ofset_toplam "$BIT") - $(ofset_toplam "$BAS") ))"
    echo "kendiliğinden toparlanma: $OTO · akış süreci ölü (izleme sonu): $OLU · OOMKilled: $OOM"
    echo; echo "-- üretici çıktısı (ilk 12 ve son 12 satır, IP maskeli):"
    head -12 $D/uretici.txt; echo "..."; tail -12 $D/uretici.txt
    echo; echo "-- üretici stderr satır sayıları: toplam $(wc -l < $D/uretici.txt) · hata/uyarı (%3| %4| %5|): $(grep -cE '^%[345]\|' $D/uretici.txt) · en sık türler:"
    grep -oE '^%[345]\|[0-9.]+\|[A-Z_]+' $D/uretici.txt | cut -d'|' -f3 | sort | uniq -c | sort -rn | head -6
    echo; echo "-- Spark kesinti anı çıktısı 1 (durdurmadan ~55 s sonra, son 25 satır):"; cat $D/spark-kesinti-1.txt
    echo; echo "-- Spark kesinti anı çıktısı 2 (başlatmadan hemen önce, son 40 satır):"; cat $D/spark-kesinti-2.txt
    echo; echo "-- Spark spark-1.out: ERROR/WARN/Exception satır sayıları ve ilk/son örnekler:"
    grep -cE 'ERROR|Exception' $D/spark-1.out; grep -E 'ERROR|Exception' $D/spark-1.out | head -8; echo ...; grep -E 'ERROR|Exception' $D/spark-1.out | tail -4
    [ -f $D/spark-2.out ] && { echo; echo "-- spark-2.out (yeniden başlatma) Traceback/OOM: $(grep -cE 'Traceback|OutOfMemoryError' $D/spark-2.out)"; }
    echo; echo "-- zaman çizelgesi (JSONL):"
  } 2>&1 | logd
  $ARAC $YARD zaman /kit/$D/ilerleme.jsonl "$T_STOP_BIT" "$T_OFS" 2>&1 | logd
  # toparlanma süresi: T_OFS'ten, yeniden başlatma yapıldıysa ayrıca
  {
    echo "-- toparlanma (P6 tanımı: referans an → Kafka başına (BIT) ulaşan ilk S1 yığını bitişi):"
    echo "referans: Kafka offset yanıtı $T_OFS"; $ARAC $YARD toparlanma /kit/$D/ilerleme.jsonl "$BIT" "$T_OFS"
    [ -n "$T_RESTART" ] && { echo "referans: yeniden başlatma komutu $T_RESTART"; $ARAC $YARD toparlanma /kit/$D/ilerleme.jsonl "$BIT" "$T_RESTART"; }
    echo; echo "-- referans (yer gerçeği): spark-submit is/akis_referans.py --deney-etiketi $ET --baslangic-offset @bas.json --bitis-offset @bit.json --gonderildi ${GOND:-?}"
    $SPARK bash -c "set -o pipefail; spark-submit is/akis_referans.py --deney-etiketi $ET --baslangic-offset @deney_cikti/p8/$ET/bas.json --bitis-offset @deney_cikti/p8/$ET/bit.json ${GOND:+--gonderildi $GOND} --json deney_cikti/p8/$ET/referans.json 2>&1 | cat"
    echo; echo "-- kontrol: spark-submit is/akis_kontrol.py --deney-etiketi $ET --ana-bas $S --ana-bit $U_BIT"
    $SPARK bash -c "set -o pipefail; spark-submit is/akis_kontrol.py --deney-etiketi $ET --ilerleme-dosya deney_cikti/p8/$ET/ilerleme.jsonl --ana-bas $S --ana-bit $U_BIT --json deney_cikti/p8/$ET/kontrol.json 2>&1 | cat"
  } 2>&1 | logd
  # temiz duruma dönüş
  {
    echo; echo "-- TEMİZ DURUMA DÖNÜŞ ($(simdi)):"
    docker compose ps -a --format 'table {{.Name}}\t{{.Status}}'
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic web-loglari | head -2
    echo "akış süreci: $(surec_var && echo var || echo yok) · üretici süreci: $($ARAC sh -c 'for p in /proc/[0-9]*; do tr "\0" " " < $p/cmdline 2>/dev/null | grep -q "^python araclar/uretici.py" && echo var; done; true' | head -1)"
    echo "S3 deney öneki (temizlik öncesi):"; $ARAC $YARD say akis_deney/$ET
  } 2>&1 | logd
  $ARAC $YARD temizle $E 2>&1 | logd
  $ARAC $YARD say akis_deney/$ET 2>&1 | sed 's/^/temizlik sonrası: /' | logd
  durum_ilerleme "K1 tamam"
  dur "TAMAM $ET"
}

k1b() { # $1 tekrar no
  E=k1b-$1; local D=$P/k1b-$1
  bitis_kontrolu "K1b-$1" || return 1
  on_kontrol
  rm -rf "$D"; mkdir -p "$D"
  local BAS BIT T_S1 T_S2 T_U1 T_U2 RC GOND
  BAS=$(ofset_json)
  T_S1=$(ksimdi); docker compose stop kafka > $D/docker-stop.txt 2>&1; T_S2=$(ksimdi)
  T_U1=$(ksimdi)
  $ARAC $URETICI --hiz 200 --sure 20 > $D/uretici.txt 2>&1; RC=$?
  T_U2=$(ksimdi)
  GOND=$(uretici_toplam $D/uretici.txt)
  docker compose start kafka >> $D/docker-stop.txt 2>&1
  local T_TCP T_OFS; read -r T_TCP T_OFS <<< "$(kafka_hazir_bekle)"
  BIT=$(ofset_json)
  local FARK=$(( $(ofset_toplam "$BIT") - $(ofset_toplam "$BAS") ))
  {
    echo "================================================================================"
    echo "K1b-$1 KAPALI KAFKA'YA ÜRETİCİ · $(simdi)"
    echo "komut: $URETICI --hiz 200 --sure 20 (Kafka kapalıyken: durdurma $T_S1 -> $T_S2; üretici $T_U1 -> $T_U2; Kafka hazır $T_OFS)"
    echo "üretici çıkış kodu: $RC · üretici çıktısı (son 8 satır; IP maskeli):"; tail -8 $D/uretici.txt
    echo "üretici stderr hata/uyarı satırı: $(grep -cE '^%[345]\|' $D/uretici.txt) · türler:"; grep -oE '^%[345]\|[0-9.]+\|[A-Z_]+' $D/uretici.txt | cut -d'|' -f3 | sort | uniq -c | sort -rn | head -5
    echo "başlangıç offset toplamı: $(ofset_toplam "$BAS") · bitiş offset toplamı: $(ofset_toplam "$BIT") · fark: $FARK"
    echo "K1B_SONUC tekrar=$1 uretici_toplam=${GOND:-yok} cikis_kodu=$RC offset_farki=$FARK kaybolan=$(( ${GOND:-0} - FARK ))"
  } 2>&1 | logd
  dur "K1b-$1: toplam=${GOND:-yok} cikis=$RC offset_farki=$FARK kaybolan=$(( ${GOND:-0} - FARK ))"
}

dur "KAFKA KOSU BASLADI (pid $$) mod=${MOD:-gercek}"
if [ "$MOD" = "duman" ]; then k1 ${K1_ETIKETLER:-k1}; exit 0; fi
if [ "$MOD" = "k1-tekrar" ]; then for et in ${K1_ETIKETLER:-k1-2 k1-3}; do k1 $et; done; dur "K1 TEKRAR KOSU TAMAM"; exit 0; fi
if [ "$MOD" = "k1b-kalan" ]; then NLIST="2 3"; else k1; NLIST="1 2 3"; fi
for n in $NLIST; do k1b $n; done
{
  echo; echo "== K1b sonrası temiz duruma dönüş ($(simdi))"
  docker compose ps -a --format 'table {{.Name}}\t{{.Status}}'
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic web-loglari | head -2
} 2>&1 | logd
durum_ilerleme "K1 ve K1b tamam"
dur "KAFKA KOSU TAMAM"
