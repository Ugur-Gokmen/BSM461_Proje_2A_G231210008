#!/bin/bash
# P8 K2: tepe yük kademeleri (t1 -> t3 -> t2).
#   nohup bash is/deney/p8/tepe_kos.sh > deney_cikti/p8/tepe-kos.log 2>&1 < /dev/null &
# Ek ölçümler için ortam değişkenleri (varsayılan davranış değişmez):
#   KADEME_LISTE="etiket:nproc:hiz:tohum_taban:ek_akis_bayragi ..."  (son iki alan boş olabilir; ek bayrakta boşluk yerine ';' kullanılır)
#   KONTROL_BELLEK=2g  akis_kontrol adımının sürücü belleği (t3 türü koşularda 1g OOM verdi)
#   MOD=duman          kısa deneme (yük 60 s, pencere beklemez; KANIT_CIKTI'yi deney_cikti/duman'a ayarlayın)
source "$(dirname "$0")/ortak.sh"
LOGF=${KANIT_CIKTI:-deney_cikti/kanit}/kirilma-deneyi-tepe.log
CSVF=${KANIT_CIKTI:-deney_cikti/kanit}/kirilma-deneyi-tepe.csv
logd() { maske >> "$LOGF"; }
export PA=330 PU=540

ornekle() { # $1 klasör: 10 s'de bir docker stats + Kafka offset toplamı (bayrak dosyası silinince biter)
  local D=$1
  while [ -f $D/ornek.bayrak ]; do
    local t; t=$(date +%s)
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' 2>/dev/null | awk -F, -v t=$t '{c=$2; sub("%","",c); split($3,a," "); m=a[1]; if (m ~ /GiB/) {sub("GiB","",m); m=m*1024} else {sub("MiB","",m); sub("KiB","",m); if (a[1] ~ /KiB/) m=m/1024} print t","$1","c","m}' >> $D/stats.csv
    local tot; tot=$(ofset_toplam "$(ofset_json)")
    echo "$t,$tot" >> $D/offs.csv
    sleep 6
  done
}

kademe() { # etiket nproc hiz_her_uretici [tohum_taban] [ek_akis_bayragi]
  E=$1; local NP=$2 HIZ=$3 TT=${4:-1000} EKA=${5//;/ } D=$P/$1
  local YUK_SN=300; [ "$MOD" = "duman" ] && YUK_SN=60
  local KB=""; [ -n "$KONTROL_BELLEK" ] && KB="--driver-memory $KONTROL_BELLEK"
  bitis_kontrolu "$E" || return 1
  on_kontrol
  rm -rf "$D"; mkdir -p "$D"
  $ARAC $YARD temizle $E >/dev/null 2>&1 || hata "S3 temizligi basarisiz"
  dur "BASLA $E ($NP uretici x --hiz $HIZ)"
  docker compose exec -T -d -e PYTHONIOENCODING=utf-8 spark bash -c "exec spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi $E $EKA --ilerleme-dosya deney_cikti/p8/$E/ilerleme.jsonl > deney_cikti/p8/$E/spark.out 2>&1" || hata "akis baslatilamadi"
  local i ok=0
  for i in $(seq 1 60); do
    sleep 5
    grep -qE "Traceback|OutOfMemoryError" "$D/spark.out" 2>/dev/null && hata "akis acilista hata verdi"
    $ARAC $YARD ilk-yigin /kit/$D/ilerleme.jsonl >/dev/null 2>&1 && { ok=1; break; }
  done
  [ $ok = 1 ] || hata "ilk yiginlar 300 s icinde gelmedi"
  [ "$MOD" = "duman" ] || pencere_bekle
  local BAS BIT; BAS=$(ofset_json); echo "$BAS" > $D/bas.json
  touch $D/ornek.bayrak; ornekle $D & local PID_O=$!
  local ANA_BAS ANA_BIT T0 PIDS=() n
  ANA_BAS=$(simdi); T0=$(date +%s)
  for n in $(seq 1 $NP); do
    $ARAC $URETICI --hiz $HIZ --sure 2000 --tohum $((TT + n)) > $D/uretici-$n.txt 2>&1 &
    PIDS+=($!)
  done
  dur "$E: yuk basladi ($ANA_BAS)"
  bekle_until $((T0 + YUK_SN / 2))
  echo "EKRAN_GORUNTUSU_ANI $E-yuk-ortasi $(simdi)" | tee -a $DURUM
  bekle_until $((T0 + YUK_SN))
  uretici_hepsini_durdur INT
  for p in "${PIDS[@]}"; do wait $p; done
  ANA_BIT=$(simdi); local YUK_S=$(( $(date +%s) - T0 ))
  BIT=$(ofset_json); echo "$BIT" > $D/bit.json
  local GOND=0 t
  for n in $(seq 1 $NP); do t=$(uretici_toplam $D/uretici-$n.txt); GOND=$((GOND + ${t:-0})); done
  dur "$E: yuk bitti ($ANA_BIT) yuk_s=$YUK_S gonderilen=$GOND offset_farki=$(( $(ofset_toplam "$BIT") - $(ofset_toplam "$BAS") ))"
  # boşaltma: en çok 120 s
  local BOS="bosaltilamadi" j T_B=$(date +%s)
  for j in $(seq 1 24); do
    $ARAC $YARD ofset-ulasti /kit/$D/ilerleme.jsonl "$BIT" > $D/ulasti.txt 2>&1 && { BOS="bosaltildi $(( $(date +%s) - T_B )) s"; break; }
    sleep 5
  done
  [ "$BOS" = "bosaltilamadi" ] && BOS="bosaltilamadi: $(tr '\n' ' ' < $D/ulasti.txt)"
  dur "$E: $BOS"
  rm -f $D/ornek.bayrak; wait $PID_O 2>/dev/null
  $ARAC $YARD bitenler /kit/$D/ilerleme.jsonl > $D/bitenler.txt 2>&1
  local OOM; OOM=$(docker inspect bsm461-spark --format '{{.State.OOMKilled}}')
  local TRB; TRB=$(grep -cE "Traceback|OutOfMemoryError" $D/spark.out)
  $SPARK pkill -9 -f 'is/akis_iskele[t].py' >/dev/null 2>&1; surec_bekle_yok
  cat > $D/meta.env <<EOF
ETIKET=$E
NPROC=$NP
HIZ=$HIZ
GOND=$GOND
OFFFARK=$(( $(ofset_toplam "$BIT") - $(ofset_toplam "$BAS") ))
YUK_S=$YUK_S
OOM=$OOM
BOSALTMA=$BOS
EOF
  {
    echo "================================================================================"
    echo "K2 TEPE YÜK · $E · $NP üretici x --hiz $HIZ · $(simdi)"
    echo "ortam (başlangıç, yük sonrası): docker compose ps"; docker compose ps -a --format 'table {{.Name}}\t{{.Status}}'
    echo "üreticiler: $URETICI --hiz $HIZ --sure 2000 --tohum $((TT + 1))..$((TT + NP)) (kill -INT ile $YUK_S s sonra durduruldu; $ANA_BAS - $ANA_BIT)"
    echo "akış: spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi $E $EKA --ilerleme-dosya deney_cikti/p8/$E/ilerleme.jsonl (ek akış bayrağı: ${EKA:-yok}; kontrol sürücü belleği: ${KONTROL_BELLEK:-1g varsayılan}; varsayılanlar: W=11, tetik 30 s, minPartitions 32, maxOffsetsPerTrigger 1.440.000)"
    echo "başlangıç offset: $(cat $D/bas.json)"; echo "bitiş offset:     $(cat $D/bit.json)"
    echo "toplam offset farkı: $(( $(ofset_toplam "$BIT") - $(ofset_toplam "$BAS") )) · üretici toplamı (tekrarlar hariç): $GOND · yük süresi: $YUK_S s"
    echo "gerçekleşen hız (offset farkı / yük süresi): $(( ($(ofset_toplam "$BIT") - $(ofset_toplam "$BAS")) / YUK_S )) olay/s"
    echo "boşaltma: $BOS · OOMKilled=$OOM · spark.out Traceback/OOM satırı=$TRB · sorgu sonlanma: $(cat $D/bitenler.txt | tr '\n' ' ')"
    echo "üretici çıktı sonları:"; for n in $(seq 1 $NP); do echo "  [$n] $(tail -1 $D/uretici-$n.txt)"; done
    echo; echo "-- ölçüm özeti (JSON; kaynak: ilerleme.jsonl, stats.csv, offs.csv):"
    $ARAC $YARD tepe-ozet /kit/$D/ilerleme.jsonl "$ANA_BAS" "$ANA_BIT" /kit/$D/stats.csv /kit/$D/offs.csv /kit/$D/ozet.json $YUK_S
    echo; echo "-- kontrol: spark-submit is/akis_kontrol.py --deney-etiketi $E --ana-bas $ANA_BAS --ana-bit $ANA_BIT (ilk ön alarm gecikmesi)"
    $SPARK bash -c "set -o pipefail; spark-submit $KB is/akis_kontrol.py --deney-etiketi $E --ilerleme-dosya deney_cikti/p8/$E/ilerleme.jsonl --ana-bas $ANA_BAS --ana-bit $ANA_BIT --json deney_cikti/p8/$E/kontrol.json 2>&1 | cat"
  } 2>&1 | logd
  [ -f $D/ozet.json ] || hata "ozet.json olusmadi"
  $ARAC $YARD csv-tepe /kit/$D/meta.env /kit/$D/ozet.json /kit/$D/kontrol.json "/kit/$CSVF" 2>&1 | logd
  {
    echo; echo "-- TEMİZ DURUMA DÖNÜŞ ($(simdi)):"
    docker compose ps -a --format 'table {{.Name}}\t{{.Status}}'
    echo "akış süreci: $(surec_var && echo var || echo yok)"
  } 2>&1 | logd
  durum_ilerleme "$E tamam"
  dur "TAMAM $E (ham veri S3'te kalir; temizlik sonda)"
}

dur "TEPE KOSU BASLADI (pid $$)"
if [ -n "$KADEME_LISTE" ]; then
  for kayit in $KADEME_LISTE; do
    IFS=: read -r e n h t x <<< "$kayit"
    kademe "$e" "$n" "$h" "$t" "$x"
    [ "$TEMIZLE" = "0" ] || $ARAC $YARD temizle "$e" 2>&1 | logd
  done
  dur "TEPE KOSU TAMAM"
  exit 0
fi
kademe k2-t1 1 6700
kademe k2-t3 6 11000
kademe k2-t2 3 10000
for e in k2-t1 k2-t3 k2-t2; do $ARAC $YARD temizle $e 2>&1 | logd; done
{ echo; echo "== K2 sonu temiz duruma dönüş ($(simdi))"; docker compose ps -a --format 'table {{.Name}}\t{{.Status}}'; docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}'; } 2>&1 | logd
dur "TEPE KOSU TAMAM"
