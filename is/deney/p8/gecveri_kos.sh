#!/bin/bash
# P8 K3b: geç veri patlaması, gecikme watermark'ı (W=11) aşıyor.
#   nohup bash is/deney/p8/gecveri_kos.sh > deney_cikti/p8/gecveri-kos.log 2>&1 < /dev/null &
# Ek ölçümler: K3_LISTE="etiket:W:gec_orani:gec_en_fazla_dk ..."  (varsayılan: k3b:11:0.5:15; K3a = k3a:11:0.5:10)
#   MOD=duman: 50 olay/s x 60 s, pencere beklemez (KANIT_CIKTI'yi deney_cikti/duman'a ayarlayın)
source "$(dirname "$0")/ortak.sh"
LOGF=${KANIT_CIKTI:-deney_cikti/kanit}/kirilma-deneyi-gecveri.log
CSVF=${KANIT_CIKTI:-deney_cikti/kanit}/kirilma-deneyi-gecveri.csv
logd() { maske >> "$LOGF"; }

k3() { # etiket W gec_orani gec_en_fazla_dk
  E=$1; local WDK=$2 GEC=$3 GECDK=$4 D=$P/$1 HIZ_A=200 SURE_A=300
  [ "$MOD" = "duman" ] && { HIZ_A=50; SURE_A=60; }
  bitis_kontrolu "$E" || return 1
  on_kontrol
  rm -rf "$D"; mkdir -p "$D"
  $ARAC $YARD temizle $E >/dev/null 2>&1 || hata "S3 temizligi basarisiz"
  dur "BASLA $E (W=$WDK gec_orani=$GEC gec_en_fazla_dk=$GECDK)"
  docker compose exec -T -d -e PYTHONIOENCODING=utf-8 spark bash -c "exec spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi $E --watermark-dk $WDK --ilerleme-dosya deney_cikti/p8/$E/ilerleme.jsonl > deney_cikti/p8/$E/spark.out 2>&1" || hata "akis baslatilamadi"
  local i ok=0
  for i in $(seq 1 60); do
    sleep 5
    grep -qE "Traceback|OutOfMemoryError" "$D/spark.out" 2>/dev/null && hata "akis acilista hata verdi"
    $ARAC $YARD ilk-yigin /kit/$D/ilerleme.jsonl >/dev/null 2>&1 && { ok=1; break; }
  done
  [ $ok = 1 ] || hata "ilk yiginlar 300 s icinde gelmedi"
  dur "$E: akis basladi"
  [ "$MOD" = "duman" ] || pencere_bekle
  local BAS BIT ANA_BAS ANA_BIT GOND
  BAS=$(ofset_json); [ "$(echo "$BAS" | grep -o '"[0-9]*":' | wc -l)" = "16" ] || hata "baslangic offset'i 16 bolum degil"
  echo "$BAS" > $D/bas.json
  ANA_BAS=$(simdi)
  echo "EKRAN_GORUNTUSU_ANI $E-yuk-ortasi (uretici basladi $ANA_BAS; ~150 s sonra)" | tee -a $DURUM
  $ARAC $URETICI --hiz $HIZ_A --sure $SURE_A --gec-orani $GEC --gec-en-fazla-dk $GECDK > $D/uretici.txt 2>&1 || hata "uretici hata verdi"
  ANA_BIT=$(simdi)
  GOND=$(uretici_toplam $D/uretici.txt); [ -n "$GOND" ] || hata "uretici toplami okunamadi"
  dur "$E: uretim bitti ($ANA_BAS - $ANA_BIT) gonderilen $GOND"
  BIT=$(ofset_json); echo "$BIT" > $D/bit.json
  ok=0
  for i in $(seq 1 60); do
    $ARAC $YARD ofset-ulasti /kit/$D/ilerleme.jsonl "$BIT" > $D/ulasti.txt 2>&1 && { ok=1; break; }
    sleep 5
  done
  [ $ok = 1 ] || hata "sorgular bitis offset'ine 300 s icinde ulasmadi: $(cat $D/ulasti.txt)"
  sleep 45
  $ARAC $YARD bitenler /kit/$D/ilerleme.jsonl > $D/bitenler.txt 2>&1 || hata "sorgu beklenmedik sonlandi: $(cat $D/bitenler.txt)"
  grep -qE "Traceback|OutOfMemoryError" "$D/spark.out" && hata "spark.out icinde Traceback/OOM"
  [ "$(docker inspect bsm461-spark --format '{{.State.OOMKilled}}')" = "false" ] || hata "spark OOMKilled"
  $SPARK pkill -f 'is/akis_iskele[t].py' >/dev/null 2>&1; surec_bekle_yok
  cat > $D/meta.env <<EOF
ETIKET=$E
W=$WDK
GEC=$GEC
GECDK=$GECDK
GOND=$GOND
ANA_BAS=$ANA_BAS
ANA_BIT=$ANA_BIT
EOF
  {
    echo "================================================================================"
    echo "K3b GEÇ VERİ PATLAMASI · $E · W=$WDK dk · geç oranı=$GEC · geç en fazla=$GECDK dk · gönderilen=$GOND · $(simdi)"
    echo "ortam (başlangıç): docker compose ps"; docker compose ps -a --format 'table {{.Name}}\t{{.Status}}'
    echo "üretici: $URETICI --hiz $HIZ_A --sure $SURE_A --gec-orani $GEC --gec-en-fazla-dk $GECDK  ($ANA_BAS - $ANA_BIT; kuyruk YOK: kesinleşme/geri çekilme bu koşuda ölçülmez)"
    echo "akış: spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi $E --watermark-dk $WDK --ilerleme-dosya deney_cikti/p8/$E/ilerleme.jsonl"
    echo "başlangıç offset: $(cat $D/bas.json)"; echo "bitiş offset:     $(cat $D/bit.json)"
    echo "toplam offset farkı: $(( $(ofset_toplam "$(cat $D/bit.json)") - $(ofset_toplam "$(cat $D/bas.json)") ))"
    echo; echo "-- referans: spark-submit is/akis_referans.py --deney-etiketi $E --baslangic-offset @bas.json --bitis-offset @bit.json --gonderildi $GOND --alarm-dogruluk"
    $SPARK bash -c "set -o pipefail; spark-submit is/akis_referans.py --deney-etiketi $E --baslangic-offset @deney_cikti/p8/$E/bas.json --bitis-offset @deney_cikti/p8/$E/bit.json --gonderildi $GOND --alarm-dogruluk --json deney_cikti/p8/$E/referans.json 2>&1 | cat"
    echo; echo "-- kontrol: spark-submit is/akis_kontrol.py --deney-etiketi $E --ana-bas $ANA_BAS --ana-bit $ANA_BIT"
    $SPARK bash -c "set -o pipefail; spark-submit is/akis_kontrol.py --deney-etiketi $E --ilerleme-dosya deney_cikti/p8/$E/ilerleme.jsonl --ana-bas $ANA_BAS --ana-bit $ANA_BIT --json deney_cikti/p8/$E/kontrol.json 2>&1 | cat"
  } 2>&1 | logd
  [ -f "$D/referans.json" ] && [ -f "$D/kontrol.json" ] || hata "referans/kontrol JSON'u olusmadi (bkz. $LOGF)"
  grep -q '"uyum_offset": true' "$D/referans.json" || dur "UYARI $E: okunan_mesaj != offset_farki"
  grep -q '"uyum_gonderildi": true' "$D/referans.json" || dur "UYARI $E: farkli_ham_mesaj != gonderilen"
  $ARAC $YARD csv-gec /kit/$D/meta.env /kit/$D/referans.json /kit/$D/kontrol.json "/kit/$CSVF" || hata "csv satiri yazilamadi"
  {
    echo; echo "-- TEMİZ DURUMA DÖNÜŞ ($(simdi)):"
    docker compose ps -a --format 'table {{.Name}}\t{{.Status}}'
    echo "akış süreci: $(surec_var && echo var || echo yok)"
    echo "S3 deney öneki (temizlik öncesi):"; $ARAC $YARD say akis_deney/$E
  } 2>&1 | logd
  $ARAC $YARD temizle $E 2>&1 | logd
  $ARAC $YARD say akis_deney/$E 2>&1 | sed 's/^/temizlik sonrası: /' | logd
  durum_ilerleme "$E tamam"
  dur "TAMAM $E"
}

dur "GECVERI KOSU BASLADI (pid $$)"
for kayit in ${K3_LISTE:-k3b:11:0.5:15}; do
  IFS=: read -r e w g d <<< "$kayit"
  k3 "$e" "$w" "$g" "$d"
done
dur "GECVERI KOSU TAMAM"
