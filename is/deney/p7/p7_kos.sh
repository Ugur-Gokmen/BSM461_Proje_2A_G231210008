#!/bin/bash
# P7 işlevsel test orkestratörü (git dışı). Git Bash'ten, oturumdan bağımsız:
#   nohup bash is/deney/p7/p7_kos.sh > deney_cikti/p7/kos.log 2>&1 < /dev/null &
# MOD=duman: kısa uçtan uca deneme (50 olay/s, 120 s, kuyruk yok)
cd "$(dirname "${BASH_SOURCE[0]:-$0}")/../../.." || exit 1
KANIT_CIKTI="${KANIT_CIKTI:-deney_cikti/kanit}"; mkdir -p "$KANIT_CIKTI"
export MSYS_NO_PATHCONV=1
P=deney_cikti/p7
DURUM=$P/durum.txt
SPARK="docker compose exec -T -e PYTHONIOENCODING=utf-8 spark"
ARAC="docker compose exec -T araclar"
KAFKA_OFS="docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic web-loglari"
URETICI="python araclar/uretici.py --grup G231210008 --sablon log"
YARD="python is/deney/watermark/yardimci.py"
simdi() { date -u +%Y-%m-%dT%H:%M:%SZ; }
dur() { echo "$(simdi) $*" | tee -a $DURUM; }
hata() { dur "HATA: $*"; exit 1; }
ofset_json() {
  $KAFKA_OFS 2>/dev/null | grep '^web-loglari:' | awk -F: 'BEGIN{printf "{\"web-loglari\":{"} {printf "%s\"%s\":%s", (NR>1?",":""), $2, $3} END{printf "}}"}'
}
bekle_until() { local hedef=$1; while [ "$(date +%s)" -lt "$hedef" ]; do sleep 0.5; done; }
uretici_toplam() { grep 'toplam' "$1" | tail -1 | tr -dc '0-9'; }

mkdir -p $P/$MOD; D=$P/$MOD
ET=p7
ANA_HIZ=200; ANA_SURE=480; KUYRUK=1
if [ "$MOD" = "gecikme" ]; then ET=p7g; ANA_SURE=240; KUYRUK=0; fi
if [ "$MOD" = "duman" ]; then ANA_HIZ=50; ANA_SURE=120; KUYRUK=0; fi
dur "BASLA mod=$MOD"

# uyku engelleyici zaten açık varsayılır (ayrı süreç). Önceki kalıntılar
$SPARK pkill -f akis_iskelet >/dev/null 2>&1
$ARAC python is/deney/p7/oldur.py akis_es_mongo_yukleyici >/dev/null 2>&1
$ARAC python is/deney/p7/oldur.py yoklayici.py >/dev/null 2>&1
rm -f deney_cikti/yukleyici_durum.json $D/*

# 1) akış (üretim yolları, eşik 0,166667, W=11)
docker compose exec -T -d -e PYTHONIOENCODING=utf-8 spark bash -c "exec spark-submit is/akis_iskelet.py --sablon log --cikti s3 --deney-etiketi $ET --ilerleme-dosya deney_cikti/p7/$MOD/ilerleme.jsonl > deney_cikti/p7/$MOD/spark.out 2>&1" || hata "akış başlatılamadı"
ok=0
for i in $(seq 1 60); do
  sleep 5
  grep -qE "Traceback|OutOfMemoryError" $D/spark.out 2>/dev/null && hata "akış açılışta hata verdi"
  if $ARAC $YARD ilk-yigin /kit/$D/ilerleme.jsonl >/dev/null 2>&1; then ok=1; break; fi
done
[ $ok = 1 ] || hata "ilk yığınlar gelmedi"
dur "akış başladı"

# 2) yükleyici (döngü), yoklayıcı, docker stats
docker compose exec -T -d araclar bash -c "exec python is/akis_es_mongo_yukleyici.py --deney-etiketi $ET --aralik-sn 15 --durum-dosya /kit/deney_cikti/yukleyici_durum.json > deney_cikti/p7/$MOD/yukleyici.out 2>&1"
docker compose exec -T -d araclar bash -c "exec python is/deney/p7/yoklayici.py /kit/deney_cikti/p7/$MOD/gozlem.jsonl > /dev/null 2>&1"
( while [ ! -f $D/stats.dur ]; do echo "# $(simdi)" >> $D/stats.txt; docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.MemPerc}} {{.CPUPerc}}' >> $D/stats.txt 2>&1; sleep 30; done ) &
STATS_PID=$!
dur "yükleyici, yoklayıcı, stats başladı"

# 3) ana üretim; olay saatinin :X8:30 UTC'ye hizalanması (küçük patlama dakikası :X0 içeri girsin)
simdi_s=$(date +%s)
if [ "$MOD" = "duman" ]; then hedef=$((simdi_s + 10)); else
  hedef=$(( simdi_s - ((simdi_s - 510) % 600) + 600 )); [ $((hedef - simdi_s)) -lt 25 ] && hedef=$((hedef + 600)); fi
dur "ana üretim $(date -u -d @$hedef +%H:%M:%S) UTC'de başlayacak"
bekle_until $((hedef - 8))
BAS=$(ofset_json); echo "$BAS" > $D/bas.json
bekle_until $hedef
ANA_BAS=$(simdi)
$ARAC $URETICI --hiz $ANA_HIZ --sure $ANA_SURE > $D/uretici-ana.txt 2>&1 || hata "ana üretici hata verdi"
GOND_ANA=$(uretici_toplam $D/uretici-ana.txt)
dur "ana üretim bitti ($ANA_BAS – $(simdi)) gönderilen $GOND_ANA"

# 4) kuyruk (--hiz 10): watermark pencereleri geçsin → kesin / geri_cekildi aşamaları
GOND_KUYRUK=0
if [ $KUYRUK = 1 ]; then
  bitis_t=$((hedef + 1260)); kalan=$((bitis_t - $(date +%s) - 3))
  $ARAC $URETICI --hiz 10 --sure $kalan > $D/uretici-kuyruk.txt 2>&1 || hata "kuyruk üreticisi hata verdi"
  GOND_KUYRUK=$(uretici_toplam $D/uretici-kuyruk.txt)
fi
dur "kuyruk bitti, gönderilen $GOND_KUYRUK"

# 5) bitiş offset'i; sorgular ulaşsın; kesinleştirme + yükleyici turları için bekle; durdur
BIT=$(ofset_json); echo "$BIT" > $D/bit.json
ok=0
for i in $(seq 1 120); do
  if $ARAC $YARD ofset-ulasti /kit/$D/ilerleme.jsonl "$BIT" > $D/ulasti.txt 2>&1; then ok=1; break; fi
  sleep 5
done
[ $ok = 1 ] || hata "sorgular bitiş offset'ine ulaşmadı: $(cat $D/ulasti.txt)"
dur "sorgular bitiş offset'ine ulaştı; 75 s bekleniyor"
sleep 75
$ARAC $YARD bitenler /kit/$D/ilerleme.jsonl > $D/bitenler.txt 2>&1 || hata "bir sorgu beklenmedik şekilde sonlandı"
grep -qE "Traceback|OutOfMemoryError" $D/spark.out && hata "spark.out'ta Traceback/OOM"
[ "$(docker inspect bsm461-spark --format '{{.State.OOMKilled}}')" = "false" ] || hata "spark OOMKilled"
$SPARK pkill -f akis_iskelet >/dev/null 2>&1
for i in $(seq 1 30); do $SPARK pgrep -f akis_iskelet >/dev/null 2>&1 || break; sleep 2; done
dur "akış durduruldu"
sleep 40                                       # yükleyicinin son turu
$ARAC python is/deney/p7/oldur.py akis_es_mongo_yukleyici >/dev/null 2>&1
$ARAC python is/deney/p7/oldur.py yoklayici.py >/dev/null 2>&1
touch $D/stats.dur; kill $STATS_PID 2>/dev/null
cat > $D/meta.env <<EOM
MOD=$MOD
GOND_ANA=$GOND_ANA
GOND_KUYRUK=$GOND_KUYRUK
ANA_BAS=$ANA_BAS
EOM
dur "TAMAM mod=$MOD"
