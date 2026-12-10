#!/bin/bash
# P8 ortak işlevler (git dışı). Betikler bunu `source` eder.
cd "$(dirname "${BASH_SOURCE[0]:-$0}")/../../.." || exit 1
KANIT_CIKTI="${KANIT_CIKTI:-deney_cikti/kanit}"; mkdir -p "$KANIT_CIKTI"
export MSYS_NO_PATHCONV=1
P=deney_cikti/p8
DURUM=$P/durum.txt
SPARK="docker compose exec -T -e PYTHONIOENCODING=utf-8 spark"
ARAC="docker compose exec -T -e PYTHONIOENCODING=utf-8 araclar"
KAFKA_OFS="docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic web-loglari"
URETICI="python araclar/uretici.py --grup G231210008 --sablon log"
YARD="python is/deney/p8/p8yard.py"
SON_BASLAMA=${SON_BASLAMA:-$(( $(date +%s) + 86400 ))}  # betiğe özel bir bitiş sınırı gerekmez; istenirse dış ortamdan ver

simdi() { date -u +%Y-%m-%dT%H:%M:%SZ; }
ksimdi() { date -u +%Y-%m-%dT%H:%M:%S.%3NZ; }
dur() { echo "$(simdi) $*" | tee -a $DURUM; }
maske() { sed -E 's/\b([0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3})\.[0-9]{1,3}\b/\1.0/g'; }
hata() { dur "HATA ${E:-?}: $*"; uretici_hepsini_durdur INT >/dev/null 2>&1; exit 1; }
ofset_json() {
  $KAFKA_OFS 2>/dev/null | tr -d '\r' | grep '^web-loglari:' | awk -F: 'BEGIN{printf "{\"web-loglari\":{"} {printf "%s\"%s\":%s", (NR>1?",":""), $2, $3} END{printf "}}"}'
}
ofset_toplam() { echo "$1" | grep -oE '"[0-9]+":[0-9]+' | awk -F: '{s+=$2} END{print s}'; }
uretici_toplam() { grep 'toplam' "$1" | tail -1 | tr -dc '0-9'; }
bekle_until() { while [ "$(date +%s)" -lt "$1" ]; do sleep 0.5; done; }
uretici_hepsini_durdur() { # $1 = sinyal (INT ya da TERM)
  $ARAC sh -c "for p in /proc/[0-9]*; do tr '\\0' ' ' < \$p/cmdline 2>/dev/null | grep -q '^python araclar/uretici.py' && kill -$1 \${p#/proc/}; done; true"
}
surec_var() { $SPARK pgrep -f 'is/akis_iskele[t].py' >/dev/null 2>&1; }
surec_bekle_yok() { local i; for i in $(seq 1 40); do surec_var || return 0; sleep 2; done; return 1; }
bitis_kontrolu() { # 14:20'den sonra yeni koşu başlatma
  if [ "$(date +%s)" -ge "$SON_BASLAMA" ]; then dur "ATLANDI $1: SON_BASLAMA sinirindan sonra kosu baslatilmaz"; return 1; fi
  return 0
}
on_kontrol() { # yetim süreç, disk, Kafka sağlığı
  uretici_hepsini_durdur TERM >/dev/null 2>&1
  surec_var && { $SPARK pkill -9 -f 'is/akis_iskele[t].py'; surec_bekle_yok || hata "eski akis sureci kapanmadi"; }
  local h; for h in $(seq 1 30); do [ "$(docker inspect -f '{{.State.Health.Status}}' bsm461-kafka)" = "healthy" ] && break; sleep 2; done
  [ "$(docker inspect -f '{{.State.Health.Status}}' bsm461-kafka)" = "healthy" ] || hata "kafka saglikli degil"
  local bos; bos=$(df -k /c | awk 'NR==2{print int($4/1048576)}')
  [ "$bos" -ge 40 ] || hata "disk bos alan $bos GB < 40"
}
# yük başlangıç penceresi: UTC epoch % 600 ∈ [390, 510] (:X6:30–:X8:30); aksi hâlde sonraki :X6:30'a kadar bekle
pencere_bekle() {
  local now m; now=$(date +%s); m=$((now % 600))
  local a=${PA:-390} u=${PU:-510}
  if [ $m -ge $a ] && [ $m -le $u ]; then return 0; fi
  if [ $m -lt $a ]; then bekle_until $((now - m + a)); else bekle_until $((now - m + 600 + a)); fi
}
kafka_hazir_bekle() { # TCP açılışı, sonra offset sorgusu; çıktı: epoch'lar
  local i T_TCP T_OFS
  for i in $(seq 1 120); do
    if $ARAC python -c "import socket;socket.create_connection(('kafka',29092),2)" >/dev/null 2>&1; then break; fi
    sleep 1
  done
  T_TCP=$(ksimdi)
  for i in $(seq 1 60); do
    [ "$(ofset_json | grep -o '"[0-9]*":' | wc -l)" = "16" ] && break
    sleep 1
  done
  T_OFS=$(ksimdi)
  echo "$T_TCP $T_OFS"
}
durum_ilerleme() { # P8 "kaldığım yer" satırı
  :
}
