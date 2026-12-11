#!/bin/bash
# Ek ölçümler kuyruğu (Kişi 2): eksik / tek koşulu ölçümleri öncelik sırasıyla koşar.
#   nohup bash is/deney/ek/ek_kuyruk.sh > deney_cikti/ek/kos.log 2>&1 < /dev/null &
# Yeniden çalıştırınca tamamlanan kalemler (deney_cikti/ek/tamam/<kalem>) atlanır: yarıda kalırsa aynı komutla devam edilir.
# Ortam değişkenleri: SON_BASLAMA_YEREL="2026-12-11 08:30:00 +0300" (bu andan sonra yeni kalem başlamaz), DRY=1 (yalnız listeyi yaz),
#   ILERLEME=KISI2_ILERLEME.md (içindeki "Kaldığım yer (otomatik):" satırı güncellenir).
# Çıktılar kanit/'a değil deney_cikti/ek/kanit/'a yazılır; kanit/'a aktarım ek_ekle.py ile yapılır.
source "$(dirname "${BASH_SOURCE[0]:-$0}")/../p8/ortak.sh"   # repo köküne geçer; MSYS_NO_PATHCONV, KAFKA_OFS, ARAC, SPARK vb.
EK=deney_cikti/ek
[ "$SMOKE" = "1" ] && EK=deney_cikti/duman/ek   # SMOKE=1: kuyruğun kendisini kısa duman kalemleriyle dener (kanit/ ve deney_cikti/ek dokunulmaz)
export KANIT_CIKTI=$EK/kanit
mkdir -p $EK/tamam $EK/hata $KANIT_CIKTI
DURUM=$EK/durum.txt
ILERLEME=${ILERLEME:-KISI2_ILERLEME.md}
SON=$(date -d "${SON_BASLAMA_YEREL:-2026-12-11 08:30:00 +0300}" +%s) || exit 2
export SON_BASLAMA=$((SON + 86400 * 30))   # alt betikler kendi sınırını koymasın; sınırı bu betik uygular

# tek örnek koruması
if [ -f $EK/kuyruk.pid ] && kill -0 "$(cat $EK/kuyruk.pid)" 2>/dev/null && [ "$DRY" != "1" ]; then echo "kuyruk zaten calisiyor ($(cat $EK/kuyruk.pid))"; exit 3; fi
[ "$DRY" = "1" ] || echo $$ > $EK/kuyruk.pid

durum_yaz() { # "Kaldığım yer (otomatik)" satırını güncelle
  [ "$DRY" = "1" ] && return; [ "$SMOKE" = "1" ] && return
  python - "$ILERLEME" "$1" <<'EOF'
import sys, re
p, m = sys.argv[1], sys.argv[2]
try:
    t = open(p, encoding="utf-8").read()
except FileNotFoundError:
    sys.exit(0)
satir = "Kaldığım yer (otomatik): " + m
if "Kaldığım yer (otomatik):" in t:
    t = re.sub(r"Kaldığım yer \(otomatik\):[^\n]*", lambda _: satir, t, count=1)
    open(p, "w", encoding="utf-8", newline="\n").write(t)
EOF
}

csv_var() { # dosya etiket: CSV'nin ilk sütununda (ya da etiket sütununda) etiket var mı
  [ -f "$1" ] && grep -qE "(^|,)$2(,|$)" "$1"
}

temizlik_arasi() { # kalemler arası yetim süreçleri kapat
  uretici_hepsini_durdur TERM >/dev/null 2>&1
  surec_var && { $SPARK pkill -9 -f 'is/akis_iskele[t].py' >/dev/null 2>&1; surec_bekle_yok; }
  return 0
}

# kalem tanımları: ad|komut|doğrulama (CSV dosyası:etiket ya da durum:desen)
KALEMLER=()
kalem() { KALEMLER+=("$1|$2|$3"); }

G="$KANIT_CIKTI/kirilma-deneyi-gecveri.csv"; T="$KANIT_CIKTI/kirilma-deneyi-tepe.csv"
RS="$KANIT_CIKTI/restart-deneyi.csv"; WM="$KANIT_CIKTI/watermark-deneyi.csv"
k3()  { echo "K3_LISTE=$1:11:0.5:$2 bash is/deney/p8/gecveri_kos.sh"; }
k2()  { echo "KONTROL_BELLEK=2g KADEME_LISTE='$1:$2:$3:$4:$5' bash is/deney/p8/tepe_kos.sh"; }
k1()  { echo "MOD=k1-tekrar K1_ETIKETLER=$1 bash is/deney/p8/kafka_kos.sh"; }
rr()  { echo "SIRA='$1' bash is/deney/restart/restart_kos.sh"; }
ww()  { echo "SIRA='$1' bash is/deney/watermark/watermark_kos.sh"; }

# 1) K3a  (sonra karar: kaçan ya da alarm_kaçan > 0 ise k3a-2,-3 hemen; değilse sona)
kalem k3a "$(k3 k3a 10)" "csv:$G:k3a"
# 2) minPartitions çifti (aynı yük ve tohum 1001..1006; mp0 önce, mp32 sonra)
kalem k2-t3-mp0  "$(k2 k2-t3-mp0 6 11000 1000 '--min-bolum;0')" "csv:$T:k2-t3-mp0"
kalem k2-t3-mp32 "$(k2 k2-t3-mp32 6 11000 1000 '')"            "csv:$T:k2-t3-mp32"
# 3) K3b +2, K1 +2
kalem k3b-2 "$(k3 k3b-2 15)" "csv:$G:k3b-2"
kalem k3b-3 "$(k3 k3b-3 15)" "csv:$G:k3b-3"
kalem k1-2  "$(k1 k1-2)"     "durum:$EK/../p8/durum.txt:TAMAM k1-2"
kalem k1-3  "$(k1 k1-3)"     "durum:$EK/../p8/durum.txt:TAMAM k1-3"
# 4) K2 t1b +2, t3 +2 (farklı tohum: tekrar 2 -> 2001.., tekrar 3 -> 3001..)
kalem k2-t1b-2 "$(k2 k2-t1b-2 2 4300 2000 '')"  "csv:$T:k2-t1b-2"
kalem k2-t1b-3 "$(k2 k2-t1b-3 2 4300 3000 '')"  "csv:$T:k2-t1b-3"
kalem k2-t3-2  "$(k2 k2-t3-2 6 11000 2000 '')"  "csv:$T:k2-t3-2"
kalem k2-t3-3  "$(k2 k2-t3-3 6 11000 3000 '')"  "csv:$T:k2-t3-3"
# 5) P6 R3, R4, R5 +2
for r in R3:r3 R4:r4 R5:r5; do d=${r%%:*}; t=${r##*:}
  for n in 2 3; do kalem $d-$n "$(rr "$d:$n:$d-$n:$t")" "csv:$RS:$d-$n"; done
done
# 6) P5 W=2 kart ve g30 +2 (kart/g30 dönüşümlü)
kalem W2-kart-2 "$(ww 'W2-kart-2:2:')"      "csv:$WM:W2-kart-2"
kalem W2-g30-2  "$(ww 'W2-g30-2:2:0.30')"   "csv:$WM:W2-g30-2"
kalem W2-kart-3 "$(ww 'W2-kart-3:2:')"      "csv:$WM:W2-kart-3"
kalem W2-g30-3  "$(ww 'W2-g30-3:2:0.30')"   "csv:$WM:W2-g30-3"
# 7) K3a +2 (zaman kalırsa; kaçan > 0 çıkarsa 1. kalemin hemen ardına alınır)
kalem k3a-2 "$(k3 k3a-2 10)" "csv:$G:k3a-2"
kalem k3a-3 "$(k3 k3a-3 10)" "csv:$G:k3a-3"

if [ "$SMOKE" = "1" ]; then
  KALEMLER=()
  kalem dm-wm "MOD=duman DUMAN_ETIKET=dm-wm bash is/deney/watermark/watermark_kos.sh" "dosya:deney_cikti/watermark/dm-wm/tamam"
  kalem dm-r3 "MOD=duman SIRA='R3:1:dm-r3:r3' bash is/deney/restart/restart_kos.sh" "dosya:deney_cikti/restart/dm-r3/tamam"
  kalem dm-r4 "MOD=duman SIRA='R4:1:dm-r4:r4' bash is/deney/restart/restart_kos.sh" "dosya:deney_cikti/restart/dm-r4/tamam"
  kalem dm-r5 "MOD=duman SIRA='R5:1:dm-r5:r5' bash is/deney/restart/restart_kos.sh" "dosya:deney_cikti/restart/dm-r5/tamam"
fi

if [ "$DRY" = "1" ]; then
  echo "son baslatma: $(date -d @$SON '+%F %T %z') (simdi $(date '+%F %T %z'))"
  for k in "${KALEMLER[@]}"; do echo "${k%%|*}  =>  $(echo "$k" | cut -d'|' -f2)"; done
  exit 0
fi

dogrula() { # $1 = doğrulama tanımı
  IFS=: read -r tur a b <<< "$1"
  case "$tur" in
    csv) csv_var "$a" "$b" ;;
    durum) grep -q "$b" "$a" ;;
    dosya) [ -f "$a" ] ;;
  esac
}

k3a_karar() { # k3a sonrası: kaçan>0 ya da alarm_kaçan>0 ise k3a-2,-3'ü öne al
  python - "$G" <<'EOF'
import csv, sys
r = [x for x in csv.DictReader(open(sys.argv[1], encoding="utf-8")) if x["etiket"] == "k3a"]
if not r: print("belirsiz"); sys.exit()
x = r[-1]
print("oncelik" if int(x["kacan"] or 0) > 0 or int(x["alarm_kacan"] or 0) > 0 else "sona")
EOF
}

deneme_bir() { # $1 kalem kaydı, $2 sonek ("" | r | rr): 0 tamam, 1 hata, 4 DELTA_TABLE_NOT_FOUND (etiket değiştirip yeniden denenebilir)
  local ad=${1%%|*} rest=${1#*|}; local komut=${rest%%|*}; local dog=${rest#*|} sonek=$2
  local lab=$ad
  if [ -n "$sonek" ]; then lab=$ad$sonek; komut=${komut//$ad/$lab}; dog=${dog//:$ad/:$lab}; dog=${dog//TAMAM $ad/TAMAM $lab}; dog=${dog//\/$ad\//\/$lab\/}; fi
  temizlik_arasi
  local i ok=0
  for i in 1 2 3; do ( on_kontrol ) >/dev/null 2>&1 && { ok=1; break; }; sleep 60; done
  [ $ok = 1 ] || { dur "HATA $lab: on kontrol (kafka/disk/surec) basarisiz"; return 1; }
  local B; B=$(date +%s)
  dur "BASLA $lab :: $komut"
  durum_yaz "$lab basladi $(simdi) (kuyruk pid $$)"
  bash -c "$komut" > $EK/$lab.out 2>&1 &
  local PID=$! erken=0
  while kill -0 $PID 2>/dev/null; do
    sleep 10
    # silinmiş/eksik Delta tablosu (duman koşularında görüldü): akış ilk veri yığınında ölür; betik beklemesin diye ağacı öldür
    if grep -qs 'DELTA_TABLE_NOT_FOUND' deney_cikti/*/$lab/spark*.out; then
      erken=1; dur "ERKEN HATA $lab: DELTA_TABLE_NOT_FOUND; betik agaci sonlandiriliyor"
      taskkill //F //T //PID "$(cat /proc/$PID/winpid 2>/dev/null)" >/dev/null 2>&1 || kill -9 $PID 2>/dev/null
      break
    fi
  done
  wait $PID 2>/dev/null; local rc=$?
  if [ $erken = 0 ] && [ $rc = 0 ] && dogrula "$dog"; then
    touch $EK/tamam/$ad; rm -f $EK/hata/$ad
    dur "TAMAM $lab ($(( $(date +%s) - B )) s)"
    durum_yaz "$lab tamam $(simdi); sirada: sonraki kalem (bkz deney_cikti/ek/durum.txt)"
    return 0
  fi
  [ $erken = 1 ] && return 4
  dur "HATA $lab: cikis kodu $rc, dogrulama yok (bkz $EK/$lab.out ve p8|restart|watermark durum dosyalari)"
  return 1
}

calistir() { # kalem kaydı; 0 = tamam, 1 = hata, 2 = kırpıldı. Etiket sonuna r/rr eklenerek en çok 3 deneme
  local ad=${1%%|*}
  [ -f $EK/tamam/$ad ] && return 0
  if [ "$(date +%s)" -ge "$SON" ]; then dur "KIRPILDI $ad: son baslatma siniri gecti"; return 2; fi
  local sn rc
  for sn in "" r rr; do
    deneme_bir "$1" "$sn"; rc=$?
    [ $rc = 0 ] && return 0
    [ $rc = 4 ] || break
    [ "$(date +%s)" -ge "$SON" ] && break
  done
  touch $EK/hata/$ad
  durum_yaz "$ad HATA $(simdi); kuyruk sonraki kaleme gecti"
  return 1
}

dur "EK KUYRUK BASLADI (pid $$) son baslatma $(date -d @$SON '+%F %T %z')"
SIRA_K=("${KALEMLER[@]}")
for pas in 1 2; do
  for k in "${SIRA_K[@]}"; do
    ad=${k%%|*}
    [ $pas = 2 ] && [ ! -f $EK/hata/$ad ] && continue   # 2. geçiş: yalnız hata veren kalemleri bir kez daha dene
    calistir "$k"; rc=$?
    if [ "$ad" = "k3a" ] && [ $rc = 0 ] && [ $pas = 1 ]; then
      kr=$(k3a_karar); dur "K3a karar: $kr (kacan/alarm_kacan > 0 ise tekrarlar kuyrugun basina)"
      if [ "$kr" = "oncelik" ]; then
        for t in k3a-2 k3a-3; do for kk in "${KALEMLER[@]}"; do [ "${kk%%|*}" = $t ] && calistir "$kk"; done; done
      fi
    fi
  done
done
temizlik_arasi
dur "EK KUYRUK BITTI: tamam=$(ls $EK/tamam | wc -l) hata=$(ls $EK/hata | wc -l)"
durum_yaz "kuyruk bitti $(simdi): tamam $(ls $EK/tamam | tr '\n' ' ')| hata/kirpildi: bkz deney_cikti/ek/durum.txt; sonraki adim: ek_ekle.py ile kanit/ aktarimi, rapor, PR"
rm -f $EK/kuyruk.pid
