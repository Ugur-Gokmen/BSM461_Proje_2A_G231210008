#!/bin/bash
cd "$(dirname "${BASH_SOURCE[0]:-$0}")/../../.." || exit 1
KANIT_CIKTI="${KANIT_CIKTI:-deney_cikti/kanit}"; mkdir -p "$KANIT_CIKTI"
export MSYS_NO_PATHCONV=1
D=deney_cikti/buyuk-patlama
simdi() { date -u +%Y-%m-%dT%H:%M:%SZ; }
for i in $(seq 1 80); do
  sleep 3
  docker compose exec -T araclar python is/deney/watermark/yardimci.py ilk-yigin /kit/$D/ilerleme.jsonl >/dev/null 2>&1 && break
done
echo "$(simdi) ilk yigin geldi" >> $D/durum.txt
# verilen UTC saatine kadar 200/s, sonra 10/s kuyruk
HEDEF=$(date -u -d "${1:?kullanım: kos.sh \"YYYY-MM-DD HH:MM:SS\" (UTC, 200 olay/s bitişi)}" +%s)
KALAN=$(( HEDEF - $(date +%s) ))
echo "$(simdi) uretici 200/s basliyor kalan=${KALAN}s" >> $D/durum.txt
docker compose exec -T araclar timeout $KALAN python araclar/uretici.py --grup G231210008 --sablon log --hiz 200 > $D/uretici-200.out 2>&1
echo "$(simdi) uretici 200 bitti" >> $D/durum.txt
docker compose exec -T araclar timeout 1800 python araclar/uretici.py --grup G231210008 --sablon log --hiz 10 > $D/uretici-10.out 2>&1
echo "$(simdi) uretici 10 bitti" >> $D/durum.txt
