#!/bin/bash
# koşu sonrası ölçümler (git dışı). Sıra: say → gecikme (tam yüklemeden ÖNCE) → idempotentlik (2 kez --tam)
cd "$(dirname "${BASH_SOURCE[0]:-$0}")/../../.." || exit 1
KANIT_CIKTI="${KANIT_CIKTI:-deney_cikti/kanit}"; mkdir -p "$KANIT_CIKTI"
export MSYS_NO_PATHCONV=1
D=deney_cikti/p7/ana
A="docker compose exec -T -e PYTHONIOENCODING=utf-8 araclar"
Y="python is/akis_es_mongo_yukleyici.py --deney-etiketi p7"
{
echo "== SAY (yukleyici --say) =="; $A $Y --say
echo; echo "== GECIKME (tam yuklemeden once) =="; $A python is/deney/p7/gecikme.py ana
echo; echo "== IDEMPOTENTLIK: --tam --tek-sefer x2 =="
echo "-- oncesi:"; $A python is/deney/p7/sayim_kisa.py
for i in 1 2; do
  echo "-- tam yukleme $i:"; $A $Y --tam --tek-sefer --durum-dosya /kit/deney_cikti/p7/ana/durum_tam.json
  $A python is/deney/p7/sayim_kisa.py
done
echo; echo "== SAY (tam yuklemelerden sonra) =="; $A $Y --say
} > $D/olcum.txt 2>&1
echo bitti >> $D/olcum.txt
