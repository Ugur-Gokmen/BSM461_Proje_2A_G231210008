# -*- coding: utf-8 -*-
"""Gecikme hesabı (git dışı; araclar'da çalışır). Yazmaz.
1) Alarm: her alarm satırı için, ilk ön alarmın verildiği yığının MERGE bitişi (ilerleme.jsonl, asama=merge_bitti)
   ile o alarm belgesinin ES'te ilk görüldüğü an (gozlem.jsonl, ilk görülen sürüm) arasındaki fark.
2) Olay: es_alinma_zamani − islem_zamani (Kafka zamanı), ES aggregation'ı ile."""
import json, statistics, sys
from datetime import datetime
sys.path.insert(0, "/kit/araclar"); sys.path.insert(0, "/kit/arama_pano")
from delta_oku import delta_tablo_oku
from elasticsearch import Elasticsearch
from ortak import ES_ADRES
import sozlesme as S

def ts(s): return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
D = sys.argv[1] if len(sys.argv) > 1 else "ana"
ET = sys.argv[2] if len(sys.argv) > 2 else "p7"
BASLA = sys.argv[3] if len(sys.argv) > 3 else None   # olay sorgusu için islem_zamani alt sınırı (ISO)
ilerleme = f"/kit/deney_cikti/p7/{D}/ilerleme.jsonl"; gozlem = f"/kit/deney_cikti/p7/{D}/gozlem.jsonl"
merge = {}
for satir in open(ilerleme, encoding="utf-8"):
    k = json.loads(satir)
    if k.get("tur") == "asama" and k.get("asama") == "merge_bitti":
        merge[k["batch"]] = ts(k["yazildi"])
ilk = {}
for satir in open(gozlem, encoding="utf-8"):
    g = json.loads(satir)
    # yalnızca ALARM aşamaları (on / kesin): belge daha önce NORMAL satırı olarak da vardı
    if g["asama"] in ("on", "kesin") and (g["alarm_id"] not in ilk or g["gorulme"] < ilk[g["alarm_id"]]["gorulme"]):
        ilk[g["alarm_id"]] = g
tablo, surum = delta_tablo_oku(f"s3a://tablolar/akis_deney/{ET}/akis_alarm"); satirlar = tablo.to_pylist()
farklar, yok = [], 0
for s in satirlar:
    if s["ilk_alarm_batch_id"] is None:
        continue
    aid = S.alarm_id_hesapla(s["yol"], s["pencere_baslangic"])
    if aid not in ilk or s["ilk_alarm_batch_id"] not in merge:
        yok += 1; continue
    farklar.append(ilk[aid]["gorulme"] - merge[s["ilk_alarm_batch_id"]])
    ayni_yigin = globals().get("ayni_yigin", 0) + (1 if ilk[aid]["parti_id"] == s["ilk_alarm_batch_id"] else 0)
def ozet(ad, d):
    if not d: print(ad, "örnek yok"); return
    d = sorted(d); p = lambda q: d[min(len(d) - 1, int(q * len(d)))]
    print(f"{ad}: n={len(d)} ort={statistics.mean(d):.2f} medyan={statistics.median(d):.2f} p95={p(.95):.2f} en_az={d[0]:.2f} en_cok={d[-1]:.2f}")
print(f"akis_alarm Delta sürüm {surum} · alarm (ön) satırı {len(farklar) + yok} · hesaplanamayan {yok}")
print(f"ilk ALARM belgesi aynı yığından (parti_id == ilk_alarm_batch_id): {globals().get('ayni_yigin', 0)} / {len(farklar)}")
ozet("ÖN ALARM  MERGE bitişi → ES'te ilk görülme (s)", farklar)
es = Elasticsearch(ES_ADRES, request_timeout=60)
r = es.search(index="web-loglari-*", size=0, query={"bool": {"filter": [{"term": {"kaynak": "akis"}}] + ([{"range": {"islem_zamani": {"gte": BASLA}}}] if BASLA else [])}}, aggs={
    "g": {"percentiles": {"percents": [50, 95, 99], "script": {"lang": "painless",
          "source": "doc['es_alinma_zamani'].value.toInstant().toEpochMilli() - doc['islem_zamani'].value.toInstant().toEpochMilli()"}}},
    "o": {"avg": {"script": {"lang": "painless", "source": "doc['es_alinma_zamani'].value.toInstant().toEpochMilli() - doc['islem_zamani'].value.toInstant().toEpochMilli()"}}},
    "m": {"max": {"script": {"lang": "painless", "source": "doc['es_alinma_zamani'].value.toInstant().toEpochMilli() - doc['islem_zamani'].value.toInstant().toEpochMilli()"}}},
    "n": {"value_count": {"field": "es_alinma_zamani"}}})
a = r["aggregations"]
print(f"OLAY  es_alinma_zamani − islem_zamani (s): n={a['n']['value']} ort={a['o']['value']/1000:.2f} p50={a['g']['values']['50.0']/1000:.2f} p95={a['g']['values']['95.0']/1000:.2f} p99={a['g']['values']['99.0']/1000:.2f} en_cok={a['m']['value']/1000:.2f}")
