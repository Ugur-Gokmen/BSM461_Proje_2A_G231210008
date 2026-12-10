# -*- coding: utf-8 -*-
"""ES yoklayıcısı (git dışı): log-alarmlar-*'daki her (alarm_id, aşama) çiftinin İLK görüldüğü anı JSONL'e yazar.
Her saniye tam tarama (belge sayısı küçük). Çıktı: deney_cikti/p7/gozlem.jsonl (alarm_id yol adı içerir, IP içermez)."""
import json, os, sys, time
sys.path.insert(0, "/kit/araclar")
from elasticsearch import Elasticsearch
from ortak import ES_ADRES
cikti = sys.argv[1] if len(sys.argv) > 1 else "/kit/deney_cikti/p7/gozlem.jsonl"
es = Elasticsearch(ES_ADRES, request_timeout=20)
gorulen = set()
while True:
    t = time.time()
    try:
        r = es.search(index="log-alarmlar-*", size=10000, ignore_unavailable=True, allow_no_indices=True,
                      source=["alarm_id", "alarm_asamasi", "parti_id"], query={"terms": {"alarm_asamasi": ["on", "kesin", "geri_cekildi"]}})   # yalnızca alarm aşamaları: 10.000 sınırına takılmasın
        yeni = []
        for h in r["hits"]["hits"]:
            s = h["_source"]
            k = (s["alarm_id"], s.get("alarm_asamasi"), s.get("parti_id"))
            if k not in gorulen:
                gorulen.add(k)
                yeni.append({"gorulme": t, "alarm_id": k[0], "asama": k[1], "parti_id": k[2]})
        if yeni:
            with open(cikti, "a", encoding="utf-8", newline="\n") as f:
                for y in yeni:
                    f.write(json.dumps(y, ensure_ascii=False) + "\n")
    except Exception as h:
        pass
    time.sleep(max(0.0, 1.0 - (time.time() - t)))
