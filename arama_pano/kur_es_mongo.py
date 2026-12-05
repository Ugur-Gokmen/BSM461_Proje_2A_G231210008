# -*- coding: utf-8 -*-
"""Elasticsearch indeks şablonlarını ve MongoDB koleksiyonlarını KURAR (Z6, Z9 — Kişi 3).

Tekrar tekrar çalıştırılabilir (idempotent): var olan şablon/pipeline/politika güncellenir,
koleksiyon varsa doğrulayıcısı collMod ile yenilenir, indeksler eksikse eklenir.

  docker compose --profile arama --profile pano --profile servis up -d
  docker compose exec araclar python arama_pano/kur_es_mongo.py
  docker compose exec araclar python arama_pano/kur_es_mongo.py --ornek 1000   # + 1.000 örnek maskeli log
  docker compose exec araclar python arama_pano/kur_es_mongo.py --sadece es    # yalnızca Elasticsearch

Bilgisayarınızdan (kapsayıcı dışından) çalıştırmak için:
  ES_ADRES=http://localhost:9200 MONGO_ADRES=mongodb://localhost:27017 python arama_pano/kur_es_mongo.py
"""
import argparse
import json
import os
import random
import sys
from datetime import datetime, timedelta, timezone

BURASI = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BURASI)
sys.path.insert(0, os.path.join(BURASI, "..", "araclar"))

import sozlesme as S  # noqa: E402

ES_ADRES = os.environ.get("ES_ADRES", "http://elasticsearch:9200")
MONGO_ADRES = os.environ.get("MONGO_ADRES", "mongodb://mongo:27017")


def json_oku(ad):
    with open(os.path.join(BURASI, ad), encoding="utf-8") as f:
        return json.load(f)


# ─────────────────────────────────────────────────────────── Elasticsearch
def es_kur(es, sema):
    for ad, govde in sema["ilm_politikalari"].items():
        es.ilm.put_lifecycle(name=ad, policy=govde["policy"])
        print(f"  ✓ ILM politikası      {ad}")
    for ad, govde in sema["ingest_pipelines"].items():
        es.ingest.put_pipeline(id=ad, description=govde["description"],
                               processors=govde["processors"], on_failure=govde.get("on_failure"))
        print(f"  ✓ ingest pipeline     {ad}")
    for ad, govde in sema["indeks_sablonlari"].items():
        es.indices.put_index_template(name=ad, index_patterns=govde["index_patterns"],
                                      priority=govde["priority"], template=govde["template"],
                                      meta=govde.get("_meta"))
        print(f"  ✓ indeks şablonu      {ad:<18} → {', '.join(govde['index_patterns'])}")


def es_ornek_yukle(es, adet):
    """Kitin üreticisiyle `adet` adet temiz log üretip sozlesme.es_log_belgesi() ile ES'e yazar."""
    from elasticsearch import helpers
    from kvkk_ve_kalite import kayit_gecerli_mi_python
    from uretici import uretec, zaman_damgasi

    r = random.Random(461)
    olay = uretec("log", r)
    simdi = datetime.now(timezone.utc)
    eylemler = []
    for i in range(adet):
        an = simdi - timedelta(seconds=(adet - i) * 0.5)
        o = olay(an)
        o = {"olay_zamani": zaman_damgasi(an), **o}
        if kayit_gecerli_mi_python(o):
            eylemler.append(S.es_log_belgesi(o, kaynak="ornek"))
    # tekrar gönderimi taklit et: ilk 10 belge ikinci kez → belge sayısı ARTMAMALI (idempotent _id)
    eylemler += eylemler[:10]
    ok, _ = helpers.bulk(es, eylemler)
    es.indices.refresh(index=S.ES_LOG_DESEN)
    sayi = es.count(index=S.ES_LOG_DESEN)["count"]
    print(f"  ✓ {ok} yazım (10'u bilinçli tekrar) → {S.ES_LOG_DESEN} içinde {sayi} belge")


def es_ozet(es):
    for desen in (S.ES_LOG_DESEN, S.ES_ALARM_DESEN, S.ES_YAVAS_DESEN):
        indeksler = es.indices.get(index=desen, ignore_unavailable=True, allow_no_indices=True)
        print(f"  {desen:<20} {len(indeksler)} indeks")


# ─────────────────────────────────────────────────────────── MongoDB
def mongo_kur(istemci, sema):
    from pymongo import ASCENDING, DESCENDING, IndexModel  # noqa: F401
    db = istemci[sema["veritabani"]]
    mevcut = set(db.list_collection_names())
    for ad, tanim in sema["koleksiyonlar"].items():
        if ad in mevcut:
            db.command({"collMod": ad, "validator": tanim["validator"],
                        "validationLevel": "strict", "validationAction": "error"})
            islem = "güncellendi"
        else:
            db.create_collection(ad, validator=tanim["validator"],
                                 validationLevel="strict", validationAction="error")
            islem = "oluşturuldu"
        modeller = []
        for ix in tanim["indeksler"]:
            ek = {"expireAfterSeconds": ix["expireAfterSeconds"]} if "expireAfterSeconds" in ix else {}
            modeller.append(IndexModel([tuple(k) for k in ix["anahtarlar"]], name=ix["ad"], **ek))
        db[ad].create_indexes(modeller)
        print(f"  ✓ koleksiyon {ad:<18} {islem} · {len(modeller)} indeks")


def mongo_ozet(istemci, sema):
    db = istemci[sema["veritabani"]]
    for ad in sema["koleksiyonlar"]:
        print(f"  {ad:<18} {db[ad].estimated_document_count()} belge · indeksler: "
              f"{', '.join(sorted(db[ad].index_information()))}")


def main():
    ap = argparse.ArgumentParser(description="ES indeks şablonları + MongoDB koleksiyonları kurulumu")
    ap.add_argument("--sadece", choices=["es", "mongo"], default=None)
    ap.add_argument("--ornek", type=int, default=0, help="ES'e yazılacak örnek maskeli log sayısı")
    a = ap.parse_args()

    if a.sadece in (None, "es"):
        from elasticsearch import Elasticsearch
        es = Elasticsearch(ES_ADRES, request_timeout=30)
        print(f"Elasticsearch ({ES_ADRES}) sürüm {es.info()['version']['number']}")
        es_kur(es, json_oku("es_mapping.json"))
        if a.ornek:
            es_ornek_yukle(es, a.ornek)
        es_ozet(es)

    if a.sadece in (None, "mongo"):
        from pymongo import MongoClient
        istemci = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)
        print(f"MongoDB ({MONGO_ADRES}) sürüm {istemci.server_info()['version']}")
        sema = json_oku("mongo_sema.json")
        mongo_kur(istemci, sema)
        mongo_ozet(istemci, sema)


if __name__ == "__main__":
    main()
