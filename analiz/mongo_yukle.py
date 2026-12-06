# -*- coding: utf-8 -*-
"""Z6 — Toplu iş özetlerini (Delta) MongoDB servis deposuna yükler (Kişi 3).

  s3a://tablolar/log_ozet_saatlik   → bsm461.saatlik_analiz     (Toplu Soru 1)
  s3a://tablolar/log_ozet_hata_yol  → bsm461.yol_saglik_ozeti   (Toplu Soru 2)

Önce: is/toplu_is.py çalışmış ve arama_pano/kur_es_mongo.py ile koleksiyonlar kurulmuş olmalı.
  docker compose exec araclar python analiz/mongo_yukle.py

Yazım replace_one(upsert) ile ve deterministik _id ile yapılır (arama_pano/sozlesme.py):
aynı Delta sürümünü iki kez yüklemek belge sayısını değiştirmez. Yükleme sonunda, yeni Delta
sürümünde artık bulunmayan eski belgeler silinir (delta_surum'u eski olanlar).
"""
import os
import sys
import time
from datetime import datetime, timezone

KOK = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(KOK, "arama_pano"))
sys.path.insert(0, os.path.join(KOK, "araclar"))

import sozlesme as S  # noqa: E402
from delta_oku import delta_tablo_oku  # noqa: E402

MONGO_ADRES = os.environ.get("MONGO_ADRES", "mongodb://mongo:27017")
SAATLIK = "s3a://tablolar/log_ozet_saatlik"
HATA_YOL = "s3a://tablolar/log_ozet_hata_yol"


def _sayi(x):
    return int(x) if x is not None else 0


def saatlik_belgeleri(satirlar, surum, simdi):
    for r in satirlar:
        yield {"_id": S.saatlik_id(r["tr_saat"], r["kurum_turu"]),
               "tr_saat": int(r["tr_saat"]), "kurum_turu": r["kurum_turu"],
               "istek_sayisi": _sayi(r["istek_sayisi"]), "hata_4xx_5xx": _sayi(r["hata_4xx_5xx"]),
               "hata_5xx": _sayi(r["hata_5xx"]), "ort_sure_ms": float(r["ort_sure_ms"]),
               "hata_orani_yuzde": float(r["hata_orani_yuzde"]),
               "kaynak_tablo": SAATLIK, "delta_surum": surum, "yuklenme_zamani": simdi}


def yol_saglik_belgeleri(satirlar, surum, simdi):
    for r in satirlar:
        yield {"_id": S.yol_saglik_id(r["yol"], r["yontem"], r["ulke"], r["kurum_turu"]),
               "yol": r["yol"], "yontem": r["yontem"], "ulke": r["ulke"], "kurum_turu": r["kurum_turu"],
               "hata_sayisi": _sayi(r["hata_sayisi"]), "toplam_sure_ms": float(r["toplam_sure_ms"]),
               "ort_sure_ms": float(r["ort_sure_ms"]),
               "kaynak_tablo": HATA_YOL, "delta_surum": surum, "yuklenme_zamani": simdi}


def yukle(db, koleksiyon, delta_yolu, donustur):
    from pymongo import ReplaceOne
    from pymongo.write_concern import WriteConcern
    t0 = time.perf_counter()
    tablo, surum = delta_tablo_oku(delta_yolu)
    satirlar = tablo.to_pylist()
    simdi = datetime.now(timezone.utc)
    kol = db.get_collection(koleksiyon, write_concern=WriteConcern(w="majority", j=True))
    islemler = [ReplaceOne({"_id": b["_id"]}, b, upsert=True) for b in donustur(satirlar, surum, simdi)]
    sonuc = kol.bulk_write(islemler, ordered=False) if islemler else None
    silinen = kol.delete_many({"kaynak_tablo": delta_yolu, "delta_surum": {"$ne": surum}}).deleted_count
    sure = time.perf_counter() - t0
    print(f"  ✓ {koleksiyon:<18} ← {delta_yolu} (Delta v{surum}): {len(islemler)} satır · "
          f"yeni {sonuc.upserted_count if sonuc else 0} · güncellenen {sonuc.modified_count if sonuc else 0} · "
          f"eski sürümden silinen {silinen} · {sure:.2f} s · koleksiyonda {kol.count_documents({})} belge")


def main():
    from pymongo import MongoClient
    db = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)[S.MONGO_DB]
    print(f"MongoDB {MONGO_ADRES} → {S.MONGO_DB}")
    yukle(db, S.MONGO_SAATLIK_ANALIZ, SAATLIK, saatlik_belgeleri)
    yukle(db, S.MONGO_YOL_SAGLIK, HATA_YOL, yol_saglik_belgeleri)


if __name__ == "__main__":
    main()
