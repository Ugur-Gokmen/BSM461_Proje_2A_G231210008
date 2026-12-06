# -*- coding: utf-8 -*-
"""Z9 — Toplu hattın KVKK maskeli Delta tablosunu (s3a://tablolar/log) Elasticsearch'e yükler (Kişi 3).

Kibana panosu ve arama sorguları, akış hattı (Kişi 2) devreye girmeden önce de 14 günlük geçmiş veriyle
çalışabilsin diye. Belgeler sozlesme.es_log_belgesi() ile (kaynak="toplu") üretilir; _id deterministik
olduğu için betik ikinci kez çalışırsa belge sayısı ARTMAZ, aynı belgelerin üzerine yazılır.

  docker compose exec araclar python arama_pano/es_yukle.py              # tüm günler (~3M belge)
  docker compose exec araclar python arama_pano/es_yukle.py --gun 2      # yalnızca son 2 gün
"""
import argparse
import os
import sys
import time

BURASI = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BURASI)
sys.path.insert(0, os.path.join(BURASI, "..", "araclar"))

import sozlesme as S  # noqa: E402
from delta_oku import bolum_degerleri, delta_tablo_oku  # noqa: E402

ES_ADRES = os.environ.get("ES_ADRES", "http://elasticsearch:9200")
TABLO = "s3a://tablolar/log"
SUTUNLAR = ["olay_zamani", "ip_maskeli", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan",
            "ulke", "kurum_turu", "tarih"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gun", type=int, default=0, help="yalnızca son N gün (0 = hepsi)")
    ap.add_argument("--is-parcacigi", type=int, default=2)
    ap.add_argument("--parti", type=int, default=5000)
    a = ap.parse_args()

    from elasticsearch import Elasticsearch, helpers
    es = Elasticsearch(ES_ADRES, request_timeout=120)
    if not es.indices.exists_index_template(name=S.ES_LOG_ONEK):
        raise SystemExit("Önce: python arama_pano/kur_es_mongo.py (indeks şablonu yok)")

    gunler = bolum_degerleri(TABLO, "tarih")
    if a.gun:
        gunler = gunler[-a.gun:]
    print(f"{TABLO} → {S.ES_LOG_DESEN} · {len(gunler)} gün: {gunler[0]} … {gunler[-1]}")

    toplam, t_bas = 0, time.perf_counter()
    for gun in gunler:
        t0 = time.perf_counter()
        tablo, surum = delta_tablo_oku(TABLO, sutunlar=SUTUNLAR, filtre_bolum={"tarih": {gun}})
        eylemler = (S.es_log_belgesi(k, kaynak="toplu") for k in tablo.to_pylist())
        basarili = 0
        for ok, sonuc in helpers.parallel_bulk(es, eylemler, thread_count=a.is_parcacigi,
                                               chunk_size=a.parti, raise_on_error=False):
            if ok:
                basarili += 1
            elif basarili == 0:
                print("  ✗ ilk hata:", sonuc)
        toplam += basarili
        sure = time.perf_counter() - t0
        print(f"  {gun}: {basarili:,} / {tablo.num_rows:,} belge · {sure:.1f} s · "
              f"{basarili / sure:,.0f} belge/s (Delta v{surum})".replace(",", "."))
    es.indices.refresh(index=S.ES_LOG_DESEN)
    sure = time.perf_counter() - t_bas
    print(f"✓ {toplam:,} belge yazıldı · {sure:.1f} s · ort {toplam / sure:,.0f} belge/s · "
          f"{S.ES_LOG_DESEN} içinde {es.count(index=S.ES_LOG_DESEN)['count']:,} belge".replace(",", "."))


if __name__ == "__main__":
    main()
