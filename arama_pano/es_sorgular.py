# -*- coding: utf-8 -*-
"""Z9 — Elasticsearch: analizör karşılaştırması + arama + toplama sorguları (Kişi 3).

Önce: kur_es_mongo.py (şablonlar) ve es_yukle.py (veri). Çıktı: kanit/es-sorgu.txt
  docker compose exec araclar python arama_pano/es_sorgular.py

Bölümler
  A. Analizör karşılaştırması: aynı arama, farklı analizörlü alt alanlarda kaç sonuç getiriyor?
  B. Arama Senaryosu 1 — kritik hata ve yavaşlık teşhisi (bool filtre + terms + date_histogram)
  C. Arama Senaryosu 2 — bot / şüpheli istemci analizi (terms + alt toplama)
  D. Toplama — saatlik 5xx oranı ve en yavaş yol şablonları (percentiles)
"""
import io
import json
import os
import sys

BURASI = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BURASI)
import sozlesme as S  # noqa: E402

ES_ADRES = os.environ.get("ES_ADRES", "http://elasticsearch:9200")
CIKTI = os.path.join(BURASI, "..", "kanit", "es-sorgu.txt")
IDX = S.ES_LOG_DESEN

cikti = io.StringIO()


def yaz(*x):
    print(*x)
    print(*x, file=cikti)


def binlik(n):
    return f"{n:,}".replace(",", ".")


def js(d):
    return json.dumps(d, ensure_ascii=False, indent=2)


def sayi(es, sorgu):
    r = es.search(index=IDX, query=sorgu, size=0, track_total_hits=True)
    return r["hits"]["total"]["value"], r["took"]


def belirtecler(es, analizor, metin):
    r = es.indices.analyze(index=_bir_indeks(es), analyzer=analizor, text=metin)   # özel analizörler indekste tanımlı
    return [t["token"] for t in r["tokens"]]


_IDX_AD = None


def _bir_indeks(es):
    global _IDX_AD
    if _IDX_AD is None:
        _IDX_AD = sorted(es.indices.get(index=IDX))[-1]
    return _IDX_AD


def a_analizor(es):
    yaz("A. ANALİZÖR KARŞILAŞTIRMASI (aynı arama metni, farklı alan/analizör → kaç belge?)")
    yaz("-" * 100)
    yaz("Belirteçler (indices.analyze):")
    for analizor, metin in (("standard", "/api/stok/42"), ("yol_hiyerarsi", "/api/stok/42"),
                            ("yol_parca", "/api/stok/42"), ("standard", "/static/app.js"),
                            ("yol_parca", "/static/app.js"), ("standard", "Mozilla/5.0 (Windows NT 10.0)"),
                            ("ajan_analiz", "Mozilla/5.0 (Windows NT 10.0)")):
        yaz(f"  {analizor:<14} {metin:<32} → {belirtecler(es, analizor, metin)}")
    yaz("")
    karsilastirmalar = [
        ("'/api/stok' alt ağacı", [
            ("keyword (yol, term)", {"term": {"yol": "/api/stok"}}),
            ("standard (yol.std, match)", {"match": {"yol.std": "/api/stok"}}),
            ("standard (yol.std, match_phrase)", {"match_phrase": {"yol.std": "/api/stok"}}),
            ("özel yol_hiyerarsi (yol.hiyerarsi)", {"match": {"yol.hiyerarsi": "/api/stok"}}),
        ]),
        ("'js' (dosya uzantısı)", [
            ("standard (yol.std)", {"match": {"yol.std": "js"}}),
            ("özel yol_parca (yol.parca)", {"match": {"yol.parca": "js"}}),
        ]),
        ("'odeme' kelimesi", [
            ("keyword (yol, term)", {"term": {"yol": "odeme"}}),
            ("keyword (yol, term '/odeme')", {"term": {"yol": "/odeme"}}),
            ("standard (yol.std)", {"match": {"yol.std": "odeme"}}),
            ("özel yol_parca (yol.parca)", {"match": {"yol.parca": "odeme"}}),
        ]),
    ]
    for baslik, liste in karsilastirmalar:
        yaz(f"Arama: {baslik}")
        for ad, q in liste:
            n, took = sayi(es, q)
            yaz(f"  {ad:<38} {binlik(n):>10} belge  ({took} ms)  sorgu={json.dumps(q, ensure_ascii=False)}")
        yaz("")
    # standard analizör /api/stok sorgusunda /api/arama'yı da getiriyor mu? (yanlış pozitif)
    q = {"bool": {"must": [{"match": {"yol.std": "/api/stok"}}], "must_not": [{"prefix": {"yol": "/api/stok"}}]}}
    n, _ = sayi(es, q)
    yaz(f"  → standard 'match /api/stok' sonucundaki yanlış pozitif (yolu /api/stok ile BAŞLAMAYAN): {binlik(n)} belge")
    yaz("")


def zaman_araligi(es):
    r = es.search(index=IDX, size=0, aggs={"en_son": {"max": {"field": "olay_zamani"}},
                                          "en_eski": {"min": {"field": "olay_zamani"}}})
    return r["aggregations"]["en_eski"]["value_as_string"], r["aggregations"]["en_son"]["value_as_string"]


def b_senaryo1(es, bitis):
    from datetime import timedelta
    # Not: alanın format'ı "strict_date_optional_time||epoch_millis" olduğu için "<tarih>||-3d" tarih
    # matematiği yanlış ayrıştırılıyor; başlangıç Python'da hesaplanır.
    baslangic = S.iso(S._zaman(bitis) - timedelta(days=3))
    yaz("B. ARAMA SENARYOSU 1 — Kritik hata ve yavaşlık teşhisi")
    yaz("-" * 100)
    govde = {
        "size": 5,
        "track_total_hits": True,
        "query": {"bool": {"filter": [
            {"range": {"olay_zamani": {"gte": baslangic, "lte": bitis}}},
            {"range": {"durum": {"gte": 500, "lte": 599}}},
            {"range": {"sure_ms": {"gte": 1000}}},
            {"match": {"yol.parca": "odeme sepet"}},
        ]}},
        "sort": [{"sure_ms": "desc"}],
        "_source": ["olay_zamani", "yol", "durum", "sure_ms", "ip_maskeli", "kurum_turu"],
        "aggs": {
            "en_cok_yol": {"terms": {"field": "yol_sablon", "size": 5}},
            "saatlik": {"date_histogram": {"field": "olay_zamani", "fixed_interval": "6h"}},
        },
    }
    yaz("Sorgu: son 3 gün · durum 500–599 · sure_ms ≥ 1000 · yol 'odeme' ya da 'sepet' içeriyor")
    yaz(js(govde))
    r = es.search(index=IDX, **govde)
    yaz(f"\nSonuç: {binlik(r['hits']['total']['value'])} belge ({r['took']} ms). En yavaş 5:")
    for h in r["hits"]["hits"]:
        s = h["_source"]
        yaz(f"  {s['olay_zamani']}  {s['yol']:<10} {s['durum']}  {s['sure_ms']:>8.1f} ms  {s['ip_maskeli']:<16} {s.get('kurum_turu')}")
    yaz("Toplama — yol şablonuna göre:", {b["key"]: b["doc_count"] for b in r["aggregations"]["en_cok_yol"]["buckets"]})
    yaz("Toplama — 6 saatlik dilimler (ilk 6):",
        [(b["key_as_string"][:16], b["doc_count"]) for b in r["aggregations"]["saatlik"]["buckets"][:6]])
    yaz("")


def c_senaryo2(es):
    yaz("C. ARAMA SENARYOSU 2 — Bot / şüpheli istemci analizi")
    yaz("-" * 100)
    govde = {
        "size": 0,
        "track_total_hits": True,
        "query": {"bool": {"should": [{"term": {"bot_mu": True}}, {"match": {"ajan": "googlebot curl"}}],
                           "minimum_should_match": 1}},
        "aggs": {
            "ajan": {"terms": {"field": "ajan.keyword", "size": 5}},
            "ip_bloklari": {"terms": {"field": "ip_maskeli", "size": 5},
                            "aggs": {"kurum": {"terms": {"field": "kurum_turu", "size": 1}},
                                     "durum": {"terms": {"field": "durum_sinifi", "size": 4}}}},
            "yol_turu": {"terms": {"field": "yol_sablon", "size": 3}},
        },
    }
    yaz(js(govde))
    r = es.search(index=IDX, **govde)
    toplam = es.count(index=IDX)["count"]
    bot = r["hits"]["total"]["value"]
    yaz(f"\nSonuç: {binlik(bot)} bot isteği / {binlik(toplam)} toplam = %{100 * bot / toplam:.2f} ({r['took']} ms)")
    yaz("Ajan:", {b["key"]: b["doc_count"] for b in r["aggregations"]["ajan"]["buckets"]})
    yaz("Botların taradığı yollar:", {b["key"]: b["doc_count"] for b in r["aggregations"]["yol_turu"]["buckets"]})
    yaz("En çok bot isteği atan /24 blokları:")
    for b in r["aggregations"]["ip_bloklari"]["buckets"]:
        kurum = b["kurum"]["buckets"][0]["key"] if b["kurum"]["buckets"] else "-"
        yaz(f"  {b['key']:<16} {binlik(b['doc_count']):>8}  kurum={kurum:<13} "
            f"durum={ {d['key']: d['doc_count'] for d in b['durum']['buckets']} }")
    yaz("")


def d_toplama(es):
    yaz("D. TOPLAMA SORGUSU — saatlik 5xx oranı ve en yavaş yol şablonları")
    yaz("-" * 100)
    govde = {
        "size": 0,
        "aggs": {
            "saat": {
                "date_histogram": {"field": "olay_zamani", "calendar_interval": "1d"},
                "aggs": {"hata_5xx": {"filter": {"term": {"durum_sinifi": "5xx"}}},
                         "oran": {"bucket_script": {"buckets_path": {"h": "hata_5xx._count", "t": "_count"},
                                                    "script": "100.0 * params.h / params.t"}}},
            },
            "yavas_yollar": {
                "terms": {"field": "yol_sablon", "size": 10, "order": {"p95.95": "desc"}},
                "aggs": {"p95": {"percentiles": {"field": "sure_ms", "percents": [95]}},
                         "ort": {"avg": {"field": "sure_ms"}}},
            },
        },
    }
    yaz(js(govde))
    r = es.search(index=IDX, **govde)
    yaz(f"\nSonuç ({r['took']} ms). Günlük istek ve 5xx oranı:")
    for b in r["aggregations"]["saat"]["buckets"]:
        yaz(f"  {b['key_as_string'][:10]}  {binlik(b['doc_count']):>9} istek  5xx %{b['oran']['value']:.2f}")
    yaz("En yavaş 10 yol şablonu (p95'e göre):")
    for b in r["aggregations"]["yavas_yollar"]["buckets"]:
        yaz(f"  {b['key']:<16} p95 {b['p95']['values']['95.0']:>8.1f} ms · ort {b['ort']['value']:>7.1f} ms · "
            f"{binlik(b['doc_count']):>9} istek")
    yaz("")


def main():
    from elasticsearch import Elasticsearch
    es = Elasticsearch(ES_ADRES, request_timeout=60)
    toplam = es.count(index=IDX)["count"]
    if not toplam:
        raise SystemExit("web-loglari-* boş: önce arama_pano/es_yukle.py")
    bas, son = zaman_araligi(es)
    yaz(f"Z9 — ELASTICSEARCH SORGULARI · ES {es.info()['version']['number']} · {IDX}: {binlik(toplam)} belge · "
        f"{bas[:10]} … {son[:10]}")
    yaz("=" * 100)
    a_analizor(es)
    b_senaryo1(es, son)
    c_senaryo2(es)
    d_toplama(es)
    with open(CIKTI, "w", encoding="utf-8") as f:
        f.write(cikti.getvalue())
    print(f"✓ {os.path.abspath(CIKTI)}")


if __name__ == "__main__":
    main()
