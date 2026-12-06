# -*- coding: utf-8 -*-
"""Z11 — Kırılma deneyi 4: Elasticsearch yazma yükü ve bellek baskısı (Kişi 3).

Soru: Arama katmanı (ES) hangi yazma yükünde ve hangi bellek sınırında kırılır; kırılınca belirtisi ne olur
(429 reddi, bellek sigortası / circuit breaker, gecikme artışı)?

Düzenek
  • Yazma, panodaki gerçek veriye DOKUNMADAN ayrı bir deney indeksine yapılır: z11-es-deney. İndeks,
    web-loglari şablonunun ayarlarıyla (mapping, analizörler, ingest pipeline) birebir kurulur.
  • Kaynak: maskeli Delta tablosunun son günü (s3a://tablolar/log); her yazımda yeni _id verilir.
  • Yük basamakları: (paralel yazıcı × parti boyu) = 1×500, 2×2.000, 4×5.000, 8×10.000; her basamak 3 tur.
  • Her basamak sürerken ayrı bir iş parçacığı, panonun/servisin tipik sorgusunu (son 3 gün 5xx filtresi +
    yol şablonu kırılımı + p95) web-loglari-* üzerinde art arda çalıştırıp gecikmesini ölçer.
  • Ayrıca "ağır analitik sorgu" (14 gün × 1 dk date_histogram + percentiles + cardinality) 3 kez denenir.
  • Aynı betik iki kez çalıştırılır: normal heap (--asama yuk) ve kısılmış heap (--asama bellek).

  docker compose exec araclar python analiz/z11_es_kirilma.py --asama yuk
  (ES heap 256 MB ile yeniden başlatılır)  … --asama bellek
  docker compose exec araclar python analiz/z11_es_kirilma.py --rapor     # yalnızca txt/png/csv yeniden üret

Çıktılar: kanit/kirilma-deneyi-es.json (ham sonuç), kanit/kirilma-deneyi-es.txt, kanit/kirilma-deneyi-es.png,
          kanit/olcumler.csv içindeki Z11,es_* satırları.
"""
import argparse
import csv
import json
import os
import statistics
import sys
import threading
import time
from collections import Counter
from datetime import date, datetime, timedelta, timezone

KOK = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(KOK, "arama_pano"))
sys.path.insert(0, os.path.join(KOK, "araclar"))
import sozlesme as S  # noqa: E402

ES_ADRES = os.environ.get("ES_ADRES", "http://elasticsearch:9200")
DENEY_IDX = "z11-es-deney"
TABLO = "s3a://tablolar/log"
SUTUNLAR = ["olay_zamani", "ip_maskeli", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan", "ulke",
            "kurum_turu", "tarih"]
SEVIYELER = [(1, 500), (2, 2000), (4, 5000), (8, 10000)]   # (paralel yazıcı, parti boyu)
KANIT = os.path.join(KOK, "kanit")
JSON_YOL = os.path.join(KANIT, "kirilma-deneyi-es.json")
TXT_YOL = os.path.join(KANIT, "kirilma-deneyi-es.txt")
PNG_YOL = os.path.join(KANIT, "kirilma-deneyi-es.png")
OLCUMLER = os.path.join(KANIT, "olcumler.csv")
SINIR_MS = 200.0   # senaryo kartı p99 sınırı


def yuzdelik(d, p):
    if not d:
        return None
    s = sorted(d)
    k = (len(s) - 1) * p / 100
    a, b = int(k), min(int(k) + 1, len(s) - 1)
    return s[a] + (s[b] - s[a]) * (k - a)


def tr(x, o=0):
    return "-" if x is None else f"{x:,.{o}f}".replace(",", "X").replace(".", ",").replace("X", ".")


# ───────────────────────────────────────────────────────────── ES yardımcıları
def es_istemci(zaman_asimi=60):
    from elasticsearch import Elasticsearch
    return Elasticsearch(ES_ADRES, request_timeout=zaman_asimi, max_retries=0, retry_on_timeout=False)


def deney_indeksi_kur(es):
    if es.indices.exists(index=DENEY_IDX):
        es.indices.delete(index=DENEY_IDX)
    sim = es.indices.simulate_index_template(name=f"{S.ES_LOG_ONEK}-2099.01.01")["template"]
    ayar = sim["settings"].get("index", {})
    ayar.pop("lifecycle", None)
    es.indices.create(index=DENEY_IDX, settings={"index": ayar}, mappings=sim["mappings"])


def sayaclar(es):
    """Reddedilen yazma/arama işleri, bellek sigortası tetiklenmeleri, indeksleme baskısı redleri."""
    ns = es.nodes.stats(metric="breaker,indexing_pressure,thread_pool,jvm")["nodes"]
    d = next(iter(ns.values()))
    tp = d["thread_pool"]
    ip = d["indexing_pressure"]["memory"]["total"]
    return {
        "yazma_reddi": tp["write"]["rejected"],
        "arama_reddi": tp["search"]["rejected"],
        "sigorta": {k: v["tripped"] for k, v in d["breakers"].items()},
        "baski_reddi": ip.get("coordinating_rejections", 0) + ip.get("primary_rejections", 0)
                       + ip.get("replica_rejections", 0),
        "heap_kullanim_yuzde": d["jvm"]["mem"]["heap_used_percent"],
        "gc_eski_sayi": d["jvm"]["gc"]["collectors"]["old"]["collection_count"],
    }


def sayaclar_guvenli(es, deneme=60):
    """Heap doluyken ES istatistik isteklerini de reddedebilir (429); okunana kadar dener."""
    for _ in range(deneme):
        try:
            return sayaclar(es)
        except Exception:  # noqa: BLE001
            time.sleep(1)
    return None


def toparlanma(es, esik=75, azami_s=180):
    """Heap kullanımı eşiğin altına inip ES istekleri yeniden kabul edene kadar geçen süre (s)."""
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < azami_s:
        try:   # ölçüt: gerçek bir arama isteği yeniden kabul ediliyor ve heap eşiğin altında
            es.count(index=S.ES_LOG_DESEN)
            if sayaclar(es)["heap_kullanim_yuzde"] < esik:
                return round(time.perf_counter() - t0, 1)
        except Exception:  # noqa: BLE001
            pass
        time.sleep(1)
    return None


def fark(once, sonra):
    if once is None or sonra is None:
        return {"okunamadi": True}
    return {
        "yazma_reddi": sonra["yazma_reddi"] - once["yazma_reddi"],
        "arama_reddi": sonra["arama_reddi"] - once["arama_reddi"],
        "sigorta": {k: sonra["sigorta"][k] - once["sigorta"].get(k, 0) for k in sonra["sigorta"]
                    if sonra["sigorta"][k] - once["sigorta"].get(k, 0)},
        "baski_reddi": sonra["baski_reddi"] - once["baski_reddi"],
        "gc_eski": sonra["gc_eski_sayi"] - once["gc_eski_sayi"],
        "heap_son_yuzde": sonra["heap_kullanim_yuzde"],
    }


def hata_turu(e):
    ad = type(e).__name__
    bilgi = getattr(e, "info", None) or getattr(e, "body", None)
    if isinstance(bilgi, dict):
        err = bilgi.get("error", {})
        if isinstance(err, dict) and err.get("type"):
            return f"{getattr(e, 'status_code', getattr(e, 'meta', None) and e.meta.status)} {err['type']}"
    st = getattr(e, "status_code", None)  # noqa: E501 or (getattr(e, "meta", None) and getattr(e.meta, "status", None))
    return f"{st} {ad}" if st else ad


# ───────────────────────────────────────────────────────────── sorgular
def servis_sorgusu(bitis):
    bas = S.iso(S._zaman(bitis) - timedelta(days=3))
    return {"size": 0, "query": {"bool": {"filter": [
        {"range": {"olay_zamani": {"gte": bas, "lte": bitis}}},
        {"range": {"durum": {"gte": 500, "lte": 599}}}]}},
        "aggs": {"yol": {"terms": {"field": "yol_sablon", "size": 10},
                         "aggs": {"p95": {"percentiles": {"field": "sure_ms", "percents": [95]}}}}}}


def agir_sorgu(aralik="1m"):
    return {"size": 0, "aggs": {"dakika": {
        "date_histogram": {"field": "olay_zamani", "fixed_interval": aralik},
        "aggs": {"p": {"percentiles": {"field": "sure_ms", "percents": [50, 95, 99]}},
                 "ip": {"cardinality": {"field": "ip_maskeli"}}}}}}


class SorguOlcer(threading.Thread):
    """Arka planda servis sorgusunu art arda çalıştırıp gecikme ve hataları toplar."""

    def __init__(self, es, govde):
        super().__init__(daemon=True)
        self.es, self.govde = es, govde
        self.sureler, self.hatalar = [], Counter()
        self.dur = threading.Event()

    def run(self):
        while not self.dur.is_set():
            t0 = time.perf_counter()
            try:
                self.es.search(index=S.ES_LOG_DESEN, body=self.govde, request_cache=False)
                self.sureler.append((time.perf_counter() - t0) * 1000)
            except Exception as e:  # noqa: BLE001
                self.hatalar[hata_turu(e)] += 1
                time.sleep(0.05)


def bosta_sorgu(es, govde, adet=300):
    s = []
    for i in range(adet + 20):
        t0 = time.perf_counter()
        es.search(index=S.ES_LOG_DESEN, body=govde, request_cache=False)
        if i >= 20:
            s.append((time.perf_counter() - t0) * 1000)
    return s


# ───────────────────────────────────────────────────────────── yazma yükü
def kaynak_belgeler():
    from delta_oku import bolum_degerleri, delta_tablo_oku
    son_gun = bolum_degerleri(TABLO, "tarih")[-1]
    tablo, _ = delta_tablo_oku(TABLO, sutunlar=SUTUNLAR, filtre_bolum={"tarih": {son_gun}})
    return [S.es_log_belgesi(k, kaynak="toplu")["_source"] for k in tablo.to_pylist()], son_gun


def yaz(es, kaynak, adet, is_parcacigi, parti, etiket):
    from elasticsearch import helpers
    n = len(kaynak)

    def eylemler():
        for i in range(adet):
            yield {"_index": DENEY_IDX, "_id": f"{etiket}-{i}", "_source": kaynak[i % n]}

    basarili, durumlar = 0, Counter()
    t0 = time.perf_counter()
    for ok, bilgi in helpers.parallel_bulk(es, eylemler(), thread_count=is_parcacigi, chunk_size=parti,
                                           raise_on_error=False, raise_on_exception=False):
        if ok:
            basarili += 1
        else:
            b = next(iter(bilgi.values()))
            err = b.get("error")
            tur = err.get("type") if isinstance(err, dict) else (b.get("exception") and
                                                                 type(b["exception"]).__name__) or str(err)[:60]
            durumlar[f"{b.get('status', '?')} {tur}"] += 1
    sure = time.perf_counter() - t0
    return {"basarili": basarili, "basarisiz": adet - basarili, "sure_s": sure,
            "belge_s": basarili / sure if sure else 0, "hatalar": dict(durumlar)}


def asama_calistir(asama, adet, tekrar, agir_atla=False):
    es = es_istemci()
    bilgi = es.info()
    jvm = next(iter(es.nodes.info(metric="jvm")["nodes"].values()))["jvm"]["mem"]
    heap_mb = jvm["heap_max_in_bytes"] / 2**20
    toplam = es.count(index=S.ES_LOG_DESEN)["count"]
    son = es.search(index=S.ES_LOG_DESEN, size=0, aggs={"s": {"max": {"field": "olay_zamani"}}})
    bitis = son["aggregations"]["s"]["value_as_string"]
    govde = servis_sorgusu(bitis)
    print(f"[{asama}] ES {bilgi['version']['number']} · heap {heap_mb:.0f} MB · web-loglari-* {toplam:,} belge")

    sonuc = {"asama": asama, "tarih": datetime.now(timezone.utc).isoformat(timespec="seconds"),
             "es_surum": bilgi["version"]["number"], "heap_mb": round(heap_mb), "web_loglari_belge": toplam,
             "adet_tur": adet, "tekrar": tekrar}

    print("  kaynak belgeler okunuyor…")
    kaynak, gun = kaynak_belgeler()
    sonuc["kaynak_gun"], sonuc["kaynak_belge"] = gun, len(kaynak)

    print("  boşta servis sorgusu (300)…")
    try:
        b = bosta_sorgu(es, govde)
        sonuc["bosta"] = {"p50": yuzdelik(b, 50), "p95": yuzdelik(b, 95), "p99": yuzdelik(b, 99), "adet": len(b)}
    except Exception as e:  # noqa: BLE001
        sonuc["bosta"] = {"hata": hata_turu(e)}

    print("  analitik sorgular: orta (1 saatlik kova) ×3" + ("" if agir_atla else ", ağır (1 dakikalık kova) ×3") + "…")
    agir = []
    es_uzun = es_istemci(zaman_asimi=180)
    sorgular = [("orta", "1h")] * 3 + ([] if agir_atla else [("agir", "1m")] * 3)
    sonuc["agir_atlandi"] = agir_atla
    for tur, aralik in sorgular:
        once = sayaclar_guvenli(es)
        t0 = time.perf_counter()
        try:
            r = es_uzun.search(index=S.ES_LOG_DESEN, body=agir_sorgu(aralik), request_cache=False)
            agir.append({"tur": tur, "aralik": aralik, "ms": (time.perf_counter() - t0) * 1000,
                         "kova": len(r["aggregations"]["dakika"]["buckets"])})
        except Exception as e:  # noqa: BLE001
            agir.append({"tur": tur, "aralik": aralik, "ms": (time.perf_counter() - t0) * 1000,
                         "hata": hata_turu(e)})
        try:   # hemen ardından ES başka bir isteği kabul ediyor mu? (yan etki)
            es.count(index=S.ES_LOG_DESEN)
            agir[-1]["hemen_sonra"] = "kabul"
        except Exception as e:  # noqa: BLE001
            agir[-1]["hemen_sonra"] = hata_turu(e)
        if agir[-1]["hemen_sonra"] == "ConnectionError":
            # düğüm yanıt vermiyor: süreç ölmüş olabilir, beklemek anlamsız — kaydet ve dur
            agir[-1].update({"toparlanma_s": None, "sayac": {"okunamadi": True}, "dugum_yanitsiz": True})
            print("   ", agir[-1], flush=True)
            sonuc["agir_sorgu"] = agir
            sonuc["dugum_yanitsiz"] = True
            kaydet(asama, sonuc)
            raise SystemExit("ES düğümü yanıt vermiyor; kısmi sonuç kaydedildi")
        agir[-1]["toparlanma_s"] = toparlanma(es)
        agir[-1]["sayac"] = fark(once, sayaclar_guvenli(es))
        print("   ", agir[-1], flush=True)
    sonuc["agir_sorgu"] = agir

    toparlanma(es)
    deney_indeksi_kur(es)
    sonuc["seviyeler"] = []
    for is_p, parti in SEVIYELER:
        turlar = []
        for t in range(1, tekrar + 1):
            toparlanma(es)
            once = sayaclar_guvenli(es)
            olcer = SorguOlcer(es_istemci(), govde)
            olcer.start()
            y = yaz(es_istemci(zaman_asimi=120), kaynak, adet, is_p, parti, f"{asama}-{is_p}x{parti}-{t}")
            olcer.dur.set()
            olcer.join(timeout=30)
            y.update({"sorgu_adet": len(olcer.sureler), "sorgu_p50": yuzdelik(olcer.sureler, 50),
                      "sorgu_p95": yuzdelik(olcer.sureler, 95), "sorgu_p99": yuzdelik(olcer.sureler, 99),
                      "sorgu_hata": dict(olcer.hatalar), "sayac": fark(once, sayaclar_guvenli(es))})
            turlar.append(y)
            print(f"  {is_p}×{parti} tur {t}: {y['belge_s']:,.0f} belge/s · başarısız {y['basarisiz']:,} "
                  f"{y['hatalar'] or ''} · sorgu p99 {tr(y['sorgu_p99'], 1)} ms {y['sorgu_hata'] or ''} · "
                  f"sayaç {y['sayac']}")
            try:
                es.indices.refresh(index=DENEY_IDX)
            except Exception:  # noqa: BLE001
                pass
        sonuc["seviyeler"].append({"is_parcacigi": is_p, "parti": parti, "turlar": turlar})

    try:
        sonuc["deney_indeksi_belge"] = es.count(index=DENEY_IDX)["count"]
        es.indices.delete(index=DENEY_IDX)
    except Exception as e:  # noqa: BLE001
        sonuc["deney_indeksi_belge"] = f"okunamadı: {hata_turu(e)}"

    kaydet(asama, sonuc)


def kaydet(anahtar, sonuc):
    tum = json.load(open(JSON_YOL, encoding="utf-8")) if os.path.exists(JSON_YOL) else {}
    tum[anahtar] = sonuc
    with open(JSON_YOL, "w", encoding="utf-8") as f:
        json.dump(tum, f, ensure_ascii=False, indent=1)
    print(f"✓ {JSON_YOL} ← {anahtar}", flush=True)


# ───────────────────────────────────────────────────────────── rapor
ASAMA_AD = {"yuk": "A. NORMAL BELLEK (heap {h} MB) — yazma yükü basamakları",
            "bellek": "B. KISILMIŞ BELLEK (heap {h} MB) — aynı yük, bellek baskısı altında"}


def ort(x):
    x = [v for v in x if v is not None]
    return statistics.mean(x) if x else None


def cokme_bolumu(s, p, csv_satir, bugun):
    p(f"B0. KISILMIŞ BELLEK (heap {s['heap_mb']} MB) — ağır analitik sorgu: DÜĞÜM ÇÖKTÜ")
    p("-" * 100)
    p(f"Orta sorgu (1 saatlik kova) ×3: {' / '.join(tr(v, 1) for v in s['orta_ms'])} ms, başarılı "
      f"({s['orta_kova']} kova), heap %{s['orta_heap_yuzde']}.")
    p(f"Ağır sorgu (1 dakikalık kova): {tr(s['agir_ilk_ms'], 0)} ms sonra bağlantı koptu — {s['agir_hata']}.")
    p(f"{s['agir_sonraki']}.")
    p(f"Düğüm {s['dugum_baslangic_utc']} başladı, {s['dugum_bitis_utc']} çıkış kodu {s['cikis_kodu']} ile kapandı "
      f"(Docker OOM-kill değil, JVM'in kendisi).")
    p("ES günlüğü (kirilma-deneyi-es-log.txt):")
    for x in s["es_log"]:
        p(f"  {x}")
    p("Yorum: request sigortası (heap'in %60'ı = 153,5 MB) iki kez devreye girdi, ama aynı anda çalışan diğer")
    p("parçalar ve sabit yükler (segment, önbellek) 256 MB'lık heap'i doldurdu; sigorta yalnızca tahmin ettiği")
    p("ayrımları sayar. 768 MB'ta aynı sorgu 429 ile geri çevrilip 2–3 s'de toparlanırken, 256 MB'ta tüm servis")
    p("(yazma + okuma + Kibana) elle yeniden başlatılana kadar kapalı kaldı.")
    p("")
    csv_satir.append(["Z11", "es_bellek", "agir_sorgu_dugum_coktu", "", "", "", "1", "olay", bugun,
                      f"heap {s['heap_mb']} MB; OutOfMemoryError, exit {s['cikis_kodu']}; request breaker 162,4>153,5 MB x2"])


def sonuc_bolumu(tum, p):
    if "yuk" not in tum or "bellek" not in tum:
        return
    def tavan(asama):
        return max(ort([x["belge_s"] for x in sv["turlar"]]) for sv in tum[asama]["seviyeler"])
    def ilk_asan(asama):
        for sv in tum[asama]["seviyeler"]:
            if max(x["sorgu_p99"] or 0 for x in sv["turlar"]) > SINIR_MS:
                return f"{sv['is_parcacigi']}×{sv['parti']}"
        return "yok"
    b = tum["bellek"]
    kayip = sum(x["basarisiz"] for sv in b["seviyeler"] for x in sv["turlar"])
    yazilan = b["adet_tur"] * b["tekrar"] * len(b["seviyeler"])
    p("SONUÇ — KIRILMA NOKTALARI")
    p("-" * 100)
    p(f"1. Sürekli yazma tavanı (seviye ortalamalarının en yükseği): {tr(tavan('yuk'))} belge/s (768 MB), "
      f"{tr(tavan('bellek'))} belge/s (256 MB).")
    p("   Z1'deki tepe ihtiyacı 48.000 olay/s: tek düğüm ES sürekli yükte bunun altında kalıyor → ES katmanı")
    p("   Kafka'dan doğrudan değil, tampon + toplu (bulk) yazıcıyla beslenmeli ya da düğüm/shard sayısı artmalı.")
    p("   (100.000 belgelik kısa turlarda 100k+ belge/s görülmüştü; o hız yalnızca bellekteki indeksleme")
    p("   tamponunu ölçüyordu — birleştirme (merge) ve refresh maliyeti sürekli yükte ortaya çıkıyor.)")
    p(f"2. Okuma tarafı: yazarken servis sorgusu p99 ≤ {SINIR_MS:.0f} ms sınırı ilk kez {ilk_asan('yuk')} (768 MB) ve "
      f"{ilk_asan('bellek')} (256 MB)")
    p("   seviyesinde aşıldı: yazma eşzamanlılığını artırmak okuma gecikmesini doğrudan büyütüyor.")
    p("3. Ağır analitik sorgu (14 gün × 1 dk kova): 768 MB'ta parent sigortası devreye girip 429 döndü, düğüm 1–3 s'de")
    p("   toparlandı (kontrollü bozulma). 256 MB'ta sigorta yetmedi, JVM OutOfMemoryError ile düğüm kapandı")
    p("   (kontrolsüz bozulma: yazma + okuma + Kibana tamamen durdu, elle yeniden başlatma gerekti).")
    p(f"4. 256 MB + 8×10.000: indexing_pressure sınırı (heap'in %10'u ≈ 25,6 MB) aşıldı; {tr(b['adet_tur'])} belgelik "
      f"3 turda {tr(kayip)} belge 429 ile reddedildi")
    p(f"   (8×10.000 seviyesinin %{tr(100 * kayip / (b['adet_tur'] * b['tekrar']))}'i; tüm B fazında "
      f"%{tr(100 * kayip / yazilan, 1)}).")
    p("   İstemci yeniden denemesi kapalı olduğu için bunlar gerçek veri kaybı; üretimde geri çekilmeli (backoff)")
    p("   yeniden deneme + Kafka offset'ini ancak başarılı bulk sonrası ilerletme gerekiyor.")
    p("Not: A ve B aynı dizüstünde art arda koşuldu; düşük seviyelerde belge/s turdan tura ±%50 oynuyor (Docker VM,")
    p("arka plan merge'leri). Karşılaştırmada mutlak hızdan çok ret/çökme/p99-sınırı olaylarına bakılmalı.")
    p("")


def rapor():
    tum = json.load(open(JSON_YOL, encoding="utf-8"))
    L = []
    p = L.append
    p("=" * 100)
    p("Z11 KIRILMA DENEYİ 4: ELASTICSEARCH YAZMA YÜKÜ VE BELLEK BASKISI (bsm461-es)")
    p("Grup: G231210008 · Şablon: log · Kişi 3 · betik: analiz/z11_es_kirilma.py · ham sonuç: kirilma-deneyi-es.json")
    p("=" * 100)
    p("")
    p("Düzenek: yazma ayrı deney indeksine (z11-es-deney, web-loglari şablonunun mapping/analizör/pipeline")
    p("ayarlarıyla) yapıldı; panodaki web-loglari-* verisine dokunulmadı, deney sonunda indeks silindi.")
    p("Yazarken arka planda servis sorgusu (son 3 gün 5xx + yol şablonu kırılımı + p95) web-loglari-* üzerinde")
    p(f"art arda çalıştırılıp gecikmesi ölçüldü. Senaryo kartı sınırı: p99 ≤ {SINIR_MS:.0f} ms. İstemci yeniden")
    p("denemesi kapalı (max_retries=0): reddedilen istek gizlenmeden sayılır.")
    p("")
    csv_satir = []
    bugun = date.today().isoformat()
    for asama in ("yuk", "bellek_cokme", "bellek"):
        if asama not in tum:
            continue
        s = tum[asama]
        if asama == "bellek_cokme":
            cokme_bolumu(s, p, csv_satir, bugun)
            continue
        p(ASAMA_AD[asama].format(h=s["heap_mb"]))
        p("-" * 100)
        p(f"ES {s['es_surum']} · web-loglari-* {tr(s['web_loglari_belge'])} belge · kaynak {s['kaynak_gun']} "
          f"({tr(s['kaynak_belge'])} belge) · tur başına {tr(s['adet_tur'])} belge · {s['tekrar']} tur · {s['tarih']}")
        b = s["bosta"]
        if "hata" in b:
            p(f"Boşta servis sorgusu: HATA {b['hata']}")
        else:
            p(f"Boşta servis sorgusu ({b['adet']} kez): p50 {tr(b['p50'], 1)} · p95 {tr(b['p95'], 1)} · "
              f"p99 {tr(b['p99'], 1)} ms")
            csv_satir.append(["Z11", f"es_{asama}", "bosta_sorgu_p99", "", "", "", f"{b['p99']:.3f}", "ms", bugun,
                              f"heap {s['heap_mb']} MB; {b['adet']} sorgu"])
        p("Analitik sorgu (14 gün, date_histogram + percentiles + cardinality):"
          + (" — ağır sorgu atlandı (bu bellekte düğümü öldürdüğü B0'da görüldü)" if s.get("agir_atlandi") else ""))
        for a in s["agir_sorgu"]:
            durum = f"HATA {a['hata']}" if "hata" in a else f"başarılı, {tr(a['kova'])} kova"
            sig = a["sayac"].get("sigorta") or {}
            p(f"  {a['tur']:<5} ({a['aralik']} kova) {tr(a['ms'], 0):>7} ms · {durum} · hemen ardından başka istek: "
              f"{a.get('hemen_sonra')} · toparlanma {tr(a.get('toparlanma_s'), 1)} s · "
              f"sigorta {', '.join(f'{k}:{v}' for k, v in sig.items()) or '-'} · heap {a['sayac'].get('heap_son_yuzde')}%")
        for tur in ("orta", "agir"):
            ss = [a for a in s["agir_sorgu"] if a["tur"] == tur]
            if not ss:
                continue
            ok = [a for a in ss if "hata" not in a]
            ms = [a["ms"] for a in ss][:3]
            csv_satir.append(["Z11", f"es_{asama}", f"analitik_{tur}_ms", *[f"{v:.1f}" for v in ms],
                              f"{ort(ms):.1f}", "ms", bugun,
                              f"heap {s['heap_mb']} MB; {len(ok)}/{len(ss)} basarili; "
                              + ("; ".join(sorted({a['hata'] for a in ss if 'hata' in a})) or "hata yok")])
            tp = [a.get("toparlanma_s") for a in ss]
            if any(v is not None for v in tp):
                csv_satir.append(["Z11", f"es_{asama}", f"analitik_{tur}_toparlanma_s",
                                  *[("" if v is None else f"{v:.1f}") for v in tp][:3], f"{ort(tp):.1f}", "s", bugun,
                                  f"heap {s['heap_mb']} MB; arama istegi yeniden kabul edilene ve heap %75 altina inene kadar"])
        p("")
        p(f"{'yazıcı×parti':<13} {'belge/s (3 tur)':<30} {'başarısız':>10} {'sorgu p99 ms (3 tur)':<28} "
          f"{'p99≤200':<8} {'yazma reddi':>11} {'baskı reddi':>11} {'sigorta':<10} hata türleri")
        for sv in s["seviyeler"]:
            t = sv["turlar"]
            ad = f"{sv['is_parcacigi']}×{sv['parti']}"
            bs = [x["belge_s"] for x in t]
            p99 = [x["sorgu_p99"] for x in t]
            basarisiz = sum(x["basarisiz"] for x in t)
            yr = sum(x["sayac"]["yazma_reddi"] for x in t)
            br = sum(x["sayac"]["baski_reddi"] for x in t)
            sig = Counter()
            hat = Counter()
            for x in t:
                sig.update(x["sayac"]["sigorta"])
                hat.update(x["hatalar"])
                hat.update({f"sorgu: {k}": v for k, v in x["sorgu_hata"].items()})
            uygun = "-" if ort(p99) is None else ("EVET" if max(v for v in p99 if v is not None) <= SINIR_MS
                                                  else "HAYIR")
            p(f"{ad:<13} {' / '.join(tr(v) for v in bs):<30} {tr(basarisiz):>10} "
              f"{' / '.join(tr(v, 1) for v in p99):<28} {uygun:<8} {tr(yr):>11} {tr(br):>11} "
              f"{(', '.join(f'{k}:{v}' for k, v in sig.items()) or '-'):<10} "
              f"{', '.join(f'{k} ×{v}' for k, v in hat.most_common()) or '-'}")
            kod = f"{sv['is_parcacigi']}x{sv['parti']}"
            not_ = f"heap {s['heap_mb']} MB; {s['adet_tur']} belge/tur"
            csv_satir.append(["Z11", f"es_{asama}", f"{kod}_belge_s", *[f"{v:.1f}" for v in bs][:3],
                              f"{ort(bs):.1f}", "belge/s", bugun, not_])
            if ort(p99) is not None:
                csv_satir.append(["Z11", f"es_{asama}", f"{kod}_sorgu_p99",
                                  *[("" if v is None else f"{v:.3f}") for v in p99][:3], f"{ort(p99):.3f}", "ms",
                                  bugun, not_ + "; yazarken servis sorgusu"])
            csv_satir.append(["Z11", f"es_{asama}", f"{kod}_basarisiz_yazim", *[str(x["basarisiz"]) for x in t][:3],
                              f"{ort([x['basarisiz'] for x in t]):.1f}", "belge", bugun,
                              not_ + "; " + (", ".join(f"{k} x{v}" for k, v in hat.most_common()) or "hata yok")])
        p(f"Deney indeksindeki belge (silinmeden önce): {s.get('deney_indeksi_belge')}")
        p("")
    sonuc_bolumu(tum, p)
    with open(TXT_YOL, "w", encoding="utf-8") as f:
        f.write("\n".join(L) + "\n")
    print("\n".join(L))

    with open(OLCUMLER, encoding="utf-8", newline="") as f:
        r = csv.reader(f)
        baslik = next(r)
        eski = [x for x in r if x and not (x[0] == "Z11" and x[1].startswith("es_"))]
    with open(OLCUMLER, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(baslik)
        w.writerows(eski)
        w.writerows(csv_satir)
    print(f"✓ {TXT_YOL}\n✓ {OLCUMLER} ← {len(csv_satir)} Z11 satırı")
    grafik(tum)


def grafik(tum):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False,
                         "axes.spines.right": False, "axes.grid": True, "grid.color": "#e6e6e6",
                         "axes.axisbelow": True, "legend.frameon": False, "axes.edgecolor": "#e6e6e6",
                         "xtick.color": "#6b6b6b", "ytick.color": "#6b6b6b", "axes.labelcolor": "#6b6b6b"})
    renk = {"yuk": "#257de0", "bellek": "#f47230"}
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.4))
    asamalar = [x for x in ("yuk", "bellek") if x in tum]
    etiketler = [f"{i}×{p}" for i, p in SEVIYELER]
    gen = 0.8 / max(1, len(asamalar))
    tepe_bar = [max(ort([t["belge_s"] for t in tum[a]["seviyeler"][i]["turlar"]]) or 0 for a in asamalar)
                for i in range(len(SEVIYELER))]
    for k, asama in enumerate(asamalar):
        s = tum[asama]
        xs = [i + (k - (len(asamalar) - 1) / 2) * gen for i in range(len(SEVIYELER))]
        bs = [ort([t["belge_s"] for t in sv["turlar"]]) or 0 for sv in s["seviyeler"]]
        p99 = [ort([t["sorgu_p99"] for t in sv["turlar"]]) for sv in s["seviyeler"]]
        ad = f"heap {s['heap_mb']} MB"
        a1.bar(xs, bs, width=gen * 0.92, color=renk[asama], label=ad, edgecolor="white", linewidth=1)
        for i, (x, sv, b) in enumerate(zip(xs, s["seviyeler"], bs)):
            red = sum(t["basarisiz"] for t in sv["turlar"])
            if red:
                a1.annotate(f"{tr(red)} belge\n429 ile reddedildi", (x, b), xytext=(x, tepe_bar[i] + 2500),
                            ha="center", fontsize=8, color="#1f1f1f",
                            arrowprops={"arrowstyle": "-", "color": "#6b6b6b", "linewidth": 0.8})
        a2.plot(range(len(SEVIYELER)), [v if v is not None else float("nan") for v in p99], color=renk[asama],
                linewidth=2, marker="o", markersize=5, label=ad)
    tepe = 48000
    a1.axhline(tepe, color="#1f1f1f", linewidth=1, linestyle="--")
    a1.annotate("tepe yük ihtiyacı 48.000 olay/s", (len(SEVIYELER) - 0.5, tepe), xytext=(0, 4),
                textcoords="offset points", ha="right", fontsize=8, color="#1f1f1f")
    a1.set_title("Yazma hızı (3 tur ortalaması)", loc="left")
    a1.set_ylabel("belge/s")
    a1.set_xticks(range(len(SEVIYELER)), etiketler)
    a1.set_xlabel("paralel yazıcı × parti boyu")
    a1.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: tr(v)))
    a1.grid(axis="x", visible=False)
    a1.set_ylim(0, 62000)
    a1.legend(loc="upper left", fontsize=9, ncol=2)
    a2.axhline(SINIR_MS, color="#ec4647", linewidth=1, linestyle="--")
    a2.annotate("p99 sınırı 200 ms", (0, SINIR_MS), xytext=(0, 4), textcoords="offset points", fontsize=8,
                color="#ec4647")
    a2.set_title("Yazarken servis sorgusu p99 gecikmesi", loc="left")
    a2.set_ylabel("ms")
    a2.set_yscale("log")
    a2.set_yticks([20, 50, 100, 200, 500])
    a2.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: tr(v)))
    a2.yaxis.set_minor_formatter(plt.NullFormatter())
    a2.set_xticks(range(len(SEVIYELER)), etiketler)
    a2.set_xlabel("paralel yazıcı × parti boyu")
    a2.legend(loc="upper left", fontsize=9)
    fig.tight_layout()
    fig.savefig(PNG_YOL, dpi=200)
    print(f"✓ {PNG_YOL}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--asama", choices=["yuk", "bellek"])
    ap.add_argument("--adet", type=int, default=100_000, help="tur başına yazılacak belge")
    ap.add_argument("--tekrar", type=int, default=3)
    ap.add_argument("--agir-atla", action="store_true", help="1 dakikalık kovalı ağır sorguyu çalıştırma")
    ap.add_argument("--rapor", action="store_true", help="yalnızca json'dan txt/png/csv üret")
    a = ap.parse_args()
    if a.asama:
        asama_calistir(a.asama, a.adet, a.tekrar, a.agir_atla)
    if a.asama or a.rapor:
        rapor()


if __name__ == "__main__":
    main()
