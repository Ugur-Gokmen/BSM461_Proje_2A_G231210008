# -*- coding: utf-8 -*-
"""AKIŞ ÇIKTILARI → ELASTICSEARCH + MONGODB YÜKLEYİCİSİ (Kişi 2; sözleşme: arama_pano/SOZLESME.md).

Akış işi (is/akis_iskelet.py --cikti s3) S3'e yazar; bu betik S3'ten okuyup Kişi 3'ün sözleşmesine göre
Elasticsearch ve MongoDB'ye aktarır. `araclar` kapsayıcısında çalışır (Spark'a paket kurulmaz):

  docker compose exec araclar python is/akis_es_mongo_yukleyici.py --aralik-sn 15   # döngü, Ctrl+C
  docker compose exec araclar python is/akis_es_mongo_yukleyici.py --tek-sefer      # bir tur
  docker compose exec araclar python is/akis_es_mongo_yukleyici.py --say            # yazmaz, sayar

Kaynak → hedef
  akis_alarm (Delta)       → log-alarmlar-YYYY.MM (ES), canli_alarmlar (Mongo)
  akis_yavas_yol (Delta)   → log-yavas-yollar-YYYY.MM (ES, pencere×sıra), yavas_yollar (Mongo, pencere başına 1 belge)
  islenmis/akis/log/       → web-loglari-YYYY.MM.DD (ES)   (dosya listesi yalnızca _spark_metadata'dan)

Her yazım sözleşmedeki _id ile yapılır (ES index eylemi / Mongo replace_one upsert): aynı veri ikinci kez
yüklenirse belge sayısı değişmez. Durum dosyası ancak ilgili yazımlar başarılı olunca güncellenir.
KVKK: olay Parquet'inde ham `ip` sütunu varsa durur; hiçbir çıktıya IP yazılmaz.
"""
import argparse
import io
import json
import os
import re
import sys
import time
from datetime import datetime, timezone

KOK = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.join(KOK, "arama_pano"))
sys.path.insert(0, os.path.join(KOK, "araclar"))

import sozlesme as S  # noqa: E402
from delta_oku import canli_dosyalar, delta_tablo_oku  # noqa: E402
from ortak import ES_ADRES, MONGO_ADRES, s3 as s3_istemci  # noqa: E402

DURUM_DOSYASI = os.path.join(KOK, "deney_cikti", "yukleyici_durum.json")
OLAY_SUTUNLARI = ["olay_zamani", "ip_maskeli", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan", "kafka_zamani"]
MASKELI_IP = re.compile(r"^\d{1,3}\.\d{1,3}\.\d{1,3}\.0/24$")


def yollar(etiket=None):
    """is/akis_iskelet.py yollar() ile aynı yollar. O dosya en üstte pyspark içe aktardığı için `araclar`
    kapsayıcısında çağrılamaz; bu yüzden burada tekrarlanır. Biri değişirse ikisi birlikte değişmeli."""
    if etiket:
        t = f"s3a://tablolar/akis_deney/{etiket}/"
        return {"alarm": t + "akis_alarm", "yavas": t + "akis_yavas_yol",
                "olay": f"s3a://islenmis/akis_deney/{etiket}/log/"}
    return {"alarm": "s3a://tablolar/akis_alarm", "yavas": "s3a://tablolar/akis_yavas_yol",
            "olay": "s3a://islenmis/akis/log/"}


def simdi():
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def bas(*a):
    print(f"[{simdi()}]", *a, flush=True)


# ─────────────────────────────────────────────────────────── durum
def durum_oku(yol):
    try:
        with open(yol, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return {"alarm": {"dosyalar": [], "son_yigin": -1}, "yavas": {"surum": -1}, "olay": {"dosyalar": []}}


def durum_yaz(yol, durum):
    os.makedirs(os.path.dirname(yol), exist_ok=True)
    gecici = yol + ".gecici"
    with open(gecici, "w", encoding="utf-8") as f:
        json.dump(durum, f)
    os.replace(gecici, yol)


# ─────────────────────────────────────────────────────────── kaynak okuma
def kova_onek(yol):
    yol = yol.replace("s3a://", "").replace("s3://", "").rstrip("/")
    kova, _, onek = yol.partition("/")
    return kova, onek


def metadata_dosyalari(s3, olay_yolu):
    """Dosya sink'inin _spark_metadata günlüğünden geçerli (commit edilmiş) dosya yolları.
    Son .compact + sonrasındaki yığın dosyaları okunur; klasörde olup günlükte olmayan (yetim) dosya sayılmaz."""
    kova, onek = kova_onek(olay_yolu)
    mon = f"{onek}/_spark_metadata/"
    adlar = {}
    for sayfa in s3.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=mon):
        for o in sayfa.get("Contents", []):
            ad = o["Key"][len(mon):]
            m = re.fullmatch(r"(\d+)(\.compact)?", ad)
            if m:
                adlar[o["Key"]] = (int(m.group(1)), bool(m.group(2)))
    if not adlar:
        return []
    sikistirma = max((n for n, c in adlar.values() if c), default=-1)
    okunacak = sorted((n, k) for k, (n, c) in adlar.items() if n > sikistirma or (c and n == sikistirma))
    canli = {}
    for _, k in okunacak:
        for satir in s3.get_object(Bucket=kova, Key=k)["Body"].read().decode("utf-8").splitlines():
            satir = satir.strip()
            if not satir.startswith("{"):
                continue
            e = json.loads(satir)
            _, y = kova_onek(e["path"])
            if e.get("action", "add") == "add":
                canli[y] = e
            else:
                canli.pop(y, None)
    return sorted(canli)


def klasordeki_parquet(s3, olay_yolu):
    kova, onek = kova_onek(olay_yolu)
    return sorted(o["Key"] for sayfa in s3.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek + "/")
                  for o in sayfa.get("Contents", [])
                  if o["Key"].endswith(".parquet") and "/_spark_metadata/" not in o["Key"])


def olay_tablosu(s3, kova, anahtar, sutunlar=None):
    import pyarrow.parquet as pq
    t = pq.read_table(io.BytesIO(s3.get_object(Bucket=kova, Key=anahtar)["Body"].read()), columns=sutunlar)
    return t


def ip_sutunu_var_mi(tablo):
    return any(ad in tablo.schema.names for ad in ("ip", "olay_kimligi"))


# ─────────────────────────────────────────────────────────── belge kurma
def alarm_belgeleri(satir):
    """akis_alarm satırı (dict) → (mongo_filtre, mongo_belge, es_eylemi). Eşik karşılaştırması yapılmaz:
    esik ve hata_orani akış tablosundan gelir; alarm_durumu = alarm_asamasi'ndan türetilir
    (ALARM ⇔ aşama on ya da kesin)."""
    asama = satir.get("alarm_durumu")                      # tabloda: on / kesin / geri_cekildi / None
    durum = S.ALARM_VAR if asama in ("on", "kesin") else S.ALARM_YOK
    _id = S.alarm_id_hesapla(satir["yol"], satir["pencere_baslangic"])
    yazilma = S._zaman(satir["guncelleme_zamani"])
    kesin = satir.get("kesinlesme_zamani")
    mongo = {
        "yol": satir["yol"],
        "pencere_baslangic": S._zaman(satir["pencere_baslangic"]),
        "pencere_bitis": S._zaman(satir["pencere_bitis"]),
        "toplam_istek": int(satir["istek"]),
        "hata_5xx_sayisi": int(satir["hata_5xx"]),
        "hata_orani": round(float(satir["hata_orani"]), 6),
        "esik": float(satir["esik"]),
        "alarm_durumu": durum,
        "alarm_asamasi": asama,
        "kesinlesme_zamani": S._zaman(kesin) if kesin is not None else None,
        "parti_id": int(satir["batch_id"]),
        "yazilma_zamani": yazilma,
    }
    es = {k: (S.iso(v) if isinstance(v, datetime) else v) for k, v in mongo.items() if v is not None}
    es["alarm_id"] = _id
    eylem = {"_index": S.es_indeks_adi(S.ES_ALARM_ONEK, mongo["pencere_baslangic"]), "_id": _id, "_source": es}
    return {"_id": _id}, mongo, eylem


def toplam_bayt(satir):
    """akis_yavas_yol'da toplam_bayt yok, yalnızca ort_bayt ve istek: toplam = round(ort × istek).
    ort_bayt = toplam / istek olduğundan çarpım tam sayı toplamdan en fazla kayan nokta hatasıyla sapar."""
    return int(round(float(satir["ort_bayt"]) * int(satir["istek"])))


def yavas_belgeleri(pencere_baslangic, pencere_bitis, satirlar, parti_id):
    liste = [{"yol": s["yol"], "istek_sayisi": int(s["istek"]), "ort_sure_ms": s["ort_sure_ms"],
              "p95_sure_ms": s["p95_sure_ms"], "toplam_bayt": toplam_bayt(s)}
             for s in sorted(satirlar, key=lambda s: int(s["sira"]))]
    return S.yavas_yollar_belgesi(pencere_baslangic, pencere_bitis, liste, parti_id)


def olay_eylemleri(tablo):
    sutunlar = tablo.to_pydict()
    n = tablo.num_rows
    for i in range(n):
        kayit = {
            "olay_zamani": sutunlar["olay_zamani"][i], "ip_maskeli": sutunlar["ip_maskeli"][i],
            "yontem": sutunlar["yontem"][i], "yol": sutunlar["yol"][i], "durum": sutunlar["durum"][i],
            "bayt": sutunlar["bayt"][i], "sure_ms": sutunlar["sure_ms"][i], "ajan": sutunlar["ajan"][i],
            "islem_zamani": sutunlar["kafka_zamani"][i],      # Kafka'ya ulaştığı an (gecikme analizi)
        }
        if not MASKELI_IP.match(str(kayit["ip_maskeli"])):
            raise SystemExit("ip_maskeli /24 biçiminde değil; yükleme durduruldu (KVKK).")
        yield S.es_log_belgesi(kayit, kaynak="akis")


# ─────────────────────────────────────────────────────────── yükleme
class Yukleyici:
    def __init__(self, a):
        from elasticsearch import Elasticsearch
        from pymongo import MongoClient
        self.a = a
        self.y = yollar(a.deney_etiketi)
        self.s3 = s3_istemci()
        self.es = Elasticsearch(ES_ADRES, request_timeout=60)
        self.mongo = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)[S.MONGO_DB]
        self.durum_yolu = a.durum_dosya

    def hazir_mi(self):
        """Şablonlar ve yeni iki alan yoksa açık hatayla durur."""
        for ad in (S.ES_LOG_ONEK, S.ES_ALARM_ONEK, S.ES_YAVAS_ONEK):
            if not self.es.indices.exists_index_template(name=ad):
                raise SystemExit(f"ES indeks şablonu yok: {ad}. Önce: python arama_pano/kur_es_mongo.py")
        ozellik = (self.es.indices.get_index_template(name=S.ES_ALARM_ONEK)["index_templates"][0]
                   ["index_template"]["template"]["mappings"]["properties"])
        eksik = [x for x in S.ES_ALARM_ISTEGE_BAGLI if x not in ozellik]
        if eksik:
            raise SystemExit(f"log-alarmlar şablonunda alan yok: {eksik}. kur_es_mongo.py yeniden çalıştırılmalı.")
        sema = self.mongo.command({"listCollections": 1, "filter": {"name": S.MONGO_CANLI_ALARMLAR}})
        liste = sema["cursor"]["firstBatch"]
        if not liste:
            raise SystemExit("MongoDB koleksiyonları kurulmamış (kur_es_mongo.py).")
        ozel = liste[0]["options"]["validator"]["$jsonSchema"]["properties"]
        eksik = [x for x in S.ES_ALARM_ISTEGE_BAGLI if x not in ozel]
        if eksik:
            raise SystemExit(f"canli_alarmlar doğrulayıcısında alan yok: {eksik}. kur_es_mongo.py yeniden çalıştırılmalı.")

    def _es_yaz(self, eylemler, ad):
        from elasticsearch import helpers
        if not eylemler:
            return 0
        ok, _ = helpers.bulk(self.es, eylemler, chunk_size=2000, request_timeout=120)  # hata yutulmaz
        return ok

    def _mongo_yaz(self, koleksiyon, filtreler_belgeler):
        from pymongo import ReplaceOne
        if not filtreler_belgeler:
            return 0
        ops = [ReplaceOne(f, b, upsert=True) for f, b in filtreler_belgeler]
        self.mongo[koleksiyon].bulk_write(ops, ordered=False)
        return len(ops)

    # ---- S1
    def alarm_turu(self, durum):
        surum, dosyalar = canli_dosyalar(self.y["alarm"], self.s3)
        yeni = [(g, b) for g, b in dosyalar if g not in set(durum["alarm"]["dosyalar"])] if not self.a.tam else dosyalar
        if not yeni and not self.a.tam:
            return 0, durum["alarm"]
        import pyarrow as pa
        import pyarrow.parquet as pq
        kova, onek = kova_onek(self.y["alarm"])
        son = -1 if self.a.tam else int(durum["alarm"]["son_yigin"])
        satirlar, en_buyuk = [], son
        for goreli, bolum in yeni:
            t = pq.read_table(io.BytesIO(self.s3.get_object(Bucket=kova, Key=f"{onek}/{goreli}")["Body"].read()))
            for s in t.to_pylist():
                b, k = s.get("batch_id"), s.get("kesinlesme_batch_id")
                # Yeniden yazılan dosya eski satırları da taşır; yalnızca son görülen yığından beri değişenler yüklenir.
                if (b is not None and b >= son) or (k is not None and k >= son):
                    satirlar.append(s)
                    en_buyuk = max(en_buyuk, b if b is not None else -1, k if k is not None else -1)
        mongo = [alarm_belgeleri(s) for s in satirlar]
        self._es_yaz([m[2] for m in mongo], "alarm")
        self._mongo_yaz(S.MONGO_CANLI_ALARMLAR, [(m[0], m[1]) for m in mongo])
        yeni_durum = {"dosyalar": sorted(g for g, _ in dosyalar), "son_yigin": en_buyuk}   # iki yazım da başarılı
        return len(mongo), yeni_durum

    # ---- S2
    def yavas_turu(self, durum):
        surum, _ = canli_dosyalar(self.y["yavas"], self.s3)
        if surum == durum["yavas"]["surum"] and not self.a.tam:
            return 0, durum["yavas"]
        tablo, surum = delta_tablo_oku(self.y["yavas"], s3=self.s3)
        if tablo.num_rows == 0:
            return 0, {"surum": surum}
        pencereler = {}
        for s in tablo.to_pylist():
            pencereler.setdefault((s["pencere_baslangic"], s["pencere_bitis"]), []).append(s)
        mongo, es = [], []
        for (pb, pe), grup in pencereler.items():
            f, b, e = yavas_belgeleri(pb, pe, grup, max(int(g["batch_id"]) for g in grup))
            mongo.append((f, b))
            es += e
        self._es_yaz(es, "yavas")
        self._mongo_yaz(S.MONGO_YAVAS_YOLLAR, mongo)
        return len(pencereler), {"surum": surum}

    # ---- olaylar
    def olay_turu(self, durum):
        kova, _ = kova_onek(self.y["olay"])
        liste = metadata_dosyalari(self.s3, self.y["olay"])
        yapilan = set() if self.a.tam else set(durum["olay"]["dosyalar"])
        yeni = [k for k in liste if k not in yapilan]
        toplam = 0
        for k in yeni:
            t = olay_tablosu(self.s3, kova, k)
            if ip_sutunu_var_mi(t):
                raise SystemExit("Olay Parquet'inde ham ip / olay_kimligi sütunu var; yükleme durduruldu (KVKK).")
            self._es_yaz(list(olay_eylemleri(t.select(OLAY_SUTUNLARI))), "olay")
            toplam += t.num_rows
            yapilan.add(k)
            durum["olay"] = {"dosyalar": sorted(yapilan)}
            durum_yaz(self.durum_yolu, durum)
        return toplam, {"dosyalar": sorted(yapilan)}

    def tur(self, durum):
        t0 = time.time()
        a_n, durum["alarm"] = self.alarm_turu(durum)
        durum_yaz(self.durum_yolu, durum)
        y_n, durum["yavas"] = self.yavas_turu(durum)
        durum_yaz(self.durum_yolu, durum)
        o_n, durum["olay"] = self.olay_turu(durum)
        durum_yaz(self.durum_yolu, durum)
        self.es.indices.refresh(index=f"{S.ES_LOG_DESEN},{S.ES_ALARM_DESEN},{S.ES_YAVAS_DESEN}", ignore_unavailable=True)
        bas(f"tur bitti: alarm satırı {a_n} · yavaş yol pencere {y_n} · olay {o_n} · {time.time() - t0:.2f} s")
        return a_n + y_n + o_n

    def calistir(self):
        self.hazir_mi()
        durum = {"alarm": {"dosyalar": [], "son_yigin": -1}, "yavas": {"surum": -1}, "olay": {"dosyalar": []}}
        if not self.a.tam:
            durum = durum_oku(self.durum_yolu)
        while True:
            try:
                self.tur(durum)
            except Exception as h:      # S3 ya da ES geçici hata: durumu ilerletme, sonraki turda yeniden dene
                if self.a.tek_sefer:
                    raise
                bas(f"HATA (durum ilerletilmedi, yeniden denenecek): {type(h).__name__}: {str(h)[:300]}")
            if self.a.tek_sefer:
                return
            time.sleep(self.a.aralik_sn)


# ─────────────────────────────────────────────────────────── sayım (yazmaz)
def say(a):
    from elasticsearch import Elasticsearch
    from pymongo import MongoClient
    y = yollar(a.deney_etiketi)
    s3 = s3_istemci()
    es = Elasticsearch(ES_ADRES, request_timeout=60)
    es_var = es.ping()
    mongo = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)[S.MONGO_DB]
    kova, _ = kova_onek(y["olay"])
    if not es_var:
        bas("UYARI: Elasticsearch'e ulaşılamıyor; yalnızca kaynak (S3) ve Mongo sayılır")

    bas(f"SAYIM (yazma yok) · yollar: {y['alarm']} · {y['yavas']} · {y['olay']}")
    # --- kaynak: olay klasörü ↔ _spark_metadata (yetim dosya)
    gunluk = metadata_dosyalari(s3, y["olay"])
    klasor = klasordeki_parquet(s3, y["olay"])
    yetim = sorted(set(klasor) - set(gunluk))
    import pyarrow.parquet as pq

    def satir_say(anahtarlar):
        return sum(pq.ParquetFile(io.BytesIO(s3.get_object(Bucket=kova, Key=k)["Body"].read())).metadata.num_rows
                   for k in anahtarlar)
    n_gunluk, n_yetim = satir_say(gunluk), satir_say(yetim)
    bas(f"olay dosyası: günlükte {len(gunluk)} ({n_gunluk} satır) · klasörde {len(klasor)} · yetim {len(yetim)} ({n_yetim} satır)")

    kimlikler = set()
    n_olay = 0
    olay_bayt = {}                                              # (pencere, yol) → (istek, bayt)
    for k in gunluk:
        t = olay_tablosu(s3, kova, k)
        if ip_sutunu_var_mi(t):
            raise SystemExit("Olay Parquet'inde ham ip / olay_kimligi sütunu var.")
        for e in olay_eylemleri(t.select(OLAY_SUTUNLARI)):
            kimlikler.add(e["_id"])
            n_olay += 1
            d = e["_source"]
            ts = S._zaman(d["olay_zamani"]).timestamp()
            pencere = int(ts // 300) * 300
            i, b = olay_bayt.get((pencere, d["yol"]), (0, 0))
            olay_bayt[(pencere, d["yol"])] = (i + 1, b + d["bayt"])
    bas(f"olay (günlükteki dosyalar): {n_olay} satır · farklı olay_id {len(kimlikler)} · olay_id çakışması {n_olay - len(kimlikler)}")

    # --- kaynak: Delta tabloları
    try:
        alarm, v1 = delta_tablo_oku(y["alarm"], s3=s3)
        alarm = alarm.to_pylist()
    except FileNotFoundError:
        alarm, v1 = [], -1
    try:
        yavas, v2 = delta_tablo_oku(y["yavas"], s3=s3)
        yavas = yavas.to_pylist()
    except FileNotFoundError:
        yavas, v2 = [], -1
    asama_say = {}
    for s in alarm:
        asama_say[s["alarm_durumu"]] = asama_say.get(s["alarm_durumu"], 0) + 1
    bas(f"akis_alarm: {len(alarm)} satır (Delta sürüm {v1}) · aşamalar {asama_say}")
    yavas_pencere = {}
    for s in yavas:
        yavas_pencere.setdefault(s["pencere_baslangic"], []).append(s)
    bas(f"akis_yavas_yol: {len(yavas)} satır · {len(yavas_pencere)} pencere (Delta sürüm {v2})")

    # --- hedefler
    if es_var:
        es.indices.refresh(index="web-loglari-*,log-alarmlar-*,log-yavas-yollar-*,hatali-web-loglari",
                           ignore_unavailable=True, allow_no_indices=True)

    def es_say(desen, sorgu=None):
        if not es_var:
            return -1
        try:
            return es.count(index=desen, query=sorgu, ignore_unavailable=True, allow_no_indices=True)["count"]
        except Exception:
            return -1
    e_log = es_say(S.ES_LOG_DESEN, {"term": {"kaynak": "akis"}})
    e_alarm, e_yavas, e_hatali = es_say(S.ES_ALARM_DESEN), es_say(S.ES_YAVAS_DESEN), es_say("hatali-web-loglari")
    m_alarm = mongo[S.MONGO_CANLI_ALARMLAR].count_documents({})
    m_yavas = mongo[S.MONGO_YAVAS_YOLLAR].count_documents({})
    bas(f"ES    web-loglari(kaynak=akis) {e_log} · log-alarmlar {e_alarm} · log-yavas-yollar {e_yavas} · hatali-web-loglari {e_hatali}")
    bas(f"Mongo canli_alarmlar {m_alarm} · yavas_yollar {m_yavas}")
    bas(f"FARK (kaynak − ES): olay {len(kimlikler) - e_log} · alarm {len(alarm) - e_alarm} · yavaş yol {len(yavas) - e_yavas}")
    bas(f"FARK (kaynak − Mongo): alarm {len(alarm) - m_alarm} · yavaş yol pencere {len(yavas_pencere) - m_yavas}")

    # --- alan alan karşılaştırma: alarm (ES ve Mongo)
    uyusmayan = {"es": 0, "mongo": 0}
    eksik = {"es": 0, "mongo": 0}
    ornek = []
    for s in alarm:
        _, belge, eylem = alarm_belgeleri(s)
        try:
            g = es.get(index=eylem["_index"], id=eylem["_id"])["_source"] if es_var else None
        except Exception:
            g = None
        m = mongo[S.MONGO_CANLI_ALARMLAR].find_one({"_id": eylem["_id"]})
        for ad, hedef in (("es", g), ("mongo", m)):
            if hedef is None:
                eksik[ad] += 1
                continue
            ayni = (hedef["toplam_istek"] == s["istek"] and hedef["hata_5xx_sayisi"] == s["hata_5xx"]
                    and hedef.get("alarm_asamasi") == s["alarm_durumu"]
                    and hedef["alarm_durumu"] == belge["alarm_durumu"])
            if not ayni:
                uyusmayan[ad] += 1
                if len(ornek) < 3:
                    ornek.append((ad, eylem["_id"]))
    bas(f"alarm alan karşılaştırması (istek, 5xx, aşama, durum): ES eksik {eksik['es']} uyuşmayan {uyusmayan['es']} · "
        f"Mongo eksik {eksik['mongo']} uyuşmayan {uyusmayan['mongo']}" + (f" · örnek {ornek}" if ornek else ""))

    # --- toplam_bayt doğrulaması (olaylardan yeniden toplam)
    dogru = yanlis = bulunamadi = 0
    farklar = []
    for s in yavas:
        pencere = int(S._zaman(s["pencere_baslangic"]).timestamp())
        i_b = olay_bayt.get((pencere, s["yol"]))
        if i_b is None:
            bulunamadi += 1
        elif i_b == (int(s["istek"]), toplam_bayt(s)):
            dogru += 1
        else:
            yanlis += 1
            if len(farklar) < 3:
                farklar.append((s["yol"], int(s["istek"]), toplam_bayt(s), i_b))
    bas(f"toplam_bayt = round(ort_bayt × istek) doğrulaması (olay satırlarından): doğru {dogru} · yanlış {yanlis} · olaylarda bulunamadı {bulunamadi}"
        + (f" · örnek (yol, istek, hesaplanan, olaylardan) {farklar}" if farklar else ""))

    # --- yavaş yol: Mongo belgesi ↔ ES belgeleri
    sapma = 0
    for pb, grup in yavas_pencere.items():
        belge = mongo[S.MONGO_YAVAS_YOLLAR].find_one({"_id": S.iso(pb)})
        if belge is None or [x["yol"] for x in belge["yollar"]] != [g["yol"] for g in sorted(grup, key=lambda g: g["sira"])]:
            sapma += 1
    bas(f"yavas_yollar: sıralı yol listesi kaynakla uyuşmayan pencere {sapma} / {len(yavas_pencere)}")

    # --- KVKK
    ip_alani = es_say(S.ES_LOG_DESEN, {"exists": {"field": "ip"}})
    kimlik_alani = es_say(S.ES_LOG_DESEN, {"exists": {"field": "olay_kimligi"}})
    maskesiz = es_say(S.ES_LOG_DESEN, {"bool": {"must_not": [{"regexp": {"ip_maskeli": "[0-9]+[.][0-9]+[.][0-9]+[.]0/24"}}]}})
    bas(f"KVKK: ES'te `ip` alanlı belge {ip_alani} · `olay_kimligi` alanlı {kimlik_alani} · ip_maskeli /24 olmayan {maskesiz}")


def argumanlar():
    ap = argparse.ArgumentParser(description="Akış çıktılarını Elasticsearch ve MongoDB'ye yükler")
    ap.add_argument("--aralik-sn", type=int, default=15, help="döngü kipinde turlar arası bekleme")
    ap.add_argument("--tek-sefer", action="store_true", help="bir tur yap ve çık")
    ap.add_argument("--tam", action="store_true", help="durumu yok say, her şeyi yeniden yükle")
    ap.add_argument("--say", action="store_true", help="yazmaz; kaynak / ES / Mongo sayımı ve karşılaştırma")
    ap.add_argument("--deney-etiketi", default=None, help="akis_iskelet.py --deney-etiketi ile aynı (deney yolları)")
    ap.add_argument("--durum-dosya", default=DURUM_DOSYASI)
    return ap.parse_args()


def main():
    a = argumanlar()
    if a.say:
        say(a)
    else:
        Yukleyici(a).calistir()


if __name__ == "__main__":
    main()
