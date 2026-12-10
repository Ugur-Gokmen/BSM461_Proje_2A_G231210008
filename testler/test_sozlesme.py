# -*- coding: utf-8 -*-
"""ES indeks / MongoDB şema sözleşmesi testleri (arama_pano/sozlesme.py, es_mapping.json, mongo_sema.json).

Birim testleri her yerde çalışır. Canlı testler yalnızca ES ve/veya MongoDB erişilebilirse çalışır
(önce: python arama_pano/kur_es_mongo.py), yoksa atlanır:

  docker compose exec araclar python -m unittest testler/test_sozlesme.py -v
  ES_ADRES=http://localhost:9200 MONGO_ADRES=mongodb://localhost:27017 python -m unittest testler/test_sozlesme.py -v
"""
import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

KOK = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(KOK, "arama_pano"))
sys.path.insert(0, os.path.join(KOK, "araclar"))
import sozlesme as S  # noqa: E402

ES_ADRES = os.environ.get("ES_ADRES", "http://elasticsearch:9200")
MONGO_ADRES = os.environ.get("MONGO_ADRES", "mongodb://mongo:27017")

ORNEK = {
    "olay_zamani": "2026-12-05T11:43:06.676Z",
    "ip": "10.42.19.88",
    "yontem": "GET",
    "yol": "/urun/123",
    "durum": 503,
    "bayt": 4096,
    "sure_ms": 1234.5,
    "ajan": "Googlebot/2.1",
}


def _es():
    try:
        from elasticsearch import Elasticsearch
        es = Elasticsearch(ES_ADRES, request_timeout=5)
        if es.ping() and es.indices.exists_index_template(name=S.ES_LOG_ONEK):
            return es
    except Exception:
        pass
    return None


def _mongo():
    try:
        from pymongo import MongoClient
        m = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=2000)
        m.admin.command("ping")
        if S.MONGO_CANLI_ALARMLAR in m[S.MONGO_DB].list_collection_names():
            return m
    except Exception:
        pass
    return None


class TestSozlesmeBirim(unittest.TestCase):
    def test_json_dosyalari_gecerli(self):
        for ad in ("es_mapping.json", "mongo_sema.json"):
            with open(os.path.join(KOK, "arama_pano", ad), encoding="utf-8") as f:
                json.load(f)

    def test_indeks_adlari(self):
        self.assertEqual(S.es_indeks_adi(S.ES_LOG_ONEK, ORNEK["olay_zamani"]), "web-loglari-2026.12.05")
        self.assertEqual(S.es_indeks_adi(S.ES_ALARM_ONEK, ORNEK["olay_zamani"]), "log-alarmlar-2026.12")
        # Türkiye saatiyle gece yarısından sonra ama UTC'de önceki gün → UTC gününe gider
        self.assertEqual(S.es_indeks_adi(S.ES_LOG_ONEK, "2026-12-06T01:30:00+03:00"), "web-loglari-2026.12.05")

    def test_log_belgesi_kvkk(self):
        e = S.es_log_belgesi(ORNEK)
        self.assertNotIn("ip", e["_source"])
        self.assertEqual(e["_source"]["ip_maskeli"], "10.42.19.0/24")
        self.assertNotIn("10.42.19.88", json.dumps(e))

    def test_olay_id_tekrarda_ayni(self):
        a = S.es_log_belgesi(dict(ORNEK))
        b = S.es_log_belgesi(dict(ORNEK))
        self.assertEqual(a["_id"], b["_id"])
        self.assertEqual(len(a["_id"]), 32)
        # aynı an farklı yazım biçimi → aynı kimlik
        c = S.es_log_belgesi({**ORNEK, "olay_zamani": "2026-12-05T14:43:06.676+03:00"})
        self.assertEqual(a["_id"], c["_id"])
        # tek alan farklı → farklı kimlik
        d = S.es_log_belgesi({**ORNEK, "sure_ms": 1234.6})
        self.assertNotEqual(a["_id"], d["_id"])

    def test_log_belgesi_alanlari_sozlesmede(self):
        kaynak = S.es_log_belgesi({**ORNEK, "ulke": "TR", "kurum_turu": "ev"})["_source"]
        self.assertTrue(set(kaynak) <= set(S.ES_LOG_ALANLAR))
        with open(os.path.join(KOK, "arama_pano", "es_mapping.json"), encoding="utf-8") as f:
            eslem = json.load(f)["indeks_sablonlari"]["web-loglari"]["template"]["mappings"]["properties"]
        self.assertTrue(set(S.ES_LOG_ALANLAR) <= set(eslem))

    def test_alarm_belgesi(self):
        satir = {"pencere_baslangic": "2026-12-05T11:40:00Z", "pencere_bitis": "2026-12-05T11:45:00Z",
                 "yol": "/odeme", "toplam_istek": 200, "hata_5xx_sayisi": 30}
        filtre, belge, es_e = S.alarm_belgesi(satir, esik=0.05, parti_id=7)
        self.assertEqual(filtre["_id"], "/odeme|2026-12-05T11:40:00.000Z")
        self.assertEqual(belge["alarm_durumu"], S.ALARM_VAR)
        self.assertAlmostEqual(belge["hata_orani"], 0.15)
        self.assertEqual(es_e["_index"], "log-alarmlar-2026.12")
        self.assertEqual(set(es_e["_source"]), set(S.ES_ALARM_ALANLAR))
        _, belge2, _ = S.alarm_belgesi({**satir, "hata_5xx_sayisi": 2}, esik=0.05)
        self.assertEqual(belge2["alarm_durumu"], S.ALARM_YOK)

    def test_yavas_yollar_en_fazla_10(self):
        satirlar = [{"yol": f"/y{i}", "istek_sayisi": 10, "ort_sure_ms": 100 - i, "p95_sure_ms": 200 - i,
                     "toplam_bayt": 1000} for i in range(12)]
        filtre, belge, es_e = S.yavas_yollar_belgesi("2026-12-05T11:40:00Z", "2026-12-05T11:45:00Z", satirlar)
        self.assertEqual(len(belge["yollar"]), 10)
        self.assertEqual(len(es_e), 10)
        self.assertEqual(belge["yollar"][0]["sira"], 1)
        self.assertEqual(set(es_e[0]["_source"]), set(S.ES_YAVAS_ALANLAR))

    def test_alarm_asamasi_alanlari_mapping_ve_semada_zorunlu_degil(self):
        """Kişi 2 eki: alarm_asamasi ve kesinlesme_zamani iki tarafta tanımlı, Mongo'da zorunlu değil."""
        with open(os.path.join(KOK, "arama_pano", "es_mapping.json"), encoding="utf-8") as f:
            es_ozellik = json.load(f)["indeks_sablonlari"]["log-alarmlar"]["template"]["mappings"]["properties"]
        with open(os.path.join(KOK, "arama_pano", "mongo_sema.json"), encoding="utf-8") as f:
            sema = json.load(f)["koleksiyonlar"][S.MONGO_CANLI_ALARMLAR]["validator"]["$jsonSchema"]
        for alan in S.ES_ALARM_ISTEGE_BAGLI:
            self.assertIn(alan, es_ozellik)
            self.assertIn(alan, sema["properties"])
            self.assertNotIn(alan, sema["required"])
            self.assertNotIn(alan, S.ES_ALARM_ALANLAR)
        self.assertEqual(set(sema["properties"]["alarm_asamasi"]["enum"]) - {None}, set(S.ALARM_ASAMALARI))


@unittest.skipIf(_es() is None, "Elasticsearch yok ya da şablonlar kurulmamış (kur_es_mongo.py)")
class TestElasticsearchCanli(unittest.TestCase):
    INDEKS = "web-loglari-1999.01.01"   # testlere ayrılmış, geçmiş tarihli indeks

    @classmethod
    def setUpClass(cls):
        cls.es = _es()
        cls.es.indices.delete(index=cls.INDEKS, ignore_unavailable=True)

    @classmethod
    def tearDownClass(cls):
        cls.es.indices.delete(index=cls.INDEKS, ignore_unavailable=True)

    def _yaz(self, kaynak, _id):
        self.es.index(index=self.INDEKS, id=_id, document=kaynak, refresh=True)
        return self.es.get(index=self.INDEKS, id=_id)["_source"]

    def test_alarm_indeksi_iki_alanli_belgeyi_kabul_eder(self):
        indeks = "log-alarmlar-1999.01"
        self.es.indices.delete(index=indeks, ignore_unavailable=True)
        try:
            _, _, e = S.alarm_belgesi({"pencere_baslangic": "1999-01-01T10:00:00Z", "pencere_bitis": "1999-01-01T10:05:00Z",
                                       "yol": "/odeme", "toplam_istek": 100, "hata_5xx_sayisi": 30}, esik=0.05)
            kaynak = dict(e["_source"], alarm_asamasi="kesin", kesinlesme_zamani="1999-01-01T10:20:00.000Z")
            self.es.index(index=indeks, id=e["_id"], document=kaynak, refresh=True)
            self.assertEqual(self.es.get(index=indeks, id=e["_id"])["_source"]["alarm_asamasi"], "kesin")
        finally:
            self.es.indices.delete(index=indeks, ignore_unavailable=True)

    def test_pipeline_turetilmis_alanlar_ve_kvkk(self):
        e = S.es_log_belgesi({**ORNEK, "olay_zamani": "1999-01-01T10:00:00Z"})
        kaynak = dict(e["_source"], ip="10.42.19.88")            # yazar yanlışlıkla ham IP gönderdi
        doc = self._yaz(kaynak, e["_id"])
        self.assertNotIn("ip", doc)                                # pipeline sildi
        self.assertEqual(doc["yol_sablon"], "/urun/{id}")
        self.assertEqual(doc["durum_sinifi"], "5xx")
        self.assertEqual(doc["ip_ag"], "10.42.19.0")
        self.assertTrue(doc["bot_mu"])
        self.assertIn("es_alinma_zamani", doc)

    def test_strict_mapping_bilinmeyen_alani_reddeder(self):
        from elasticsearch import BadRequestError
        e = S.es_log_belgesi({**ORNEK, "olay_zamani": "1999-01-01T10:00:01Z"})
        with self.assertRaises(BadRequestError):
            self.es.index(index=self.INDEKS, id="x", document=dict(e["_source"], uydurma_alan=1))

    def test_yol_analizorleri(self):
        def belirtec(analyzer, metin):
            r = self.es.indices.analyze(index=self.INDEKS if self.es.indices.exists(index=self.INDEKS)
                                        else "web-loglari-*", analyzer=analyzer, text=metin)
            return [t["token"] for t in r["tokens"]]
        self._yaz(S.es_log_belgesi({**ORNEK, "olay_zamani": "1999-01-01T10:00:02Z"})["_source"], "a")
        self.assertEqual(belirtec("yol_hiyerarsi", "/api/stok/42"), ["/api", "/api/stok", "/api/stok/42"])
        self.assertEqual(belirtec("yol_parca", "/api/stok/42"), ["api", "stok", "42"])
        self.assertEqual(belirtec("ajan_analiz", "Googlebot/2.1"), ["googlebot", "2.1"])
        # çok kelimeli arama metni boşluktan da bölünmeli ("odeme sepet" → iki belirteç)
        self.assertEqual(belirtec("yol_parca", "odeme sepet"), ["odeme", "sepet"])

    def test_cidr_sorgusu(self):
        self._yaz(S.es_log_belgesi({**ORNEK, "olay_zamani": "1999-01-01T10:00:03Z"})["_source"], "b")
        n = self.es.count(index=self.INDEKS, query={"term": {"ip_ag": "10.42.0.0/16"}})["count"]
        self.assertGreaterEqual(n, 1)


@unittest.skipIf(_mongo() is None, "MongoDB yok ya da koleksiyonlar kurulmamış (kur_es_mongo.py)")
class TestMongoCanli(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db = _mongo()[S.MONGO_DB]
        cls.pencere = datetime(1999, 1, 1, 10, 0, tzinfo=timezone.utc)

    @classmethod
    def tearDownClass(cls):
        cls.db[S.MONGO_CANLI_ALARMLAR].delete_many({"pencere_baslangic": cls.pencere})
        cls.db[S.MONGO_YAVAS_YOLLAR].delete_many({"pencere_baslangic": cls.pencere})

    def _satir(self, hata):
        return {"pencere_baslangic": self.pencere, "pencere_bitis": self.pencere + timedelta(minutes=5),
                "yol": "/odeme", "toplam_istek": 100, "hata_5xx_sayisi": hata}

    def test_alarm_upsert_idempotent(self):
        kol = self.db[S.MONGO_CANLI_ALARMLAR]
        for hata in (3, 3, 12):                    # aynı pencere 3 kez (yeniden oynatma + güncelleme)
            filtre, belge, _ = S.alarm_belgesi(self._satir(hata), esik=0.05, parti_id=1)
            kol.replace_one(filtre, belge, upsert=True)
        belgeler = list(kol.find({"pencere_baslangic": self.pencere}))
        self.assertEqual(len(belgeler), 1)
        self.assertEqual(belgeler[0]["alarm_durumu"], S.ALARM_VAR)

    def test_dogrulayici_metin_zamani_reddeder(self):
        from pymongo.errors import WriteError
        _, belge, _ = S.alarm_belgesi(self._satir(1), esik=0.05)
        belge = dict(belge, _id="hatali", pencere_baslangic="1999-01-01T10:00:00Z")
        with self.assertRaises(WriteError):
            self.db[S.MONGO_CANLI_ALARMLAR].insert_one(belge)

    def test_alarm_asamasi_iki_alanli_belge_kabul_edilir(self):
        """Ön → kesin: aynı _id üzerine yazılır; geçersiz aşama doğrulayıcıda reddedilir."""
        kol = self.db[S.MONGO_CANLI_ALARMLAR]
        filtre, belge, _ = S.alarm_belgesi(self._satir(30), esik=0.05, parti_id=1)
        kol.replace_one(filtre, dict(belge, alarm_asamasi="on", kesinlesme_zamani=None), upsert=True)
        kol.replace_one(filtre, dict(belge, alarm_asamasi="kesin", kesinlesme_zamani=self.pencere), upsert=True)
        belgeler = list(kol.find({"pencere_baslangic": self.pencere}))
        self.assertEqual(len(belgeler), 1)
        self.assertEqual(belgeler[0]["alarm_asamasi"], "kesin")
        from pymongo.errors import WriteError
        with self.assertRaises(WriteError):
            kol.replace_one(filtre, dict(belge, alarm_asamasi="belirsiz"), upsert=True)

    def test_yavas_yollar_gomulu(self):
        satirlar = [{"yol": f"/y{i}", "istek_sayisi": 5, "ort_sure_ms": 50.0, "p95_sure_ms": 90.0,
                     "toplam_bayt": 500} for i in range(10)]
        filtre, belge, _ = S.yavas_yollar_belgesi(self.pencere, self.pencere + timedelta(minutes=5), satirlar)
        kol = self.db[S.MONGO_YAVAS_YOLLAR]
        kol.replace_one(filtre, belge, upsert=True)
        son = kol.find_one({"pencere_baslangic": self.pencere})
        self.assertEqual(len(son["yollar"]), 10)
        plan = kol.find().sort("pencere_bitis", -1).limit(1).explain()
        self.assertIn("pencere_bitis_-1", json.dumps(plan, default=str))


if __name__ == "__main__":
    unittest.main()
