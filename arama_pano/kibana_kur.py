# -*- coding: utf-8 -*-
"""Z9 — Kibana veri görünümleri + "E-Ticaret Web Log İzleme Panosu" (Kişi 3).

İki kip:
  python arama_pano/kibana_kur.py              → arama_pano/kibana_dashboard.ndjson'u Kibana'ya İÇE AKTARIR
  python arama_pano/kibana_kur.py --olustur    → panoyu koddan yeniden kurar ve ndjson'a DIŞA AKTARIR

  docker compose --profile pano up -d
  docker compose exec araclar python arama_pano/kibana_kur.py
  → http://localhost:5601/app/dashboards#/view/e-ticaret-web-log-panosu

Paneller (proje planı 6.4; hepsi web-loglari-* üzerinden, ES'e yazılan maskeli veriden):
  1. Zaman serisi — saatlik istek sayısı (çizgi)
  2. Zaman serisi — saatlik 5xx hata sayısı (kırmızı çizgi: patlamalar)
  3. En yavaş 10 yol şablonu — p95 ve ortalama sure_ms (yatay çubuk)
  4. HTTP durum sınıfı dağılımı (halka)
  5. Maskeli IP blokları / kurum türü / hata sayısı (tablo)
  6. Akış alarmları (log-alarmlar-*) — Kişi 2'nin akış işi yazınca dolar
"""
import argparse
import json
import os
import sys
import urllib.error
import urllib.request

BURASI = os.path.dirname(os.path.abspath(__file__))
KIBANA = os.environ.get("KIBANA_ADRES", "http://kibana:5601")
NDJSON = os.path.join(BURASI, "kibana_dashboard.ndjson")
PANO_ID = "e-ticaret-web-log-panosu"

VERI_GORUNUMLERI = [
    ("web-loglari", "web-loglari-*", "olay_zamani", "Web logları (maskeli)"),
    ("log-alarmlar", "log-alarmlar-*", "pencere_baslangic", "Akış alarmları (5xx)"),
    ("log-yavas-yollar", "log-yavas-yollar-*", "pencere_baslangic", "Akış: en yavaş yollar"),
]

RENK_5XX = "#ec4647"


def istek(yontem, yol, govde=None, ndjson=None):
    url = KIBANA + yol
    basliklar = {"kbn-xsrf": "true"}
    veri = None
    if ndjson is not None:
        sinir = "----bsm461sinir"
        veri = (f"--{sinir}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"pano.ndjson\"\r\n"
                f"Content-Type: application/ndjson\r\n\r\n").encode() + ndjson.encode("utf-8") + f"\r\n--{sinir}--\r\n".encode()
        basliklar["Content-Type"] = f"multipart/form-data; boundary={sinir}"
    elif govde is not None:
        veri = json.dumps(govde).encode("utf-8")
        basliklar["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=veri, headers=basliklar, method=yontem)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        raise SystemExit(f"Kibana {yontem} {yol} → {e.code}: {e.read().decode()[:800]}")


# ─────────────────────────────────────────────────────────── Lens yardımcıları
def kolon_tarih(alan="olay_zamani", aralik="1h"):
    return {"label": alan, "dataType": "date", "operationType": "date_histogram", "sourceField": alan,
            "isBucketed": True, "scale": "interval",
            "params": {"interval": aralik, "includeEmptyRows": True, "dropPartials": False}}


def kolon_sayi(etiket, filtre=None):
    k = {"label": etiket, "customLabel": True, "dataType": "number", "operationType": "count",
         "sourceField": "___records___", "isBucketed": False, "scale": "ratio", "params": {"emptyAsNull": False}}
    if filtre:
        k["filter"] = {"query": filtre, "language": "kuery"}
    return k


def kolon_terimler(alan, etiket, boyut, sirala_kolon, diger=False):
    return {"label": etiket, "customLabel": True, "dataType": "string", "operationType": "terms",
            "sourceField": alan, "isBucketed": True, "scale": "ordinal",
            "params": {"size": boyut, "orderBy": {"type": "column", "columnId": sirala_kolon},
                       "orderDirection": "desc", "otherBucket": diger, "missingBucket": False,
                       "parentFormat": {"id": "terms"}}}


def kolon_metrik(islem, alan, etiket, **params):
    return {"label": etiket, "customLabel": True, "dataType": "number", "operationType": islem,
            "sourceField": alan, "isBucketed": False, "scale": "ratio", "params": params}


def lens(lid, baslik, gorsel_tipi, kolonlar, sira, gorsel, veri_gorunumu="web-loglari", sorgu=""):
    return {
        "type": "lens", "id": lid,
        "attributes": {
            "title": baslik, "description": "", "visualizationType": gorsel_tipi,
            "state": {
                "datasourceStates": {"formBased": {"layers": {"l1": {
                    "columns": kolonlar, "columnOrder": sira, "incompleteColumns": {}}}}},
                "visualization": gorsel,
                "query": {"query": sorgu, "language": "kuery"},
                "filters": [], "internalReferences": [], "adHocDataViews": {},
            },
        },
        "references": [{"type": "index-pattern", "id": veri_gorunumu, "name": "indexpattern-datasource-layer-l1"}],
    }


def xy(seri_tipi, x, y, bol=None, renkler=None, eksen_basligi=None):
    katman = {"layerId": "l1", "layerType": "data", "seriesType": seri_tipi, "xAccessor": x, "accessors": y}
    if bol:
        katman["splitAccessor"] = bol
        katman["palette"] = {"type": "palette", "name": "default"}
    if renkler:
        katman["yConfig"] = [{"forAccessor": a, "color": c} for a, c in renkler.items()]
    g = {"legend": {"isVisible": True, "position": "bottom"}, "valueLabels": "hide",
         "preferredSeriesType": seri_tipi, "fittingFunction": "None", "layers": [katman],
         "axisTitlesVisibilitySettings": {"x": False, "yLeft": True, "yRight": True}}
    if eksen_basligi:
        g["yTitle"] = eksen_basligi
    return g


def nesneler():
    o = []
    for vid, desen, zaman, ad in VERI_GORUNUMLERI:
        o.append({"type": "index-pattern", "id": vid,
                  "attributes": {"title": desen, "timeFieldName": zaman, "name": ad}, "references": []})

    o.append(lens("pano-istek-sayisi", "1 · İstek sayısı (zaman serisi)", "lnsXY",
                  {"x": kolon_tarih(), "y": kolon_sayi("İstek sayısı")}, ["x", "y"],
                  xy("line", "x", ["y"], eksen_basligi="istek / saat")))

    o.append(lens("pano-durum-payi", "2 · 5xx hata sayısı — saatlik patlamalar (zaman serisi)", "lnsXY",
                  {"x": kolon_tarih(), "y": kolon_sayi("5xx hata", filtre='durum_sinifi : "5xx"')}, ["x", "y"],
                  xy("line", "x", ["y"], renkler={"y": RENK_5XX}, eksen_basligi="5xx / saat")))

    o.append(lens("pano-yavas-yollar", "3 · En yavaş 10 yol şablonu (p95 ve ortalama sure_ms)", "lnsXY",
                  {"x": kolon_terimler("yol_sablon", "Yol şablonu", 10, "p95"),
                   "p95": kolon_metrik("percentile", "sure_ms", "p95 sure_ms", percentile=95),
                   "ort": kolon_metrik("average", "sure_ms", "Ortalama sure_ms")}, ["x", "p95", "ort"],
                  xy("bar_horizontal", "x", ["p95", "ort"], eksen_basligi="ms")))

    o.append(lens("pano-durum-dagilimi", "4 · HTTP durum sınıfı dağılımı", "lnsPie",
                  {"g": kolon_terimler("durum_sinifi", "Durum sınıfı", 4, "m"),
                   "m": kolon_sayi("İstek")}, ["g", "m"],
                  {"shape": "donut", "layers": [{
                      "layerId": "l1", "layerType": "data", "primaryGroups": ["g"], "metrics": ["m"],
                      "numberDisplay": "percent", "categoryDisplay": "default", "legendDisplay": "default",
                      "nestedLegend": False, "emptySizeRatio": 0.4}]}))

    o.append(lens("pano-ip-tablosu", "5 · En çok istek atan maskeli /24 blokları (KVKK)", "lnsDatatable",
                  {"ip": kolon_terimler("ip_maskeli", "IP bloğu (/24)", 10, "n"),
                   "kurum": kolon_terimler("kurum_turu", "Kurum türü", 1, "n"),
                   "n": kolon_sayi("İstek"),
                   "h": kolon_sayi("4xx/5xx", filtre="durum >= 400"),
                   "bot": kolon_sayi("Bot isteği", filtre="bot_mu : true")}, ["ip", "kurum", "n", "h", "bot"],
                  {"layerId": "l1", "layerType": "data",
                   "columns": [{"columnId": c} for c in ("ip", "kurum", "n", "h", "bot")]}))

    o.append(lens("pano-akis-alarmlari", "6 · Akış alarmları — 5xx oranı eşiği aşan yollar (log-alarmlar-*)",
                  "lnsDatatable",
                  {"yol": kolon_terimler("yol", "Yol", 10, "n"),
                   "n": kolon_sayi("Alarm sayısı"),
                   "son": kolon_metrik("max", "hata_orani", "En yüksek 5xx oranı")}, ["yol", "n", "son"],
                  {"layerId": "l1", "layerType": "data", "columns": [{"columnId": c} for c in ("yol", "n", "son")]},
                  veri_gorunumu="log-alarmlar", sorgu='alarm_durumu : "ALARM"'))

    yerlesim = [("pano-istek-sayisi", 0, 0, 24, 13), ("pano-durum-payi", 24, 0, 24, 13),
                ("pano-yavas-yollar", 0, 13, 24, 15), ("pano-durum-dagilimi", 24, 13, 24, 15),
                ("pano-ip-tablosu", 0, 28, 30, 14), ("pano-akis-alarmlari", 30, 28, 18, 14)]
    paneller, ref = [], []
    for i, (lid, x, y, w, h) in enumerate(yerlesim, start=1):
        pid = f"p{i}"
        paneller.append({"type": "lens", "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pid},
                         "panelIndex": pid, "embeddableConfig": {"enhancements": {}},
                         "panelRefName": f"panel_{pid}"})
        ref.append({"name": f"{pid}:panel_{pid}", "type": "lens", "id": lid})
    o.append({"type": "dashboard", "id": PANO_ID, "references": ref, "attributes": {
        "title": "E-Ticaret Web Log İzleme Panosu (Şablon 1)",
        "description": "BSM461 Z9 · kaynak: web-loglari-* (KVKK maskeli) ve log-alarmlar-* · 10 sn'de bir yenilenir",
        "panelsJSON": json.dumps(paneller), "timeRestore": True, "timeFrom": "now-15d", "timeTo": "now",
        "refreshInterval": {"pause": False, "value": 10000},
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": True, "hidePanelTitles": False}),
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"},
                                                                  "filter": []})}}})
    return o


def olustur():
    for n in nesneler():
        istek("POST", f"/api/saved_objects/{n['type']}/{n['id']}?overwrite=true",
              {"attributes": n["attributes"], "references": n["references"]})
        print(f"  ✓ {n['type']:<14} {n['id']}")
    disa = istek("POST", "/api/saved_objects/_export",
                 {"objects": [{"type": "dashboard", "id": PANO_ID}], "includeReferencesDeep": True,
                  "excludeExportDetails": True})
    satirlar = sorted((json.loads(s) for s in disa.splitlines() if s.strip()), key=lambda d: (d["type"], d["id"]))
    for d in satirlar:                       # makineye özgü alanlar dosyaya girmesin
        for alan in ("updated_at", "created_at", "version", "namespaces", "updated_by", "created_by"):
            d.pop(alan, None)
    with open(NDJSON, "w", encoding="utf-8") as f:
        for d in satirlar:
            f.write(json.dumps(d, ensure_ascii=False, sort_keys=True) + "\n")
    print(f"✓ {len(satirlar)} nesne → {NDJSON}")


def ice_aktar():
    with open(NDJSON, encoding="utf-8") as f:
        sonuc = json.loads(istek("POST", "/api/saved_objects/_import?overwrite=true", ndjson=f.read()))
    if not sonuc.get("success"):
        raise SystemExit(f"İçe aktarma hatası: {json.dumps(sonuc.get('errors'), ensure_ascii=False)[:1500]}")
    print(f"✓ {sonuc['successCount']} nesne içe aktarıldı → {KIBANA.replace('kibana', 'localhost')}"
          f"/app/dashboards#/view/{PANO_ID}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--olustur", action="store_true", help="koddan kur ve ndjson'a dışa aktar")
    a = ap.parse_args()
    durum = json.loads(istek("GET", "/api/status"))
    print(f"Kibana {durum['version']['number']} ({KIBANA}) · durum {durum['status']['overall']['level']}")
    olustur() if a.olustur else ice_aktar()


if __name__ == "__main__":
    main()
