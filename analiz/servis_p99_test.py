# -*- coding: utf-8 -*-
"""Z6 — MongoDB servis deposu erişim desenleri için gecikme ölçümü (p50 / p95 / p99) (Kişi 3).

Erişim deseni tablosundaki her sorgu (arama_pano/mongo_sema.json → erisim_desenleri) N kez çalıştırılır;
süre istemciden ölçülür (ağ gidiş-dönüşü + imleci sonuna kadar okumak dahil). Ölçüm 3 tur tekrarlanır.
Senaryo kartındaki sınır: p99 ≤ 200 ms.

  docker compose exec araclar python analiz/servis_p99_test.py              # 3 tur × 1.000 sorgu
  docker compose exec araclar python analiz/servis_p99_test.py --kaydet     # + kanit/olcumler.csv'ye yaz

Ek olarak bir karşılaştırma: aynı sorgu indeks KULLANILMADAN ({$natural: 1} ipucu = koleksiyon taraması)
— indeksin p99'a etkisini rapora koymak için.
"""
import argparse
import csv
import os
import random
import statistics
import sys
import time
from datetime import date, datetime, timedelta, timezone

KOK = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(KOK, "arama_pano"))
import sozlesme as S  # noqa: E402

MONGO_ADRES = os.environ.get("MONGO_ADRES", "mongodb://mongo:27017")
OLCUMLER = os.path.join(KOK, "kanit", "olcumler.csv")
CIKTI = os.path.join(KOK, "kanit", "servis-p99.txt")
SINIR_MS = 200.0


def yuzdelik(degerler, p):
    s = sorted(degerler)
    k = (len(s) - 1) * p / 100
    a, b = int(k), min(int(k) + 1, len(s) - 1)
    return s[a] + (s[b] - s[a]) * (k - a)


def plan_asamasi(kol, filtre, sirala=None, limit=0, ipucu=None):
    imlec = kol.find(filtre)
    if sirala:
        imlec = imlec.sort(sirala)
    if limit:
        imlec = imlec.limit(limit)
    if ipucu:
        imlec = imlec.hint(ipucu)
    plan = imlec.explain()["queryPlanner"]["winningPlan"]
    asamalar = []
    while plan:
        asamalar.append(plan.get("stage") + (f"({plan['indexName']})" if "indexName" in plan else ""))
        plan = plan.get("inputStage") or (plan.get("inputStages") or [None])[0]
    return " ← ".join(asamalar)


def desenler(db):
    sa = db[S.MONGO_SAATLIK_ANALIZ]
    ys = db[S.MONGO_YOL_SAGLIK]
    kurumlar = sa.distinct("kurum_turu")
    yol_yontem = list(ys.aggregate([{"$group": {"_id": {"yol": "$yol", "yontem": "$yontem"}}}]))
    idler = [d["_id"] for d in ys.find({}, {"_id": 1})]
    if not kurumlar or not idler:
        raise SystemExit("Koleksiyonlar boş: önce analiz/mongo_yukle.py çalıştırın.")
    r = random.Random(461)

    d = [
        ("S1 kurum türünün 24 saatlik profili", sa,
         lambda: ({"kurum_turu": r.choice(kurumlar)}, [("tr_saat", 1)], 0, None)),
        ("S2 bir saatteki tüm kurum türleri", sa,
         lambda: ({"tr_saat": r.randint(0, 23)}, None, 0, None)),
        ("S3 en sorunlu 15 kombinasyon (Pareto)", ys,
         lambda: ({}, [("hata_sayisi", -1)], 15, None)),
        ("S4 bir yolun ülke/kurum kırılımı", ys,
         lambda: (dict(r.choice(yol_yontem)["_id"]), None, 0, None)),
        ("S5 tek belge (_id)", ys,
         lambda: ({"_id": r.choice(idler)}, None, 0, None)),
        ("S4' aynı sorgu İNDEKSSİZ (koleksiyon taraması)", ys,
         lambda: (dict(r.choice(yol_yontem)["_id"]), None, 0, {"$natural": 1})),
    ]
    ca = db[S.MONGO_CANLI_ALARMLAR]
    if ca.estimated_document_count():
        d.append(("A1 aktif alarmlar (son 10 dk)", ca,
                  lambda: ({"alarm_durumu": S.ALARM_VAR,
                            "pencere_bitis": {"$gte": datetime.now(timezone.utc) - timedelta(minutes=10)}},
                           [("pencere_baslangic", -1)], 0, None)))
    yy = db[S.MONGO_YAVAS_YOLLAR]
    if yy.estimated_document_count():
        d.append(("A2 son pencerenin en yavaş 10 yolu", yy, lambda: ({}, [("pencere_bitis", -1)], 1, None)))
    return d


def calistir(kol, uret, adet, isinma=50):
    sureler = []
    for i in range(adet + isinma):
        filtre, sirala, limit, ipucu = uret()
        t0 = time.perf_counter()
        imlec = kol.find(filtre)
        if sirala:
            imlec = imlec.sort(sirala)
        if limit:
            imlec = imlec.limit(limit)
        if ipucu:
            imlec = imlec.hint(ipucu)
        for _ in imlec:
            pass
        if i >= isinma:
            sureler.append((time.perf_counter() - t0) * 1000)
    return sureler


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--adet", type=int, default=1000, help="tur başına sorgu sayısı")
    ap.add_argument("--tur", type=int, default=3)
    ap.add_argument("--kaydet", action="store_true", help="kanit/olcumler.csv'ye Z6 satırlarını yaz")
    ap.add_argument("--not", dest="not_", default="", help="olcumler.csv notu (ör. makine bilgisi)")
    a = ap.parse_args()

    from pymongo import MongoClient
    istemci = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=5000)
    db = istemci[S.MONGO_DB]
    surum = istemci.server_info()["version"]

    satirlar_txt = [
        f"Z6 — SERVİS DEPOSU GECİKME ÖLÇÜMÜ · MongoDB {surum} · {MONGO_ADRES}",
        f"{a.tur} tur × {a.adet} sorgu (+50 ısınma) · süre = istemcide find() + imleci sonuna kadar okuma",
        f"Senaryo kartı sınırı: p99 ≤ {SINIR_MS:.0f} ms · tarih {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC",
        f"Belge sayıları: saatlik_analiz {db[S.MONGO_SAATLIK_ANALIZ].count_documents({})} · "
        f"yol_saglik_ozeti {db[S.MONGO_YOL_SAGLIK].count_documents({})} · "
        f"canli_alarmlar {db[S.MONGO_CANLI_ALARMLAR].count_documents({})} · "
        f"yavas_yollar {db[S.MONGO_YAVAS_YOLLAR].count_documents({})}",
        "",
        f"{'Sorgu':<46} {'p50':>7} {'p95':>7} {'p99':>7} {'maks':>7}  {'p99≤200':<8} plan",
    ]
    csv_satirlari = []
    for ad, kol, uret in desenler(db):
        turlar = [calistir(kol, uret, a.adet) for _ in range(a.tur)]
        hepsi = [x for t in turlar for x in t]
        p = {q: yuzdelik(hepsi, q) for q in (50, 95, 99)}
        ornek = uret()
        plan = plan_asamasi(kol, ornek[0], ornek[1], ornek[2], ornek[3])
        uygun = "EVET" if p[99] <= SINIR_MS else "HAYIR"
        satirlar_txt.append(f"{ad:<46} {p[50]:7.2f} {p[95]:7.2f} {p[99]:7.2f} {max(hepsi):7.2f}  "
                            f"{uygun:<8} {plan}")
        kod = ad.split()[0]
        for q in (50, 95, 99):
            tur_deg = [round(yuzdelik(t, q), 3) for t in turlar]
            csv_satirlari.append(["Z6", f"mongo_gecikme_{kod}", f"p{q}", *tur_deg[:3], *[""] * (3 - len(tur_deg[:3])),
                                  round(statistics.mean(tur_deg), 3), "ms", date.today().isoformat(),
                                  f"{ad}; {a.adet} sorgu/tur; {a.not_}".strip("; ")])
    satirlar_txt.append("")
    satirlar_txt.append("Tüm süreler milisaniye (ms). Tur değerleri: kanit/olcumler.csv (Z6, mongo_gecikme_*).")
    metin = "\n".join(satirlar_txt) + "\n"
    print(metin)
    open(CIKTI, "w", encoding="utf-8").write(metin)
    print(f"✓ {CIKTI}")

    if a.kaydet:
        with open(OLCUMLER, encoding="utf-8", newline="") as f:
            okuyucu = csv.reader(f)
            baslik = next(okuyucu)
            eski = [r for r in okuyucu if r and not (r[0] == "Z6" and r[1].startswith("mongo_gecikme_"))]
        with open(OLCUMLER, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(baslik)
            w.writerows(eski)
            w.writerows(csv_satirlari)
        print(f"✓ {OLCUMLER} ← {len(csv_satirlari)} Z6 satırı")


if __name__ == "__main__":
    main()
