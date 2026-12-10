# -*- coding: utf-8 -*-
"""P8 yardımcıları (git dışı). araclar konteynerinde: python is/deney/p8/p8yard.py <komut> ..."""
import csv, json, os, sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, "/kit/is/deney/watermark")
import yardimci as w  # P5 yardımcıları: ilk_yigin, ofset_ulasti, bitenler, temizle, kayitlar, SORGULAR


def zaman(m):
    return datetime.fromisoformat(m.replace("Z", "+00:00"))


def yiginlar(jsonl, sorgu=None):
    return [x for x in w.kayitlar(jsonl) if x["tur"] == "yigin" and (sorgu is None or x["sorgu"] == sorgu)]


def bitis(y):
    return zaman(y["baslangic"]) + timedelta(milliseconds=y["sure_ms"].get("triggerExecution", 0))


def lag(y):
    k = (y.get("kaynak") or [{}])[0]
    son = (k.get("son_offset") or {}).get("web-loglari")
    yeni = (k.get("en_yeni") or {}).get("web-loglari")
    if not son or not yeni:
        return None
    return sum(max(0, yeni[p] - son.get(p, 0)) for p in yeni)


def canli(jsonl, sonra):
    """sonra'dan sonra yazılmış, girdili bir S1 yığını var mı (kendiliğinden toparlanma)."""
    t = zaman(sonra)
    yeni = [y for y in yiginlar(jsonl, "akis_alarm") if zaman(y["yazildi"]) > t and y["girdi"] > 0]
    print(f"sonra={sonra} yeni_girdili_yigin={len(yeni)}")
    return bool(yeni)


def toparlanma(jsonl, hedef_json, t_ref, sorgu="akis_alarm"):
    """t_ref'ten sonra bitişi hedef offset'e (tüm bölümlerde) ulaşan ilk yığının bitişi ve süre."""
    hedef = json.loads(hedef_json)["web-loglari"]
    t = zaman(t_ref)
    for y in yiginlar(jsonl, sorgu):
        son = ((y["kaynak"][0].get("son_offset") or {}).get("web-loglari") or {})
        if zaman(y["yazildi"]) > t and son and all(son.get(p, 0) >= hedef[p] for p in hedef):
            b = bitis(y)
            print(f"ilk_yigin_hedefe_ulasti batch={y['batch']} bitis={b.isoformat()} sure_s={(b - t).total_seconds():.1f}")
            return True
    print("hedefe ulasan yigin yok")
    return False


def zaman_cizelgesi(jsonl, t_stop, t_back):
    """Kesinti çevresinde yığın kayıtları: kesinti öncesi son, kesinti içindeki, sonrası ilk; en uzun boşluk."""
    ts, tb = zaman(t_stop), zaman(t_back)
    for sorgu in w.SORGULAR:
        ys = yiginlar(jsonl, sorgu)
        onceki = [y for y in ys if bitis(y) <= ts]
        icinde = [y for y in ys if ts < bitis(y) <= tb]
        sonra = [y for y in ys if bitis(y) > tb]
        bos = max(((zaman(b["baslangic"]) - bitis(a)).total_seconds() for a, b in zip(ys, ys[1:])), default=0)
        print(f"{sorgu}: yigin toplam={len(ys)} kesinti oncesi={len(onceki)} kesinti icinde={len(icinde)} sonrasi={len(sonra)} "
              f"en uzun yigin arasi bosluk={bos:.1f} s")
        if onceki:
            print(f"  kesinti oncesi son yigin: batch={onceki[-1]['batch']} bitis={bitis(onceki[-1]).isoformat()} girdi={onceki[-1]['girdi']}")
        for y in icinde[:5]:
            print(f"  kesinti icinde: batch={y['batch']} baslangic={y['baslangic']} sure_ms={y['sure_ms'].get('triggerExecution')} girdi={y['girdi']}")
        if sonra:
            print(f"  kesinti sonrasi ilk yigin: batch={sonra[0]['batch']} baslangic={sonra[0]['baslangic']} girdi={sonra[0]['girdi']}")
    bitti = [x for x in w.kayitlar(jsonl) if x["tur"] == "bitti"]
    for x in bitti:
        print(f"sorgu sonlandi: yazildi={x['yazildi']} hata={(x.get('hata') or 'yok')[:300]}")


def tepe_ozet(jsonl, bas, bit, stats_csv, offs_csv, cikti_json, yuk_s):
    """K2: yük penceresindeki yığın süresi, lag, durum, docker stats ve offset eğrisi özeti."""
    tb, te = zaman(bas), zaman(bit)
    s = {"sorgu": {}, "stats": {}}
    for sorgu in w.SORGULAR:
        ys = yiginlar(jsonl, sorgu)
        yuk = [y for y in ys if tb <= zaman(y["baslangic"]) <= te and y["girdi"] > 0]
        d = {"yigin_toplam": len(ys), "yuk_yigin": len(yuk)}
        if yuk:
            su = [y["sure_ms"].get("triggerExecution", 0) / 1000 for y in yuk]
            d.update(ort_yigin_s=sum(su) / len(su), en_cok_yigin_s=max(su),
                     ort_girdi=sum(y["girdi"] for y in yuk) / len(yuk),
                     ort_islem_hizi=sum((y.get("islem_hizi") or 0) for y in yuk) / len(yuk))
            lg = [(zaman(y["baslangic"]), lag(y)) for y in ys if tb <= zaman(y["baslangic"]) <= te + timedelta(seconds=150)]
            lg = [(t, v) for t, v in lg if v is not None]
            if lg:
                art = 0
                for (_, a), (_, b) in zip(reversed(lg[:-1]), reversed(lg[1:])):
                    if b > a:
                        art += 1
                    else:
                        break
                d.update(lag_ilk=lg[0][1], lag_en_cok=max(v for _, v in lg), lag_son=lg[-1][1], lag_kesintisiz_artan_son=art,
                         lag_seri=[v for _, v in lg][:40])
            snr = []
            for a, b in zip(ys, ys[1:]):
                if b["batch"] == a["batch"] + 1 and a["girdi"] > 0 and b["girdi"] > 0 and tb <= zaman(a["baslangic"]) <= te:
                    snr.append((bitis(b) - zaman(a["baslangic"])).total_seconds())
            if snr:
                d.update(gecikme_ust_ort_s=sum(snr) / len(snr), gecikme_ust_en_cok_s=max(snr))
        satir = [sum((o["satir"] or 0) for o in y["durum"]) for y in ys]
        bellek = [sum((o["bellek_bayt"] or 0) for o in y["durum"]) for y in ys]
        dusen = sum(sum((o["watermark_dusen"] or 0) for o in y["durum"]) for y in ys)
        d.update(durum_satir_en_cok=max(satir, default=0), durum_bellek_mb_en_cok=max(bellek, default=0) / 1e6, watermark_dusen=dusen)
        brk = [d2 for y in ys for d2 in [y["sure_ms"]]]
        if brk:
            keys = {k for b in brk for k in b}
            d["sure_dokumu_ort_s"] = {k: round(sum(b.get(k, 0) for b in brk) / len(brk) / 1000, 2) for k in sorted(keys)}
        s["sorgu"][sorgu] = d
    s["bitti"] = [{"yazildi": x["yazildi"], "hata": (x.get("hata") or "")[:300]} for x in w.kayitlar(jsonl) if x["tur"] == "bitti"]
    # docker stats: ad,cpu%,mem_mib
    if os.path.exists(stats_csv):
        satirlar = list(csv.reader(open(stats_csv, encoding="utf-8")))
        by = {}
        for r in satirlar:
            if len(r) >= 4:
                by.setdefault(r[1], []).append((float(r[2]), float(r[3])))
        for ad, v in by.items():
            s["stats"][ad] = {"cpu_en_cok": max(c for c, _ in v), "cpu_ort": sum(c for c, _ in v) / len(v),
                              "bellek_mib_en_cok": max(m for _, m in v), "ornek": len(v)}
    # offset eğrisi
    if os.path.exists(offs_csv):
        o = [(float(r[0]), int(r[1])) for r in csv.reader(open(offs_csv, encoding="utf-8")) if len(r) >= 2]
        if len(o) >= 2:
            s["offset_ornek"] = len(o)
            s["hiz_ort_offs_s"] = (o[-1][1] - o[0][1]) / (o[-1][0] - o[0][0]) if o[-1][0] > o[0][0] else None
    s["yuk_s"] = float(yuk_s)
    s1 = s["sorgu"].get("akis_alarm", {})
    kirik = []
    if any(d.get("ort_yigin_s", 0) > 30 for d in s["sorgu"].values()):
        kirik.append("i:yigin>30s")
    if any(d.get("lag_kesintisiz_artan_son", 0) >= 5 for d in s["sorgu"].values()):
        kirik.append("ii:lag-surekli-artiyor")
    if s["bitti"]:
        kirik.append("iii:sorgu-oldu")
    s["kirilma_olcutleri"] = kirik
    with open(cikti_json, "w", encoding="utf-8", newline="\n") as f:
        json.dump(s, f, ensure_ascii=False, indent=1)
        f.write("\n")
    print(json.dumps(s, ensure_ascii=False, indent=1))


GEC_BASLIK = ("etiket,W,gec_orani,gec_en_fazla_dk,gonderildi,offset_farki,tekil_temiz,akista_yazilan,kacan,kacan_yuzde,"
              "dropped_by_watermark_dedupe,dropped_by_watermark_toplulastirma,ilk_on_alarm_s,ort_yigin_s_s1,gecikme_ust_sinir_s_s1,"
              "on_alarm,alarm_gercek,alarm_tabloda,alarm_dogru,alarm_kacan,alarm_yanlis,"
              "durum_satir_en_cok_olaylar,durum_bellek_mb_olaylar,durum_satir_en_cok_s1,durum_bellek_mb_s1,hiz_gercek")


def csv_gec(meta_env, referans, kontrol, hedef):
    m = dict(l.strip().split("=", 1) for l in open(meta_env, encoding="utf-8") if "=" in l)
    r = json.load(open(referans, encoding="utf-8"))
    k = json.load(open(kontrol, encoding="utf-8"))
    sq = k["ilerleme"]["sorgu"]

    def op(q, ad, alan):
        return sq[q]["operator"].get(ad, {}).get(alan)

    def durum(q):
        o = sq[q]["operator"]
        return (sum(v["en_cok_durum_satiri"] for v in o.values()), sum(v["en_cok_bellek_bayt"] for v in o.values()) / 1e6)

    x0 = (k["tablolar"].get("x0") or [{}])[0]
    on = k["tablolar"]["on_kesin"]["uretim_sonrasi"]
    sure = (zaman(m["ANA_BIT"]) - zaman(m["ANA_BAS"])).total_seconds()
    ds_o, db_o = durum("olaylar")
    ds_1, db_1 = durum("akis_alarm")
    f = lambda v, n=2: "" if v is None else (f"{v:.{n}f}" if isinstance(v, float) else str(v))
    satir = [m["ETIKET"], m["W"], m["GEC"], m["GECDK"], m["GOND"], r["offset_farki"], r["tekil_temiz"], r["akista_yazilan"],
             r["kacan"], f(r["kacan_yuzde"], 4), op("olaylar", "dedupeWithinWatermark", "watermark_dusen"),
             op("akis_alarm", "stateStoreSave", "watermark_dusen"), f(x0.get("ilk_on_alarm_s"), 1),
             f(sq["akis_alarm"].get("ana_yigin_ort_s")), f(sq["akis_alarm"].get("ana_gecikme_en_cok_s")), on["on_alarm_verilen"],
             r.get("alarm_gercek", ""), r.get("alarm_tabloda", ""), r.get("alarm_dogru", ""), r.get("alarm_kacan", ""),
             r.get("alarm_yanlis", ""), ds_o, f(db_o), ds_1, f(db_1), f(int(m["GOND"]) / sure, 1)]
    yeni = not os.path.exists(hedef) or os.path.getsize(hedef) == 0
    with open(hedef, "a", encoding="utf-8", newline=chr(10)) as fh:
        if yeni:
            fh.write(GEC_BASLIK + chr(10))
        fh.write(",".join(str(v) for v in satir) + chr(10))
    print("csv satiri eklendi:", hedef)


TEPE_BASLIK = ("etiket,uretici_sayisi,hiz_her_uretici,gonderildi_uretici,offset_farki,yuk_s,hiz_offset_s,"
               "s1_ort_yigin_s,s1_en_cok_yigin_s,s2_ort_yigin_s,olaylar_ort_yigin_s,s1_ort_islem_hizi,"
               "s1_lag_ilk,s1_lag_en_cok,s1_lag_son,s1_lag_artan_son,s1_gecikme_ust_en_cok_s,ilk_on_alarm_s,"
               "durum_satir_olaylar,durum_bellek_mb_olaylar,durum_satir_s1,durum_bellek_mb_s1,"
               "spark_cpu_en_cok,spark_mem_mib_en_cok,kafka_cpu_en_cok,kafka_mem_mib_en_cok,s3_cpu_en_cok,araclar_cpu_en_cok,"
               "oomkilled,sorgu_oldu,bosaltma,kirilma_olcutleri")


def csv_tepe(meta_env, ozet_json, kontrol_json, hedef):
    m = dict(l.strip().split("=", 1) for l in open(meta_env, encoding="utf-8") if "=" in l)
    o = json.load(open(ozet_json, encoding="utf-8"))
    try:
        k = json.load(open(kontrol_json, encoding="utf-8"))
        x0 = (k["tablolar"].get("x0") or [{}])[0]
    except Exception:
        x0 = {}
    q = o["sorgu"]; st = o["stats"]
    g = lambda d, a: d.get(a) if d else None
    f = lambda v, n=2: "" if v is None else (f"{v:.{n}f}" if isinstance(v, float) else str(v))
    s1, s2, ol = q.get("akis_alarm", {}), q.get("akis_yavas_yol", {}), q.get("olaylar", {})
    sat = [m["ETIKET"], m["NPROC"], m["HIZ"], m["GOND"], m["OFFFARK"], m["YUK_S"], f(int(m["OFFFARK"]) / float(m["YUK_S"]), 0),
           f(s1.get("ort_yigin_s")), f(s1.get("en_cok_yigin_s")), f(s2.get("ort_yigin_s")), f(ol.get("ort_yigin_s")),
           f(s1.get("ort_islem_hizi"), 0), f(s1.get("lag_ilk"), 0), f(s1.get("lag_en_cok"), 0), f(s1.get("lag_son"), 0),
           f(s1.get("lag_kesintisiz_artan_son"), 0), f(s1.get("gecikme_ust_en_cok_s")), f(x0.get("ilk_on_alarm_s"), 1),
           f(ol.get("durum_satir_en_cok"), 0), f(ol.get("durum_bellek_mb_en_cok")), f(s1.get("durum_satir_en_cok"), 0),
           f(s1.get("durum_bellek_mb_en_cok")),
           f(g(st.get("bsm461-spark"), "cpu_en_cok"), 0), f(g(st.get("bsm461-spark"), "bellek_mib_en_cok"), 0),
           f(g(st.get("bsm461-kafka"), "cpu_en_cok"), 0), f(g(st.get("bsm461-kafka"), "bellek_mib_en_cok"), 0),
           f(g(st.get("bsm461-s3"), "cpu_en_cok"), 0), f(g(st.get("bsm461-araclar"), "cpu_en_cok"), 0),
           m["OOM"], len(o["bitti"]), m["BOSALTMA"].replace(",", ";"), "|".join(o["kirilma_olcutleri"]) or "yok"]
    yeni = not os.path.exists(hedef) or os.path.getsize(hedef) == 0
    with open(hedef, "a", encoding="utf-8", newline=chr(10)) as fh:
        if yeni:
            fh.write(TEPE_BASLIK + chr(10))
        fh.write(",".join(str(v) for v in sat) + chr(10))
    print("csv satiri eklendi:", hedef)


if __name__ == "__main__":
    komut, *a = sys.argv[1:]
    if komut == "ilk-yigin":
        sys.exit(0 if w.ilk_yigin(*a) else 2)
    elif komut == "ofset-ulasti":
        sys.exit(0 if w.ofset_ulasti(*a) else 2)
    elif komut == "bitenler":
        sys.exit(0 if w.bitenler(*a) else 3)
    elif komut == "temizle":
        w.temizle(*a)
    elif komut == "ozet":
        w.ozet()
    elif komut == "canli":
        sys.exit(0 if canli(*a) else 2)
    elif komut == "toparlanma":
        sys.exit(0 if toparlanma(*a) else 2)
    elif komut == "zaman":
        zaman_cizelgesi(*a)
    elif komut == "tepe-ozet":
        tepe_ozet(*a)
    elif komut == "csv-gec":
        csv_gec(*a)
    elif komut == "csv-tepe":
        csv_tepe(*a)
    elif komut == "say":
        for k in w.KOVALAR:
            n = list(w.tum_nesneler(k, a[0] if a else ""))
            print(f"{k}/{a[0] if a else ''}: {len(n)} nesne")
