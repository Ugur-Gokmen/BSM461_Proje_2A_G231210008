# -*- coding: utf-8 -*-
"""P6 yeniden başlatma deneyi yardımcıları (git dışı). araclar konteynerinde: python is/deney/restart/yardimci.py ..."""
import json, os, re, sys, time
from datetime import datetime, timezone
sys.path.insert(0, "/kit/araclar")
from ortak import s3

SORGULAR = ("akis_alarm", "akis_yavas_yol", "olaylar")
LF = chr(10)


def anahtarlar(kova, onek):
    for sayfa in s3().get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
        for o in sayfa.get("Contents", []):
            yield o["Key"]


def oku(kova, anahtar):
    return s3().get_object(Bucket=kova, Key=anahtar)["Body"].read().decode("utf-8", "replace")


def temizle(etiket):
    c = s3()
    for kova, onek in (("tablolar", f"akis_deney/{etiket}/"), ("islenmis", f"akis_deney/{etiket}/"),
                       ("islenmis", f"_checkpoint/akis_deney/{etiket}/")):
        a = list(anahtarlar(kova, onek))
        for i in range(0, len(a), 500):
            c.delete_objects(Bucket=kova, Delete={"Objects": [{"Key": k} for k in a[i:i + 500]]})
        print(f"silindi {kova}/{onek}: {len(a)} nesne")


def kayitlar(jsonl):
    try:
        with open(jsonl, encoding="utf-8") as f:
            sonuc = []
            for s in f:
                if s.strip().endswith("}"):
                    sonuc.append(json.loads(s))
            return sonuc
    except FileNotFoundError:
        return []


def kosular(jsonl):
    return [x["kosu_id"] for x in kayitlar(jsonl) if x["tur"] == "parametre"]


def zaman(m):
    return datetime.fromisoformat(m.replace("Z", "+00:00"))


def ilk_yigin(jsonl):
    var = {x["sorgu"] for x in kayitlar(jsonl) if x["tur"] == "yigin" and x["batch"] == 0}
    return all(s in var for s in SORGULAR)


def tetik_arasi(jsonl, en_cok_s="120"):
    """Üç sorgunun da içinde bulunulan 30 s tetiğin yığınını bitirdiği an gelene dek bekler."""
    son = time.time() + float(en_cok_s)
    while time.time() < son:
        simdi = time.time()
        sinir = simdi - simdi % 30
        if simdi - sinir < 24:
            k = [x for x in kayitlar(jsonl) if x["tur"] == "yigin"]
            tamam = {x["sorgu"] for x in k if zaman(x["baslangic"]).timestamp() >= sinir - 0.5}
            if all(s in tamam for s in SORGULAR):
                print(f"tetikler arası: tetik sınırından {simdi - sinir:.1f} s sonra")
                return True
        time.sleep(0.3)
    return False


def ofset_ulasti(jsonl, hedef_json):
    hedef = json.loads(hedef_json)["web-loglari"]
    k = kayitlar(jsonl)
    son_kosu = kosular(jsonl)[-1]
    eksik = []
    for s in SORGULAR:
        y = [x for x in k if x["tur"] == "yigin" and x["sorgu"] == s and x["kosu_id"] == son_kosu]
        if not y:
            eksik.append(f"{s}: yığın yok")
            continue
        son = (y[-1]["kaynak"][0]["son_offset"] or {}).get("web-loglari", {})
        geri = sum(hedef[p] - son.get(p, 0) for p in hedef if son.get(p, 0) < hedef[p])
        if geri:
            eksik.append(f"{s}: {geri} offset eksik")
    print("; ".join(eksik) if eksik else "tamam")
    return not eksik


def bitenler(jsonl):
    """Son koşuda beklenmedik biçimde sonlanan sorgu var mı."""
    son = kosular(jsonl)[-1]
    b = [x for x in kayitlar(jsonl) if x["tur"] == "bitti" and x["kosu_id"] == son]
    for x in b:
        print(x.get("hata") or "hatasız sonlandı")
    return not b


def ofset_satiri(metin):
    satirlar = [s for s in metin.split(LF) if s.strip()]
    meta = json.loads(satirlar[1])
    return json.loads(satirlar[2])["web-loglari"], meta.get("batchWatermarkMs")


def checkpoint(etiket, cikti):
    """Her sorgu için son offsets/k ve commits/k."""
    r = {}
    for s in SORGULAR:
        onek = f"_checkpoint/akis_deney/{etiket}/{s}/"
        no = lambda alt: sorted(int(a.rsplit("/", 1)[1]) for a in anahtarlar("islenmis", onek + alt + "/")
                                if a.rsplit("/", 1)[1].isdigit())
        o, c = no("offsets"), no("commits")
        d = r[s] = {"son_offsets": o[-1] if o else None, "son_commits": c[-1] if c else None, "icerik": {}}
        for b in sorted({x for x in (d["son_offsets"], d["son_commits"]) if x is not None}):
            of, wm = ofset_satiri(oku("islenmis", f"{onek}offsets/{b}"))
            d["icerik"][str(b)] = {"offset": of, "toplam": sum(of.values()), "watermark_ms": wm}
        d["commitsiz"] = d["son_offsets"] if d["son_offsets"] != d["son_commits"] else None
    with open(cikti, "w", encoding="utf-8", newline=LF) as f:
        json.dump(r, f, indent=1)
    for s, d in r.items():
        parca = [f"offsets/{b} bitiş toplamı {v['toplam']} (watermark_ms {v['watermark_ms']})"
                 for b, v in d["icerik"].items()]
        print(f"{s}: son offsets/{d['son_offsets']} · son commits/{d['son_commits']} · "
              f"commit'siz yığın: {d['commitsiz']} · " + " · ".join(parca))


def delta_log(etiket, cikti):
    """akis_alarm tablosunun sürümleri (işlem, zaman, kaynak satır)."""
    onek = f"akis_deney/{etiket}/akis_alarm/_delta_log/"
    r = []
    for a in sorted(anahtarlar("tablolar", onek)):
        ad = a[len(onek):]
        if not re.fullmatch(r"\d{20}\.json", ad):
            continue
        for s in oku("tablolar", a).split(LF):
            if s.startswith('{"commitInfo"'):
                c = json.loads(s)["commitInfo"]
                m = c.get("operationMetrics", {})
                r.append({"surum": int(ad[:20]), "islem": c.get("operation"), "ms": c.get("timestamp"),
                          "kaynak_satir": m.get("numSourceRows"), "eklenen": m.get("numTargetRowsInserted"),
                          "guncellenen": m.get("numTargetRowsUpdated")})
    with open(cikti, "w", encoding="utf-8", newline=LF) as f:
        json.dump(r, f, indent=1)
    for v in r[-6:]:
        t = datetime.fromtimestamp(v["ms"] / 1000, tz=timezone.utc)
        print(f"sürüm {v['surum']} {v['islem']} {t:%H:%M:%S.%f} kaynak={v['kaynak_satir']} "
              f"eklenen={v['eklenen']} güncellenen={v['guncellenen']}")


def metadata_durumu(etiket):
    """(_spark_metadata dosyaları, kayıtlı dosya adları, diskteki Parquet adları)"""
    onek = f"akis_deney/{etiket}/log/"
    meta, parquet = {}, []
    for a in anahtarlar("islenmis", onek):
        if "/_spark_metadata/" in a:
            ad = a.rsplit("/", 1)[1]
            if re.fullmatch(r"\d+(\.compact)?", ad):
                meta[ad] = [json.loads(s)["path"].rsplit("/", 1)[1]
                            for s in oku("islenmis", a).split(LF) if s.startswith("{")]
        elif a.endswith(".parquet") and "/_temporary/" not in a:
            parquet.append(a[len(onek):])
    kayitli = {p for v in meta.values() for p in v}
    return meta, kayitli, parquet


def yetim(etiket, ayrinti="evet"):
    meta, kayitli, parquet = metadata_durumu(etiket)
    y = sorted(p for p in parquet if p.rsplit("/", 1)[1] not in kayitli)
    print(f"_spark_metadata kayıtları: {sorted(meta, key=lambda x: int(x.split('.')[0]))}")
    if ayrinti == "evet":
        for ad in sorted(meta, key=lambda x: int(x.split('.')[0])):
            print(f"  _spark_metadata/{ad}: {len(meta[ad])} dosya: {' '.join(sorted(meta[ad]))}")
    print(f"diskteki Parquet {len(parquet)} · günlükte kayıtlı {len(kayitli)} · yetim {len(y)}")
    for p in y:
        print(f"  yetim: {p}")
    return y


def r5_durumu(etiket):
    onek = f"_checkpoint/akis_deney/{etiket}/olaylar/"
    no = lambda alt: [int(a.rsplit("/", 1)[1]) for a in anahtarlar("islenmis", onek + alt + "/")
                      if a.rsplit("/", 1)[1].isdigit()]
    o, c = no("offsets"), no("commits")
    if not o:
        return None, False, []
    k = max(o)
    meta, kayitli, parquet = metadata_durumu(etiket)
    y = [p for p in parquet if p.rsplit("/", 1)[1] not in kayitli]
    kosul = k not in c and str(k) not in meta and f"{k}.compact" not in meta and len(y) >= 1
    return k, kosul, y


def r5_bekle(etiket, isaret, en_cok_s="150"):
    """Bekleyen görev başlayınca ve yarım yazım koşulları sağlanınca 0 ile döner."""
    son = time.time() + float(en_cok_s)
    while time.time() < son:
        if os.path.exists(isaret + ".bekliyor"):
            with open(isaret + ".bekliyor") as f:
                basladi = float(f.read() or 0)
            onceki = -1
            while time.time() - basladi < 22:
                k, kosul, y = r5_durumu(etiket)
                if kosul and len(y) == onceki:        # öteki görevlerin yazımı durulmuş
                    print(f"olaylar yığını {k}: offsets var, commits yok, _spark_metadata kaydı yok, "
                          f"yetim dosya {len(y)} (görev beklemeye başlayalı {time.time() - basladi:.1f} s)")
                    return True
                onceki = len(y) if kosul else -1
                time.sleep(2)
            print("koşullar bekleme süresi içinde sağlanmadı")
            return False
        time.sleep(0.5)
    print("bekleyen görev işareti gelmedi")
    return False


def asama_son(jsonl, kosu, ad):
    k = [x for x in kayitlar(jsonl) if x["tur"] == "asama" and x["asama"] == ad and x["kosu_id"] == kosu]
    return k[-1] if k else None


def gecerli(tur, etiket, d):
    cp = json.load(open(f"{d}/cp-once.json", encoding="utf-8"))
    jsonl = f"{d}/ilerleme.jsonl"
    ilk = kosular(jsonl)[0]
    if tur == "r2":
        a, s = asama_son(jsonl, ilk, "merge_bitti"), cp["akis_alarm"]
        merge = [v for v in json.load(open(f"{d}/delta-once.json")) if v["islem"] == "MERGE"]
        ok = bool(a and s["commitsiz"] == a["batch"] and merge and int(merge[-1]["kaynak_satir"]) == a["satir"])
        print(f"R2 geçerlilik: commit'siz S1 yığını {s['commitsiz']} · merge_bitti yığını "
              f"{a and a['batch']} satır {a and a['satir']} · son MERGE kaynak satır "
              f"{merge[-1]['kaynak_satir'] if merge else None} → {'GEÇERLİ' if ok else 'GEÇERSİZ'}")
    elif tur == "r4":
        a, s = asama_son(jsonl, ilk, "olay_yazildi"), cp["olaylar"]
        ok = bool(a and s["commitsiz"] == a["batch"])
        print(f"R4 geçerlilik: commit'siz olaylar yığını {s['commitsiz']} · olay_yazildi yığını "
              f"{a and a['batch']} satır {a and a['satir']} → {'GEÇERLİ' if ok else 'GEÇERSİZ'}")
    elif tur == "r5":
        k, kosul, y = r5_durumu(etiket)
        ok = bool(kosul and cp["olaylar"]["commitsiz"] == k)
        print(f"R5 geçerlilik: commit'siz olaylar yığını {cp['olaylar']['commitsiz']} · _spark_metadata/{k} yok ve "
              f"yetim dosya {len(y)} → {'GEÇERLİ' if ok else 'GEÇERSİZ'}")
    else:
        ok = all(cp[s]["commitsiz"] is None for s in SORGULAR)
        print("durdurma anında commit'siz yığın: " + ", ".join(f"{s}={cp[s]['commitsiz']}" for s in SORGULAR))
        ok = True
    return ok


def meta_oku(d):
    return dict(l.strip().split("=", 1) for l in open(f"{d}/meta.env", encoding="utf-8") if "=" in l)


def surumler(d):
    """R2: öldürmeden önceki son MERGE sürümü ve yeniden başlatmadan sonraki ilk MERGE sürümü."""
    once = [v for v in json.load(open(f"{d}/delta-once.json")) if v["islem"] == "MERGE"]
    sonra = [v for v in json.load(open(f"{d}/delta-sonra.json"))
             if v["islem"] == "MERGE" and v["surum"] > max(x["surum"] for x in json.load(open(f"{d}/delta-once.json")))]
    cp = json.load(open(f"{d}/cp-once.json"))
    print(once[-1]["surum"], sonra[0]["surum"], cp["akis_alarm"]["commitsiz"])


def toparlanma(d):
    """birikme, toparlanma süresi ve startingOffsets'in yok sayıldığının kanıtı."""
    m = meta_oku(d)
    cp = json.load(open(f"{d}/cp-once.json", encoding="utf-8"))
    bas = json.loads(m["BAS_RESTART"])["web-loglari"]
    k = kayitlar(f"{d}/ilerleme.jsonl")
    ids = kosular(f"{d}/ilerleme.jsonl")
    ilk, yeni = ids[0], ids[-1]
    r = {"yeniden_calisan": []}
    s1 = cp["akis_alarm"]
    c = s1["icerik"][str(s1["son_commits"])]
    r["birikme"] = sum(bas.values()) - c["toplam"]
    print(f"yeniden başlatma komutu (UTC, konteyner saati): {m['T_RESTART']} · o andaki Kafka başı toplamı "
          f"{sum(bas.values())} · S1 son commit'li offset toplamı {c['toplam']} (commits/{s1['son_commits']}) · "
          f"birikme {r['birikme']} mesaj")
    for s in SORGULAR:
        y = [x for x in k if x["tur"] == "yigin" and x["sorgu"] == s and x["kosu_id"] == yeni]
        bo = (y[0]["kaynak"][0]["bas_offset"] or {}).get("web-loglari", {}) if y else {}
        d_ = cp[s]
        if m["TUR"] != "r3":
            commitli = d_["icerik"][str(d_["son_commits"])]["offset"]
            print(f"{s}: yeniden başlayan ilk yığın {y[0]['batch']} · startOffset toplamı {sum(bo.values())} · "
                  f"son commit'li bitiş {sum(commitli.values())} · bölüm bölüm eşit: {bo == commitli} · "
                  f"Kafka başı {sum(bas.values())} (startingOffsets=latest yok sayıldı: {bo == commitli})")
        else:
            commitli = d_["icerik"][str(d_["son_commits"])]["offset"]
            ham = oku("islenmis", f"_checkpoint/akis_deney/{m['ETIKET']}-sonra/{s}/sources/0/0")
            ilk_of = json.loads(ham[ham.index("{"):])["web-loglari"]
            print(f"{s}: YENİ checkpoint, ilk yığın {y[0]['batch']} · latest ile alınan ilk offset toplamı "
                  f"(sources/0/0) {sum(ilk_of.values())} · eski checkpoint'in son commit'li bitişi "
                  f"{sum(commitli.values())} · atlanan mesaj {sum(ilk_of.values()) - sum(commitli.values())}")
        print("  yeni koşunun yığınları (batch: girdi, süre s): " +
              ", ".join(f"{x['batch']}: {x['girdi']}, {x['sure_ms']['triggerExecution'] / 1000:.1f}" for x in y[:8]))
        if d_["commitsiz"] is not None:
            r["yeniden_calisan"].append(f"{s}:{d_['commitsiz']}")
    y = [x for x in k if x["tur"] == "yigin" and x["sorgu"] == "akis_alarm" and x["kosu_id"] == yeni]
    for x in y:
        son = (x["kaynak"][0]["son_offset"] or {}).get("web-loglari", {})
        if m["TUR"] != "r3" and all(son.get(p, 0) >= v for p, v in bas.items()):
            bitis = zaman(x["baslangic"]).timestamp() + x["sure_ms"]["triggerExecution"] / 1000
            r["toparlanma_s"] = bitis - zaman(m["T_RESTART"]).timestamp()
            r["toparlanma_ilk_yigindan_s"] = bitis - zaman(y[0]["baslangic"]).timestamp()
            r["toparlanma_yigin_sayisi"] = y.index(x) + 1
            print(f"toparlanma: S1 yığın {x['batch']} (yeni koşunun {r['toparlanma_yigin_sayisi']}. yığını) bitince "
                  f"yeniden başlatma anındaki Kafka başına ulaşıldı → komuttan {r['toparlanma_s']:.1f} s, "
                  f"ilk yığın başlangıcından {r['toparlanma_ilk_yigindan_s']:.1f} s")
            break
    # R2 / R4: yeniden çalışan yığının iki denemedeki satır sayısı
    for ad, sorgu in (("merge_bitti", "akis_alarm"), ("olay_yazildi", "olaylar")):
        if m["TUR"] == {"merge_bitti": "r2", "olay_yazildi": "r4"}[ad]:
            a = asama_son(f"{d}/ilerleme.jsonl", ilk, ad)
            b = [x for x in k if x["tur"] == "asama" and x["asama"] == ad and x["kosu_id"] == yeni
                 and x["batch"] == a["batch"]]
            print(f"{sorgu} yığını {a['batch']}: ilk deneme satır {a['satir']} · yeniden deneme satır "
                  f"{b[0]['satir'] if b else None}")
    if m["TUR"] == "r2":
        once = json.load(open(f"{d}/delta-once.json"))
        v1 = [v for v in once if v["islem"] == "MERGE"][-1]
        v2 = [v for v in json.load(open(f"{d}/delta-sonra.json"))
              if v["islem"] == "MERGE" and v["surum"] > max(x["surum"] for x in once)][0]
        for ad, v in (("ilk deneme", v1), ("yeniden deneme", v2)):
            print(f"MERGE {ad}: sürüm {v['surum']} · kaynak satır {v['kaynak_satir']} · eklenen {v['eklenen']} · "
                  f"güncellenen {v['guncellenen']}")
    if os.path.exists(f"{d}/cp-sonra.json"):
        sonra = json.load(open(f"{d}/cp-sonra.json"))
        for s in SORGULAR:
            kk = cp[s]["commitsiz"]
            if kk is not None and m["TUR"] != "r3":
                onek = f"_checkpoint/akis_deney/{m['ETIKET']}/{s}/"
                of, _ = ofset_satiri(oku("islenmis", f"{onek}offsets/{kk}"))
                var = any(a.endswith(f"/commits/{kk}") for a in anahtarlar("islenmis", onek + "commits/"))
                print(f"{s}: offsets/{kk} yeniden başlatmadan sonra aynı: {of == cp[s]['icerik'][str(kk)]['offset']} · "
                      f"commits/{kk} şimdi var: {var or sonra[s]['son_commits'] > kk}")
    with open(f"{d}/toparlanma.json", "w", encoding="utf-8", newline=LF) as f:
        json.dump(r, f, indent=1)


BASLIK = ("deney,tekrar,birikme,toparlanma_s,kayip,tekrar_sayisi,s1_uyumsuz,sonuc,etiket,durdurma,kesinti_s,"
          "max_offset,tekil_temiz,yazilan,yeniden_calisan_yigin,s1_gercek_uyumsuz,anahtar_tekrari,watermark_dusen,"
          "gunluk_disi_satir")


def csv_yaz(d, hedef):
    m = meta_oku(d)
    r = json.load(open(f"{d}/referans.json", encoding="utf-8"))
    kontroller = [json.load(open(f"{d}/{a}", encoding="utf-8"))
                  for a in sorted(os.listdir(d)) if re.fullmatch(r"kontrol\d*\.json", a)]
    t = json.load(open(f"{d}/toparlanma.json", encoding="utf-8"))
    s1 = sum(k["tablolar"]["denetim"]["s1_uyumsuz"] for k in kontroller)
    anahtar = sum(k["tablolar"][ad]["anahtar_tekrari"] for k in kontroller
                  for ad in ("akis_alarm", "akis_yol_gecikme", "akis_yavas_yol"))
    wm = sum((o["watermark_dusen"] or 0) for x in kayitlar(f"{d}/ilerleme.jsonl") if x["tur"] == "yigin"
             for o in x["durum"])
    kayip, tekrar = r["kayip"], r["tekrar_sayisi"]
    sonuc = ("tam-bir-kez" if not kayip and not tekrar else "en-fazla-bir-kez" if not tekrar
             else "en-az-bir-kez" if not kayip else "karisik")
    deney, tekrar_no = m["DENEY"], m["TEKRAR"]
    top = t.get("toparlanma_s")
    satir = [deney, tekrar_no, t["birikme"], "" if top is None else f"{top:.1f}", kayip, tekrar, s1, sonuc,
             m["ETIKET"], m["DURDURMA"], m["KESINTI_S"], m["MAXOFF"], r["tekil_temiz"], r["akista_yazilan"],
             ";".join(t["yeniden_calisan"]), r["s1_gercek_uyumsuz"], anahtar, wm, r["gunluk_disi_satir"]]
    yeni = not os.path.exists(hedef) or os.path.getsize(hedef) == 0
    with open(hedef, "a", encoding="utf-8", newline=LF) as f:
        if yeni:
            f.write(BASLIK + LF)
        f.write(",".join(str(v) for v in satir) + LF)
    print("csv satırı:", ",".join(str(v) for v in satir))


if __name__ == "__main__":
    komut, *arg = sys.argv[1:]
    donus = {"ilk-yigin": ilk_yigin, "tetik-arasi": tetik_arasi, "ofset-ulasti": ofset_ulasti,
             "bitenler": bitenler, "r5-bekle": r5_bekle, "gecerli": gecerli}
    diger = {"temizle": temizle, "checkpoint": checkpoint, "delta-log": delta_log, "yetim": yetim,
             "surumler": surumler, "toparlanma": toparlanma, "csv-yaz": csv_yaz,
             "kosular": lambda j: print(" ".join(kosular(j)))}
    if komut in donus:
        sys.exit(0 if donus[komut](*arg) else 2)
    diger[komut](*arg)
