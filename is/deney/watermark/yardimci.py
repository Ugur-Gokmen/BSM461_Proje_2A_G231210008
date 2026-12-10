# -*- coding: utf-8 -*-
"""P5 deney yardımcıları (git dışı). araclar konteynerinde çalışır: python is/deney/watermark/yardimci.py <komut> ..."""
import json, os, re, sys
sys.path.insert(0, "/kit/araclar")
from ortak import s3

KOVALAR = ("ham", "islenmis", "tablolar")


def tum_nesneler(kova, onek=""):
    c = s3()
    for sayfa in c.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
        for o in sayfa.get("Contents", []):
            yield o["Key"], o["Size"]


def liste():
    for k in KOVALAR:
        nesneler = sorted(tum_nesneler(k))
        print(f"== kova {k}: {len(nesneler)} nesne, {sum(s for _, s in nesneler)} bayt")
        for anahtar, boyut in nesneler:
            print(f"{k}/{anahtar}\t{boyut}")


def ozet():
    """akis_ ile ilgili ve ilgisiz nesne sayıları (silme öncesi/sonrası karşılaştırma)."""
    onekler = ("_checkpoint/log/", "akis/log/", "akis_alarm/", "akis_yol_gecikme/", "akis_yavas_yol/")
    for k in KOVALAR:
        nesneler = list(tum_nesneler(k))
        akis = [a for a, _ in nesneler if any(a.startswith(o) for o in onekler)]
        print(f"{k}: toplam {len(nesneler)} · silinecek önekler altında {len(akis)} · diğer {len(nesneler) - len(akis)}")


def sil(oneklar):
    c = s3()
    for kova_onek in oneklar:
        kova, onek = kova_onek.split("/", 1)
        silinen = 0
        anahtarlar = [a for a, _ in tum_nesneler(kova, onek)]
        for i in range(0, len(anahtarlar), 500):
            c.delete_objects(Bucket=kova, Delete={"Objects": [{"Key": a} for a in anahtarlar[i:i + 500]]})
            silinen += len(anahtarlar[i:i + 500])
        print(f"silindi {kova_onek}: {silinen} nesne")


SORGULAR = ("akis_alarm", "akis_yavas_yol", "olaylar")


def kayitlar(jsonl):
    try:
        with open(jsonl, encoding="utf-8") as f:
            return [json.loads(s) for s in f if s.strip()]
    except FileNotFoundError:
        return []


def ilk_yigin(jsonl):
    """Üç sorgunun da batch 0 ilerleme kaydı geldi mi (latest offset'ler sabitlendi)."""
    k = kayitlar(jsonl)
    var = {x["sorgu"] for x in k if x["tur"] == "yigin" and x["batch"] == 0}
    return all(s in var for s in SORGULAR)


def ofset_ulasti(jsonl, hedef_json):
    """Her sorgunun son yığınının endOffset'i hedefe (tüm bölümlerde) ulaştı mı."""
    hedef = json.loads(hedef_json)["web-loglari"]
    k = kayitlar(jsonl)
    eksik = []
    for s in SORGULAR:
        y = [x for x in k if x["tur"] == "yigin" and x["sorgu"] == s]
        if not y:
            eksik.append(f"{s}: yığın yok")
            continue
        son = (y[-1]["kaynak"][0]["son_offset"] or {}).get("web-loglari", {})
        geri = {p: hedef[p] - son.get(p, 0) for p in hedef if son.get(p, 0) < hedef[p]}
        if geri:
            eksik.append(f"{s}: {sum(geri.values())} offset eksik")
    print("; ".join(eksik) if eksik else "tamam")
    return not eksik


def bitenler(jsonl):
    """Beklenmedik biçimde sonlanan sorgu var mı ('bitti' kaydı)."""
    b = [x for x in kayitlar(jsonl) if x["tur"] == "bitti"]
    for x in b:
        print(x.get("hata") or "hatasız sonlandı")
    return not b


BASLIK = ("W,gec_orani,tekrar,gonderildi,offset_farki,tekil_temiz,akista_yazilan,kacan,kacan_yuzde,"
          "dropped_by_watermark,ilk_on_alarm_s,kesinlesme_s,ort_yigin_s,"
          "etiket,hiz_gercek,gonderildi_ana,gonderildi_kuyruk,wm_dusen_s1_dedupe,wm_dusen_s1_toplu,"
          "gecikme_ust_sinir_s,on_alarm,kesin,geri_cekilen")


def csv_yaz(meta_env, referans, kontrol, hedef):
    from datetime import datetime
    m = dict(l.strip().split("=", 1) for l in open(meta_env, encoding="utf-8") if "=" in l)
    r = json.load(open(referans, encoding="utf-8"))
    k = json.load(open(kontrol, encoding="utf-8"))
    sorgu = k["ilerleme"]["sorgu"]
    x0 = (k["tablolar"].get("x0") or [{}])[0]
    on = k["tablolar"]["on_kesin"]["uretim_sonrasi"]
    sure = (datetime.fromisoformat(m["ANA_BIT"].replace("Z", "+00:00")) -
            datetime.fromisoformat(m["ANA_BAS"].replace("Z", "+00:00"))).total_seconds()
    ana, kuyruk = int(m["GOND_ANA"]), int(m["GOND_KUYRUK"])

    def op(sq, ad):
        return sorgu[sq]["operator"].get(ad, {}).get("watermark_dusen")

    def bicim(v, n=3):
        return "" if v is None else (f"{v:.{n}f}" if isinstance(v, float) else str(v))

    satir = [m["W"], m["GEC"], r["offset_farki"] - r["farkli_ham_mesaj"], ana + kuyruk, r["offset_farki"],
             r["tekil_temiz"], r["akista_yazilan"], r["kacan"], bicim(r["kacan_yuzde"], 4),
             op("olaylar", "dedupeWithinWatermark"), bicim(x0.get("ilk_on_alarm_s"), 1),
             bicim(x0.get("kesinlesme_ort_s"), 1), bicim(sorgu["akis_alarm"].get("ana_yigin_ort_s"), 2),
             m["ETIKET"], bicim(ana / sure, 1), ana, kuyruk, op("akis_alarm", "dedupeWithinWatermark"),
             op("akis_alarm", "stateStoreSave"), bicim(sorgu["akis_alarm"].get("ana_gecikme_en_cok_s"), 2),
             on["on_alarm_verilen"], on["kesin"], on["geri_cekildi"]]
    yeni = not os.path.exists(hedef) or os.path.getsize(hedef) == 0
    with open(hedef, "a", encoding="utf-8", newline=chr(10)) as f:
        if yeni:
            f.write(BASLIK + chr(10))
        f.write(",".join(str(v) for v in satir) + chr(10))
    print("csv satırı eklendi:", hedef)


def temizle(etiket):
    sil([f"tablolar/akis_deney/{etiket}/", f"islenmis/akis_deney/{etiket}/",
         f"islenmis/_checkpoint/akis_deney/{etiket}/"])


if __name__ == "__main__":
    import os
    komut, *arg = sys.argv[1:]
    if komut == "liste":
        liste()
    elif komut == "ozet":
        ozet()
    elif komut == "sil":
        sil(arg)
    elif komut == "temizle":
        temizle(*arg)
    elif komut == "ilk-yigin":
        sys.exit(0 if ilk_yigin(*arg) else 2)
    elif komut == "ofset-ulasti":
        sys.exit(0 if ofset_ulasti(*arg) else 2)
    elif komut == "bitenler":
        sys.exit(0 if bitenler(*arg) else 3)
    elif komut == "csv-yaz":
        csv_yaz(*arg)
