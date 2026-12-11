# -*- coding: utf-8 -*-
"""Ek ölçümlerin (deney_cikti/ek/kanit/) kanit/ dosyalarına YALNIZCA EKLEME ile aktarılması.

  python is/deney/ek/ek_ekle.py --kuru           # ne ekleneceğini yazar, hiçbir dosyaya dokunmaz
  python is/deney/ek/ek_ekle.py --tarih 2026-12-11

1) Deney CSV'leri (gecveri, tepe, restart, watermark): başlık aynıysa, etiketi hedefte olmayan satırlar eklenir.
2) Günlükler (.log): "EK ÖLÇÜMLER" başlıklı bölüm olarak sona eklenir (bir kez).
3) kanit/olcumler.csv: 3 tekrara ulaşan gruplar için tur1-tur3 + ortalama satırı; yeni ölçümler (K3a, mp0/mp32) için tek koşu satırı.
   Notlarda virgül yok; LF; dosya sonunda satır sonu yoksa eklenir; mevcut satırlar değişmez.
   Ortalama = üç turun aritmetik ortalaması, girdilerin ondalık basamağında (tam sayılarda tam sayıya yuvarlanır).
"""
import argparse, csv, io, os, sys
from datetime import date

KOK = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
EK = os.path.join(KOK, "deney_cikti", "ek", "kanit")
KANIT = os.path.join(KOK, "kanit")
OLC = os.path.join(KANIT, "olcumler.csv")

DOSYALAR = ["kirilma-deneyi-gecveri", "kirilma-deneyi-tepe", "restart-deneyi", "watermark-deneyi"]
LOGLAR = ["kirilma-deneyi-gecveri", "kirilma-deneyi-tepe", "kirilma-deneyi-kafka", "restart-deneyi", "watermark-deneyi"]
ETIKET_SUTUN = {"kirilma-deneyi-gecveri": "etiket", "kirilma-deneyi-tepe": "etiket", "restart-deneyi": "etiket", "watermark-deneyi": "etiket"}


def oku(yol):
    with open(yol, encoding="utf-8", newline="") as f:
        return list(csv.reader(f))


def csv_ekle(ad, kuru):
    yeni_yol, hedef = os.path.join(EK, ad + ".csv"), os.path.join(KANIT, ad + ".csv")
    if not os.path.exists(yeni_yol):
        print(f"[csv] {ad}: ek dosya yok, atlandı"); return 0
    y, h = oku(yeni_yol), oku(hedef)
    if y[0] != h[0]:
        sys.exit(f"HATA {ad}: başlık uyuşmuyor")
    es = h[0].index(ETIKET_SUTUN[ad])
    var = {r[es] for r in h[1:]}
    eklenecek = [r for r in y[1:] if r[es] not in var]
    print(f"[csv] {ad}: {len(eklenecek)} satır eklenecek ({', '.join(r[es] for r in eklenecek)})")
    if eklenecek and not kuru:
        ham = open(hedef, "rb").read()
        with open(hedef, "ab") as f:
            if not ham.endswith(b"\n"): f.write(b"\n")
            buf = io.StringIO(); w = csv.writer(buf, lineterminator="\n"); w.writerows(eklenecek)
            f.write(buf.getvalue().encode("utf-8"))
    return len(eklenecek)


def log_ekle(ad, tarih, kuru):
    yeni_yol, hedef = os.path.join(EK, ad + ".log"), os.path.join(KANIT, ad + ".log")
    if not os.path.exists(yeni_yol):
        print(f"[log] {ad}: ek günlük yok, atlandı"); return
    imza = "EK ÖLÇÜMLER (feat/kisi2-ek-olcumler)"
    ham = open(hedef, "rb").read() if os.path.exists(hedef) else b""
    if imza.encode() in ham:
        print(f"[log] {ad}: ek bölüm zaten var, atlandı"); return
    icerik = open(yeni_yol, "rb").read().replace(b"\r\n", b"\n")
    print(f"[log] {ad}: {len(icerik)} bayt eklenecek")
    if not kuru:
        with open(hedef, "ab") as f:
            if ham and not ham.endswith(b"\n"): f.write(b"\n")
            f.write(f"\n{'=' * 80}\n# {imza} · aktarım tarihi {tarih}\n# Önceki bölümler değişmedi; aşağıdakiler ek koşuların ham günlüğüdür.\n{'=' * 80}\n".encode("utf-8"))
            f.write(icerik)
            if not icerik.endswith(b"\n"): f.write(b"\n")


def sayi(s):
    return float(s.replace(",", "."))


def bicim(vals, ondalik):
    return [f"{v:.{ondalik}f}" if ondalik else str(int(round(v))) for v in vals]


def ondalik_say(sl):
    return max((len(s.split(".")[1]) if "." in s else 0) for s in sl)


# ---- olcumler.csv grupları --------------------------------------------------------------------------------------------
GEC_M = [("gonderilen", "gonderildi", "olay"), ("kacan_olay", "kacan", "olay"), ("kacan_yuzde", "kacan_yuzde", "%"),
         ("dropped_by_watermark_dedupe", "dropped_by_watermark_dedupe", "satir"), ("alarm_kacan", "alarm_kacan", "alarm"),
         ("alarm_yanlis", "alarm_yanlis", "alarm"), ("ilk_on_alarm_gecikmesi", "ilk_on_alarm_s", "s"),
         ("s1_ort_yigin_suresi", "ort_yigin_s_s1", "s"), ("durum_satir_olaylar", "durum_satir_en_cok_olaylar", "satir"),
         ("durum_bellek_olaylar", "durum_bellek_mb_olaylar", "MB")]
TEPE_M = [("gerceklesen_hiz", "hiz_offset_s", "olay/s"), ("s1_ort_yigin", "s1_ort_yigin_s", "s"), ("s1_en_cok_yigin", "s1_en_cok_yigin_s", "s"),
          ("s2_ort_yigin", "s2_ort_yigin_s", "s"), ("olaylar_ort_yigin", "olaylar_ort_yigin_s", "s"), ("lag_en_cok", "s1_lag_en_cok", "offset"),
          ("gecikme_ust_en_cok", "s1_gecikme_ust_en_cok_s", "s"), ("ilk_on_alarm_kontrol", "ilk_on_alarm_s", "s"),
          ("durum_bellek_s1", "durum_bellek_mb_s1", "MB"), ("spark_cpu_en_cok", "spark_cpu_en_cok", "%"), ("spark_bellek_en_cok", "spark_mem_mib_en_cok", "MiB")]
WM_M = [("kacan_olay", "kacan", "olay"), ("kacan_yuzde", "kacan_yuzde", "%"), ("dropped_by_watermark_olaylar_dedupe", "dropped_by_watermark", "satir"),
        ("ilk_on_alarm", "ilk_on_alarm_s", "s"), ("kesinlesme_gecikmesi", "kesinlesme_s", "s"), ("ort_yigin_s1", "ort_yigin_s", "s"),
        ("gecikme_ust_sinir_s1_en_cok", "gecikme_ust_sinir_s", "s")]
R_M = {"R3": [("birikme", "birikme", "mesaj"), ("kayip", "kayip", "olay"), ("tekrar_sayisi", "tekrar_sayisi", "satir"),
               ("s1_uyumsuz", "s1_uyumsuz", "anahtar"), ("s1_gercek_uyumsuz", "s1_gercek_uyumsuz", "anahtar")],
       "R4": [("birikme", "birikme", "mesaj"), ("toparlanma_s", "toparlanma_s", "s"), ("kayip", "kayip", "olay"), ("tekrar_sayisi", "tekrar_sayisi", "satir"),
               ("s1_uyumsuz", "s1_uyumsuz", "anahtar"), ("s1_gercek_uyumsuz", "s1_gercek_uyumsuz", "anahtar")],
       "R5": [("birikme", "birikme", "mesaj"), ("toparlanma_s", "toparlanma_s", "s"), ("kayip", "kayip", "olay"), ("tekrar_sayisi", "tekrar_sayisi", "satir"),
               ("s1_uyumsuz", "s1_uyumsuz", "anahtar"), ("yetim_dosyadaki_satir", "gunluk_disi_satir", "satir")]}


def tablo(ad):
    r = oku(os.path.join(KANIT, ad + ".csv"))
    return r[0], r[1:]


def takma(by):
    """Yeniden denenen koşular etiket sonuna r alır (k3ar -> k3a); asıl etiket yoksa takma ad eklenir."""
    for e in list(by):
        k = e
        while k.endswith("r") and len(k) > 1:
            k = k[:-1]
            if k not in by:
                by[k] = by[e]
    return by


def satirlar(tarih):
    """(satır listesi, uyarılar)"""
    cikti, uyari = [], []

    def grup(bilesen, deney, onek, etiketler_satir, metrikler, not_ortak, sonek, tek_koşu_ok=False, hedef_sonek_tek="", onceki=True):
        # etiketler_satir: [(tur_adı, satır_sözlüğü)] mevcut olanlar
        n = len(etiketler_satir)
        if n < 3 and not tek_koşu_ok:
            uyari.append(f"{onek}: {n} tur var (3 gerekli) -> olcumler.csv'ye eklenmedi"); return
        if n == 0: return
        for ad, kol, birim in metrikler:
            ham = [d.get(kol, "") for _, d in etiketler_satir]
            if any(x == "" for x in ham):
                uyari.append(f"{onek} {ad}: boş değer var, atlandı"); continue
            v = [sayi(x) for x in ham]; ond = ondalik_say(ham)
            s = bicim(v, ond); ort = bicim([sum(v) / len(v)], ond)[0]
            turlar = (s + ["", "", ""])[:3]
            if n >= 3:
                nots = f"Kisi2; {not_ortak}; 3 tekrar ({' '.join(t for t, _ in etiketler_satir)})" + ("; tur1 onceki tek kosu" if onceki else "")
                par = f"{onek} {ad}{sonek}"
                cikti.append([bilesen, deney, par, *turlar, ort, birim, tarih, nots])
            else:
                par = f"{onek} {ad}{hedef_sonek_tek}"
                nots = f"Kisi2; {not_ortak}; tek kosu ({etiketler_satir[0][0]})"
                cikti.append([bilesen, deney, par, s[0], "", "", "", birim, tarih, nots])

    # --- Z11 K3b / K3a (geç veri)
    try:
        h, rows = tablo("kirilma-deneyi-gecveri")
        by = takma({r[0]: dict(zip(h, r)) for r in rows})
        notg = lambda gd: f"uretici 200/s 300 s; W=11 dk; gec orani 0.5; gec en fazla {gd} dk; kuyruk yok; kaynak kanit/kirilma-deneyi-gecveri.csv"
        grup("Z11", "kirilma_gecveri", "k3b", [(e, by[e]) for e in ("k3b", "k3b-2", "k3b-3") if e in by], GEC_M, notg(15), "_3tekrar")
        a = [(e, by[e]) for e in ("k3a", "k3a-2", "k3a-3") if e in by]
        grup("Z11", "kirilma_gecveri", "k3a", a, GEC_M, notg(10), "_3tekrar" if len(a) >= 3 else "", tek_koşu_ok=True, onceki=False)
    except FileNotFoundError:
        pass
    # --- Z11 K2 tekrarları ve minPartitions
    h, rows = tablo("kirilma-deneyi-tepe")
    by = takma({r[0]: dict(zip(h, r)) for r in rows})
    for t, yuk in (("k2-t1b", "2 uretici x 4300 hedef"), ("k2-t3", "6 uretici x 11000 hedef")):
        grup("Z11", "kirilma_tepe", t, [(e, by[e]) for e in (t, t + "-2", t + "-3") if e in by], TEPE_M,
             f"{yuk}; yuk suresi kaynak csvde; W=11 dk; tetik 30 s; minPartitions 32; tohum tur1 1001+ tur2 2001+ tur3 3001+; kaynak kanit/kirilma-deneyi-tepe.csv", "_3tekrar")
    for e, mp in (("k2-t3-mp0", "minPartitions 0"), ("k2-t3-mp32", "minPartitions 32 (kontrol koşusu)")):
        if e in by:
            grup("Z11", "kirilma_tepe", e, [(e, by[e])], TEPE_M,
                 f"6 uretici x 11000 hedef; yuk suresi kaynak csvde; W=11 dk; tetik 30 s; {mp.replace(',', '')}; ayni tohum 1001-1006 ve ayni yuk; kaynak kanit/kirilma-deneyi-tepe.csv", "",
                 tek_koşu_ok=True)
    # --- Z8 watermark W=2
    h, rows = tablo("watermark-deneyi")
    by = takma({r[h.index("etiket")]: dict(zip(h, r)) for r in rows})
    for pre, gec in (("W2-kart", "0.15"), ("W2-g30", "0.30")):
        grup("Z8", "watermark_deneyi", pre, [(e, by[e]) for e in (pre + "-1", pre + "-2", pre + "-3") if e in by], WM_M,
             f"W=2 dk; gec orani {gec}; ana 200/s x 300 s + kuyruk 10/s; kaynak kanit/watermark-deneyi.csv", "")
    # --- Z8 restart R3-R5
    h, rows = tablo("restart-deneyi")
    for d in ("R3", "R4", "R5"):
        sat = {}
        for r in rows:
            x = dict(zip(h, r))
            if x["deney"] == d and x["tekrar"] in ("1", "2", "3"): sat[x["tekrar"]] = x
        turler = [(sat[k]["etiket"], sat[k]) for k in ("1", "2", "3") if k in sat]
        ac = {"R3": "SIGTERM sonrasi bos checkpoint (latest)", "R4": "kill -9; olaylar idempotent olmayan duz-ekleme", "R5": "kill -9 dosya sink yazarken"}[d]
        grup("Z8", "restart_deneyi", d, turler, R_M[d], f"uretici 200/s; kesinti ~120 s; W=11 dk; tetik 30 s; kaynak kanit/restart-deneyi.csv; {ac}", "_3tekrar")
    return cikti, uyari


def olcumler_ekle(tarih, kuru):
    satir, uyari = satirlar(tarih)
    for u in uyari: print("[uyarı]", u)
    for s in satir:
        assert len(s) == 10, s
        assert not any("," in str(x) for x in s), s
    mevcut = {tuple(r[:3]) for r in oku(OLC)[1:]}
    yeni = [s for s in satir if tuple(s[:3]) not in mevcut]
    print(f"[olcumler] {len(yeni)} satır eklenecek (üretilen {len(satir)})")
    for s in yeni[:6]: print("   ", ",".join(s))
    if yeni and not kuru:
        ham = open(OLC, "rb").read()
        with open(OLC, "ab") as f:
            if not ham.endswith(b"\n"): f.write(b"\n")
            buf = io.StringIO(); csv.writer(buf, lineterminator="\n").writerows(yeni)
            f.write(buf.getvalue().encode("utf-8"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kuru", action="store_true"); ap.add_argument("--tarih", default=date.today().isoformat())
    ap.add_argument("--ek-satirlar", help="elle hazırlanmış olcumler.csv satırları (başlıksız, 10 sütun); örn. K1 günlüğünden")
    a = ap.parse_args()
    for ad in DOSYALAR: csv_ekle(ad, a.kuru)
    for ad in LOGLAR: log_ekle(ad, a.tarih, a.kuru)
    olcumler_ekle(a.tarih, a.kuru)
    if a.ek_satirlar:
        r = oku(a.ek_satirlar); assert all(len(x) == 10 and not any("," in c for c in x) for x in r)
        print(f"[ek-satırlar] {len(r)} satır")
        if not a.kuru:
            ham = open(OLC, "rb").read()
            with open(OLC, "ab") as f:
                if not ham.endswith(b"\n"): f.write(b"\n")
                buf = io.StringIO(); csv.writer(buf, lineterminator="\n").writerows(r); f.write(buf.getvalue().encode("utf-8"))


if __name__ == "__main__":
    main()
