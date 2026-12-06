# -*- coding: utf-8 -*-
"""Z1 — Ölçek ve eşik kararı: zarf arkası hesap (Kişi 3).

Girdiler UYDURULMAZ, iki kaynaktan okunur:
  • kanit/senaryo.txt   → ortalama hız, tepe çarpanı, saklama günü, p99 ve uyarı süresi
  • kanit/olcumler.csv  → ölçülmüş ortalama olay boyutu (Z1 satırı) ve JSON→Parquet oranı (Z2 satırları)

Çıktılar:
  • kanit/z1-olcek.txt      → rapor Bölüm 4 için tablo + kaynakları
  • kanit/olcumler.csv      → "Z1,hesap,..." satırları (her çalıştırmada yenilenir, ölçüm satırlarına dokunmaz)

  docker compose exec araclar python analiz/z1_olcek_hesabi.py
  docker compose exec araclar python analiz/z1_olcek_hesabi.py --olc 1000   # olay boyutunu üreticiyle yeniden ölç
"""
import argparse
import csv
import io
import json
import os
import re
import sys
from datetime import date

KOK = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SENARYO = os.path.join(KOK, "kanit", "senaryo.txt")
OLCUMLER = os.path.join(KOK, "kanit", "olcumler.csv")
CIKTI = os.path.join(KOK, "kanit", "z1-olcek.txt")

GB = 1e9   # ondalık GB/TB (disk üreticileri ve bulut faturaları gibi)
TB = 1e12


def senaryo_oku():
    metin = open(SENARYO, encoding="utf-8").read()

    def sayi(desen):
        m = re.search(desen, metin)
        if not m:
            raise SystemExit(f"senaryo.txt içinde bulunamadı: {desen}")
        return float(m.group(1).replace(".", "").replace(",", "."))

    return {
        "ort_hiz": sayi(r"Ortalama hız\s+saniyede ([\d.,]+) istek"),
        "tepe_carpan": sayi(r"Tepe yük\s+.*?ortalamanın (\d+) katı"),
        "saklama_gun": sayi(r"Saklama\s+.*?(\d+) gün"),
        "uyari_sn": sayi(r"Uyarı süresi\s+.*?(\d+) saniyede"),
        "p99_ms": sayi(r"p99 en fazla (\d+) ms"),
        "gec_oran": sayi(r"olayların %(\d+)'i") / 100,
    }


def olcum_oku():
    satirlar = list(csv.DictReader(open(OLCUMLER, encoding="utf-8")))

    def bul(bilesen, deney, parametre):
        for s in satirlar:
            if (s["bilesen"], s["deney"], s["parametre"]) == (bilesen, deney, parametre):
                return float(s["ortalama"])
        raise SystemExit(f"olcumler.csv içinde yok: {bilesen},{deney},{parametre}")

    return {
        "olay_bayt": bul("Z1", "ornek_olay_boyutu", "ham_json_1000_ornek"),
        "json_mb": bul("Z2", "bicim_karsilastirma", "ham_json_boyut"),
        "snappy_mb": bul("Z2", "kodek_boyut", "snappy"),
        "zstd_mb": bul("Z2", "kodek_boyut", "zstd"),
        "gzip_mb": bul("Z2", "kodek_boyut", "gzip"),
    }


def olay_boyutu_olc(adet, grup):
    """Üreticinin bir olayını Kafka'ya giden JSON hâliyle (UTF-8) ölçer."""
    import random
    from datetime import datetime, timedelta, timezone
    sys.path.insert(0, os.path.join(KOK, "araclar"))
    from uretici import uretec, zaman_damgasi
    olay = uretec("log", random.Random(461), grup)
    simdi = datetime.now(timezone.utc)
    toplam = 0
    for i in range(adet):
        an = simdi - timedelta(seconds=i)
        o = {"olay_zamani": zaman_damgasi(an), **olay(an)}
        toplam += len(json.dumps(o, ensure_ascii=False).encode("utf-8"))
    return toplam / adet


def insan(bayt):
    for birim, b in (("PB", 1e15), ("TB", TB), ("GB", GB), ("MB", 1e6), ("KB", 1e3)):
        if bayt >= b:
            return f"{bayt / b:,.2f} {birim}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"{bayt:.0f} B"


def sayi_tr(x, ondalik=0):
    return f"{x:,.{ondalik}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--olc", type=int, default=0, help="olay boyutunu üreticiyle N olayda yeniden ölç")
    ap.add_argument("--grup", default="G231210008")
    a = ap.parse_args()

    s = senaryo_oku()
    o = olcum_oku()
    olay_bayt = o["olay_bayt"]
    kaynak_bayt = "kanit/olcumler.csv (Z1, ham_json_1000_ornek: S3'teki gerçek veriden 1.000 olay)"
    if a.olc:
        olay_bayt = olay_boyutu_olc(a.olc, a.grup)
        kaynak_bayt = f"uretici.py ile {a.olc} olay yeniden ölçüldü (grup {a.grup})"

    oran = {k: o[f"{k}_mb"] / o["json_mb"] for k in ("snappy", "zstd", "gzip")}

    tepe_hiz = s["ort_hiz"] * s["tepe_carpan"]
    olay_gun = s["ort_hiz"] * 86_400
    bayt_sn_ort = s["ort_hiz"] * olay_bayt
    bayt_sn_tepe = tepe_hiz * olay_bayt
    ham_gun = bayt_sn_ort * 86_400
    ham_toplam = ham_gun * s["saklama_gun"]

    satirlar = []   # (parametre, deger, birim, not)

    def ekle(p, d, b, n):
        satirlar.append((p, d, b, n))

    ekle("ort_hiz", s["ort_hiz"], "olay/s", "senaryo.txt")
    ekle("tepe_hiz", tepe_hiz, "olay/s", f"senaryo.txt: ortalama x {s['tepe_carpan']:.0f}")
    ekle("olay_boyutu", olay_bayt, "bayt", kaynak_bayt.split(" (")[0])
    ekle("gunluk_olay", olay_gun, "olay/gun", "ort_hiz x 86400")
    ekle("giris_bant_ort", bayt_sn_ort / 1e6, "MB/s", "ort_hiz x olay_boyutu")
    ekle("giris_bant_tepe", bayt_sn_tepe / 1e6, "MB/s", "tepe_hiz x olay_boyutu")
    ekle("ham_json_gunluk", ham_gun / GB, "GB/gun", "ort_hiz x bayt x 86400")
    ekle("ham_json_saklama", ham_toplam / TB, "TB", f"x {s['saklama_gun']:.0f} gun")
    for k in ("snappy", "zstd", "gzip"):
        ekle(f"parquet_{k}_orani", oran[k], "oran", f"Z2 olcumu: {k} MB / ham JSON MB")
        ekle(f"parquet_{k}_saklama", ham_toplam * oran[k] / TB, "TB", f"ham_json_saklama x {k} orani")
    ekle("ham_json_saklama_uretim_rf3", ham_toplam * 3 / TB, "TB", "uretimde 3 kopya (S3/HDFS RF=3)")

    olcekler = []
    for kat in (1, 10, 100):
        olcekler.append({
            "kat": kat,
            "ort": s["ort_hiz"] * kat,
            "tepe": tepe_hiz * kat,
            "bant_tepe": bayt_sn_tepe * kat,
            "gun": ham_gun * kat,
            "json": ham_toplam * kat,
            "zstd": ham_toplam * kat * oran["zstd"],
        })
    for x in olcekler[1:]:
        ekle(f"x{x['kat']}_tepe_hiz", x["tepe"], "olay/s", f"{x['kat']} kat")
        ekle(f"x{x['kat']}_ham_json_saklama", x["json"] / TB, "TB", f"{x['kat']} kat")
        ekle(f"x{x['kat']}_parquet_zstd_saklama", x["zstd"] / TB, "TB", f"{x['kat']} kat")

    # ── olcumler.csv: eski Z1/hesap satırlarını sil, yenilerini ekle ──────────
    with open(OLCUMLER, encoding="utf-8", newline="") as f:
        okuyucu = csv.reader(f)
        baslik = next(okuyucu)
        eski = [r for r in okuyucu if r and not (r[0] == "Z1" and r[1] == "hesap")]
    bugun = date.today().isoformat()
    with open(OLCUMLER, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(baslik)
        w.writerows(eski)
        for p, d, b, n in satirlar:
            deger = f"{d:.6g}" if d < 1 else f"{d:.4f}".rstrip("0").rstrip(".")
            w.writerow(["Z1", "hesap", p, "", "", "", deger, b, bugun, f"hesaplandi; {n}"])

    # ── rapor metni ───────────────────────────────────────────────────────────
    t = io.StringIO()
    p = lambda *x: print(*x, file=t)  # noqa: E731
    p("Z1 — ÖLÇEK VE EŞİK KARARI · zarf arkası hesap · grup G231210008 · şablon log")
    p("=" * 78)
    p("Girdiler (hepsi kaynaklı):")
    p(f"  Ortalama hız          {sayi_tr(s['ort_hiz'])} olay/s           (kanit/senaryo.txt)")
    p(f"  Tepe çarpanı          {s['tepe_carpan']:.0f} x  → {sayi_tr(tepe_hiz)} olay/s     (kanit/senaryo.txt)")
    p(f"  Saklama               {s['saklama_gun']:.0f} gün                   (kanit/senaryo.txt)")
    p(f"  Olay başına boyut     {sayi_tr(olay_bayt, 2)} bayt (JSON, UTF-8)   ({kaynak_bayt})")
    p(f"  JSON → Parquet oranı  snappy {sayi_tr(oran['snappy'], 4)} · zstd {sayi_tr(oran['zstd'], 4)} · "
      f"gzip {sayi_tr(oran['gzip'], 4)}")
    p(f"                        (kanit/olcumler.csv Z2: {sayi_tr(o['json_mb'], 1)} MB ham JSON → "
      f"{sayi_tr(o['snappy_mb'], 1)} / {sayi_tr(o['zstd_mb'], 1)} / {sayi_tr(o['gzip_mb'], 1)} MB)")
    p("")
    p("Hesap (1 GB = 10^9 bayt):")
    p(f"  Günde olay            {sayi_tr(s['ort_hiz'])} × 86.400 = {sayi_tr(olay_gun)} olay/gün")
    p(f"  Giriş bant genişliği  ort {sayi_tr(bayt_sn_ort / 1e6, 2)} MB/s · tepe {sayi_tr(bayt_sn_tepe / 1e6, 2)} MB/s")
    p(f"  Günlük ham JSON       {sayi_tr(s['ort_hiz'])} × {sayi_tr(olay_bayt, 2)} × 86.400 = {insan(ham_gun)}/gün")
    p(f"  {s['saklama_gun']:.0f} günlük ham JSON   {insan(ham_toplam)}   (üretimde 3 kopya: {insan(ham_toplam * 3)})")
    p(f"  Parquet olarak        snappy {insan(ham_toplam * oran['snappy'])} · zstd {insan(ham_toplam * oran['zstd'])}"
      f" · gzip {insan(ham_toplam * oran['gzip'])}")
    p("")
    p("Ölçek senaryoları (saklama 365 gün, Parquet = zstd oranı):")
    p(f"  {'kat':>4} {'ort olay/s':>12} {'tepe olay/s':>13} {'tepe giriş':>12} {'ham/gün':>11} "
      f"{'ham JSON':>11} {'Parquet':>11}")
    for x in olcekler:
        p(f"  {x['kat']:>3}x {sayi_tr(x['ort']):>12} {sayi_tr(x['tepe']):>13} "
          f"{insan(x['bant_tepe']) + '/s':>12} {insan(x['gun']):>11} {insan(x['json']):>11} {insan(x['zstd']):>11}")
    p("")
    p("Kapasite planı: TEPEYE göre. Uyarı süresi " f"{s['uyari_sn']:.0f} sn; ortalamaya göre boyutlanan bir akış işi")
    p(f"  tepe saatte {sayi_tr(tepe_hiz)} olay/s karşısında geride kalır ve alarm tam en çok hata olan anda gecikir.")
    p("  Depolama ise ORTALAMAYA göre planlanır (tepe saatler günlük toplamın içinde zaten var).")
    p("")
    p("NOT: H1 eşik tablosuyla karşılaştırma (tek makine mi, dağıtık mı) ve '10x/100x mimari nasıl değişir'")
    p("yorumu rapor Bölüm 4'te bu sayılar üzerinden yazılır; bu dosya yalnızca sayıları üretir.")
    metin = t.getvalue()
    open(CIKTI, "w", encoding="utf-8").write(metin)
    print(metin)
    print(f"✓ {CIKTI} yazıldı · olcumler.csv'ye {len(satirlar)} Z1/hesap satırı eklendi")


if __name__ == "__main__":
    main()
