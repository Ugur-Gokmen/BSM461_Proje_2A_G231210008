# -*- coding: utf-8 -*-
"""Z10 — İki toplu soruyu cevaplayan grafikler + tek cümlelik bulgular (Kişi 3).

Kaynak: Kişi 1'in toplu işinin Delta özet tabloları (Spark gerekmez, delta_oku ile okunur)
  Toplu Soru 1 ← s3a://tablolar/log_ozet_saatlik   → kanit/grafik-1.png (+ grafik-1-tablo.csv)
  Toplu Soru 2 ← s3a://tablolar/log_ozet_hata_yol  → kanit/grafik-2.png (+ grafik-2-tablo.csv)
Bulgu cümleleri veriden hesaplanır (elle sayı yazılmaz)     → kanit/grafik-bulgular.txt

  docker compose exec araclar python analiz/toplu_grafikler.py
(matplotlib araclar imajında: araclar/Dockerfile — değiştiyse: docker compose build araclar)
"""
import csv
import os
import re
import sys
from collections import defaultdict

KOK = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(KOK, "arama_pano"))
sys.path.insert(0, os.path.join(KOK, "araclar"))
from delta_oku import delta_tablo_oku  # noqa: E402

KANIT = os.path.join(KOK, "kanit")
SAATLIK = "s3a://tablolar/log_ozet_saatlik"
HATA_YOL = "s3a://tablolar/log_ozet_hata_yol"

# Kategorik renkler sabit sırada (kurum türü → renk her iki grafikte aynı). Doğrulandı:
# validate_palette.js "#257de0,#f47230,#00b894,#f2a600" --mode light → CVD ΔE ≥ 11.8, normal ΔE ≥ 23.8
KURUM_SIRA = ["veri-merkezi", "ev", "mobil", "kurumsal"]
RENK = {"veri-merkezi": "#257de0", "ev": "#f47230", "mobil": "#00b894", "kurumsal": "#f2a600"}
DIGER_RENK = "#9c9c9c"
METIN, METIN2, IZGARA = "#1f1f1f", "#6b6b6b", "#e6e6e6"


def tr(x, ondalik=0):
    return f"{x:,.{ondalik}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def stil(plt):
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": IZGARA, "axes.labelcolor": METIN2,
        "xtick.color": METIN2, "ytick.color": METIN2, "axes.titlecolor": METIN, "axes.titlesize": 11,
        "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": IZGARA,
        "grid.linewidth": 0.8, "axes.axisbelow": True, "legend.frameon": False,
    })


def renk(k):
    return RENK.get(k, DIGER_RENK)


def kurum_sirasi(mevcut):
    return [k for k in KURUM_SIRA if k in mevcut] + sorted(set(mevcut) - set(KURUM_SIRA))


# ─────────────────────────────────────────────────────────── Grafik 1
def grafik1(plt):
    tablo, surum = delta_tablo_oku(SAATLIK)
    satirlar = tablo.to_pylist()
    kurumlar = kurum_sirasi({r["kurum_turu"] for r in satirlar})
    saatler = list(range(24))
    istek = {k: [0] * 24 for k in kurumlar}
    hata = {k: [0] * 24 for k in kurumlar}
    for r in satirlar:
        istek[r["kurum_turu"]][int(r["tr_saat"])] += int(r["istek_sayisi"])
        hata[r["kurum_turu"]][int(r["tr_saat"])] += int(r["hata_4xx_5xx"])
    oran = {k: [100 * hata[k][h] / istek[k][h] if istek[k][h] else None for h in saatler] for k in kurumlar}

    fig, (ust, alt) = plt.subplots(2, 1, figsize=(10, 7.2), sharex=True, gridspec_kw={"height_ratios": [3, 2]})
    taban = [0] * 24
    for k in kurumlar:
        ust.bar(saatler, istek[k], bottom=taban, color=renk(k), width=0.78, label=k,
                edgecolor="white", linewidth=1.0)
        taban = [a + b for a, b in zip(taban, istek[k])]
    ust.set_title("Toplu Soru 1 · Günün saatine (TR) göre istek hacmi, kurum türü kırılımıyla", loc="left")
    ust.set_ylabel("istek sayısı (14 gün toplamı)")
    ust.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: tr(v)))
    ust.grid(axis="x", visible=False)
    ust.legend(ncol=len(kurumlar), loc="upper left", bbox_to_anchor=(0, 1.0), fontsize=9)

    for k in kurumlar:
        alt.plot(saatler, oran[k], color=renk(k), linewidth=2, marker="o", markersize=3.5, label=k)
    alt.set_title("4xx/5xx hata oranı, kurum türüne göre", loc="left")
    alt.set_ylabel("hata oranı (%)")
    alt.set_xlabel("saat (Türkiye, UTC+3)")
    alt.set_xticks(saatler, [f"{h:02d}" for h in saatler])
    alt.set_xlim(-0.6, 23.6)
    alt.grid(axis="x", visible=False)
    fig.tight_layout()
    yol = os.path.join(KANIT, "grafik-1.png")
    fig.savefig(yol, dpi=200)
    plt.close(fig)

    with open(os.path.join(KANIT, "grafik-1-tablo.csv"), "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["tr_saat", "kurum_turu", "istek_sayisi", "hata_4xx_5xx", "hata_orani_yuzde"])
        for h in saatler:
            for k in kurumlar:
                w.writerow([h, k, istek[k][h], hata[k][h], f"{oran[k][h]:.2f}" if oran[k][h] is not None else ""])

    # bulgu — hepsi yukarıdaki sayılardan
    toplam_saat = [sum(istek[k][h] for k in kurumlar) for h in saatler]
    genel = sum(toplam_saat)
    zirve = max(saatler, key=lambda h: toplam_saat[h])
    dip = min(saatler, key=lambda h: toplam_saat[h])
    vm = "veri-merkezi" if "veri-merkezi" in kurumlar else kurumlar[0]
    vm_pay = 100 * sum(istek[vm]) / genel
    vm_pay_saat = {h: 100 * istek[vm][h] / toplam_saat[h] for h in saatler if toplam_saat[h]}
    vm_max_saat = max(vm_pay_saat, key=vm_pay_saat.get)
    en_oran = max(((k, h) for k in kurumlar for h in saatler if oran[k][h] is not None),
                  key=lambda kh: oran[kh[0]][kh[1]])
    vm_min_saat = min(vm_pay_saat, key=vm_pay_saat.get)
    bulgu = (f"Trafik TR saatiyle {zirve:02d}:00'da zirveye çıkıyor ({tr(toplam_saat[zirve])} istek) ve en sakin saat "
             f"olan {dip:02d}:00'ın {tr(toplam_saat[zirve] / toplam_saat[dip], 1)} katına ulaşıyor; otomatik görünümlü "
             f"{vm} IP'lerinin toplam trafikteki payı %{tr(vm_pay, 1)} ve bu pay her saatte "
             f"%{tr(vm_pay_saat[vm_min_saat], 1)}–%{tr(vm_pay_saat[vm_max_saat], 1)} aralığında kalıyor (bot trafiği de "
             f"gün içi döngüyü izliyor); 4xx/5xx oranının en yüksek olduğu nokta {en_oran[0]} türü, "
             f"{en_oran[1]:02d}:00 (%{tr(oran[en_oran[0]][en_oran[1]], 2)}).")
    return yol, bulgu, surum, genel


# ─────────────────────────────────────────────────────────── Grafik 2
def yol_sablonu(yol):
    return re.sub(r"/\d+", "/{id}", yol or "")


def grafik2(plt, ilk=15):
    tablo, surum = delta_tablo_oku(HATA_YOL)
    satirlar = tablo.to_pylist()
    kurumlar = kurum_sirasi({r["kurum_turu"] for r in satirlar})
    kombi = defaultdict(lambda: defaultdict(int))
    sure = defaultdict(float)
    ulke = defaultdict(int)
    for r in satirlar:
        anahtar = f"{r['yontem']} {yol_sablonu(r['yol'])}"
        kombi[anahtar][r["kurum_turu"]] += int(r["hata_sayisi"])
        sure[anahtar] += float(r["toplam_sure_ms"])
        ulke[r["ulke"]] += int(r["hata_sayisi"])
    toplam = {a: sum(v.values()) for a, v in kombi.items()}
    genel = sum(toplam.values())
    sirali = sorted(toplam, key=toplam.get, reverse=True)
    secilen = sirali[:ilk][::-1]     # en büyük en üstte

    fig, ax = plt.subplots(figsize=(10, 6.6))
    taban = [0] * len(secilen)
    for k in kurumlar:
        degerler = [kombi[a][k] for a in secilen]
        ax.barh(secilen, degerler, left=taban, color=renk(k), height=0.72, label=k,
                edgecolor="white", linewidth=1.0)
        taban = [x + y for x, y in zip(taban, degerler)]
    kumulatif, birikim = {}, 0
    for a in sirali:
        birikim += toplam[a]
        kumulatif[a] = 100 * birikim / genel
    for i, a in enumerate(secilen):           # seçici etiket: değer + kümülatif pay
        ax.annotate(f"{tr(toplam[a])}  (kümülatif %{tr(kumulatif[a], 1)})", (taban[i], i), xytext=(5, 0),
                    textcoords="offset points", va="center", fontsize=8, color=METIN2)
    ax.set_title(f"Toplu Soru 2 · 4xx/5xx hata yükünün en büyük {ilk} (yöntem, yol şablonu) kombinasyonu",
                 loc="left")
    ax.set_xlabel("4xx/5xx hata sayısı (14 gün)")
    ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: tr(v)))
    ax.set_xlim(0, max(taban) * 1.32)
    ax.grid(axis="y", visible=False)
    ax.legend(ncol=len(kurumlar), loc="lower right", fontsize=9, title="kurum türü", title_fontsize=9)
    fig.tight_layout()
    yol = os.path.join(KANIT, "grafik-2.png")
    fig.savefig(yol, dpi=200)
    plt.close(fig)

    with open(os.path.join(KANIT, "grafik-2-tablo.csv"), "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["sira", "yontem_yol_sablon", *kurumlar, "toplam_hata", "kumulatif_pay_yuzde", "toplam_sure_ms"])
        for i, a in enumerate(sirali, start=1):
            w.writerow([i, a, *[kombi[a][k] for k in kurumlar], toplam[a], f"{kumulatif[a]:.2f}", f"{sure[a]:.1f}"])

    ilk_a = sirali[0]
    vm = "veri-merkezi" if "veri-merkezi" in kurumlar else kurumlar[0]
    vm_ilk_pay = 100 * kombi[ilk_a][vm] / toplam[ilk_a]
    vm_genel = 100 * sum(kombi[a][vm] for a in kombi) / genel
    tr_ulke = max(ulke, key=ulke.get)
    sure_ilk = max(sure, key=sure.get)
    bulgu = (f"'{ilk_a}' kombinasyonunun 4xx/5xx hataları içindeki payı %{tr(100 * toplam[ilk_a] / genel, 1)}, "
             f"ilk 3 kombinasyonun payı %{tr(kumulatif[sirali[2]], 1)}; bu kombinasyonda {vm} IP'lerinin payı "
             f"%{tr(vm_ilk_pay, 1)} (tüm hatalarda %{tr(vm_genel, 1)}), en çok hata üreten ülke {tr_ulke} "
             f"(pay %{tr(100 * ulke[tr_ulke] / genel, 1)}) ve en çok toplam yanıt süresi harcanan kombinasyon '{sure_ilk}'.")
    return yol, bulgu, surum, genel


def main():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    stil(plt)
    y1, b1, v1, n1 = grafik1(plt)
    y2, b2, v2, n2 = grafik2(plt)
    metin = (
        "Z10 — TOPLU ANALİZ GRAFİKLERİ VE BULGULAR (her sayı aşağıdaki tablolardan hesaplanmıştır)\n\n"
        f"Grafik 1 — {os.path.relpath(y1, KOK)}  (kaynak {SAATLIK}, Delta v{v1}, {tr(n1)} istek; "
        "tablo: kanit/grafik-1-tablo.csv)\n"
        f"Bulgu: {b1}\n\n"
        f"Grafik 2 — {os.path.relpath(y2, KOK)}  (kaynak {HATA_YOL}, Delta v{v2}, {tr(n2)} hata; "
        "tablo: kanit/grafik-2-tablo.csv)\n"
        f"Bulgu: {b2}\n"
    )
    with open(os.path.join(KANIT, "grafik-bulgular.txt"), "w", encoding="utf-8") as f:
        f.write(metin)
    print(metin)


if __name__ == "__main__":
    main()
