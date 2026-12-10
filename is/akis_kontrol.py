# -*- coding: utf-8 -*-
"""Akış işi çıktılarını doğrular ve ilerleme dosyasını özetler (salt okur).

  docker compose exec spark spark-submit is/akis_kontrol.py                  # tablolar + son koşu
  docker compose exec spark spark-submit is/akis_kontrol.py --sadece-ilerleme [--kosu <id>]
  docker compose exec spark spark-submit is/akis_kontrol.py --deney-etiketi E --ilerleme-dosya F \\
      --ana-bas 2026-12-06T10:58:30Z --ana-bit 2026-12-06T11:03:30Z --json deney_cikti/watermark/E/kontrol.json

--ana-bas / --ana-bit: ana üretimin (200 olay/s) UTC başlangıç ve bitişi. Verilirse yığın süresi, gecikme üst
sınırı ve ilk alarm süresi yalnızca bu aralıktaki yığınlardan ve :X0 dakikalarından hesaplanır.

--surum-karsilastir V1 V2 --yigin k: yalnızca akis_alarm Delta tablosunun iki sürümünde k yığınının satırlarını
karşılaştırır (yeniden çalışan MERGE aynı sonucu verdi mi).
"""
import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window, functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from akis_iskelet import yollar  # noqa: E402  (yolları üreten tek yer)

ANAHTAR = ["pencere_baslangic", "pencere_bitis", "yol"]


def zaman(metin):
    return datetime.fromisoformat(metin.replace("Z", "+00:00"))


def ilerleme_oku(dosya, kosu):
    with open(dosya, encoding="utf-8") as f:
        kayitlar = [json.loads(s) for s in f if s.strip()]
    kosu = kosu or [k for k in kayitlar if k["tur"] == "parametre"][-1]["kosu_id"]
    return kosu, [k for k in kayitlar if k["kosu_id"] == kosu]


def ilerleme_ozeti(kosu, kayitlar, ana):
    """Sorgu başına yığın süresi, gecikme üst sınırı, durum ve düşen satır sayıları. ana: (bas, bit) ya da None."""
    print(f"\n══ ilerleme dosyası · koşu {kosu}")
    p = next(k for k in kayitlar if k["tur"] == "parametre")
    print("parametreler: " + " ".join(f"{a}={p.get(a)}" for a in
          ("cikti", "watermark_dk", "tetik_sn", "esik", "min_istek", "min_bolum", "max_offset", "deney_etiketi")))
    if ana:
        print(f"ana üretim aralığı (UTC): {ana[0]:%H:%M:%S} – {ana[1]:%H:%M:%S}")
    ozet = {"parametre": {a: p.get(a) for a in ("watermark_dk", "tetik_sn", "esik", "min_istek")}, "sorgu": {}}
    for sorgu in ("akis_alarm", "akis_yavas_yol", "olaylar"):
        yiginlar = [k for k in kayitlar if k["tur"] == "yigin" and k["sorgu"] == sorgu]
        if not yiginlar:
            continue
        dolu = [y for y in yiginlar if y["girdi"] > 0]
        sureler = [y["sure_ms"]["triggerExecution"] for y in dolu]

        def ana_icinde(y):
            return ana is None or ana[0] <= zaman(y["baslangic"]) <= ana[1]

        # Uyarı gecikmesi üst sınırı: k-1 yığını başladıktan hemen sonra gelen olay, k yığını bitince görünür.
        # Trafik yokken geçen süre sayılmaz: iki yığın da girdili olmalı.
        def sinirlar_hesapla(filtre):
            sonuc = []
            for onceki, y in zip(yiginlar, yiginlar[1:]):
                if y["batch"] == onceki["batch"] + 1 and y["girdi"] > 0 and onceki["girdi"] > 0 \
                        and filtre(y) and filtre(onceki):
                    bitis = zaman(y["baslangic"]) + timedelta(milliseconds=y["sure_ms"]["triggerExecution"])
                    sonuc.append((bitis - zaman(onceki["baslangic"])).total_seconds())
            return sonuc

        sinirlar = sinirlar_hesapla(lambda y: True)
        ana_dolu = [y for y in dolu if ana_icinde(y)]
        ana_sureler = [y["sure_ms"]["triggerExecution"] for y in ana_dolu]
        ana_sinirlar = sinirlar_hesapla(ana_icinde)

        def operator(y, ad, alan):
            return sum((d[alan] or 0) for d in y["durum"] if d["operator"] == ad)

        adlar = sorted({d["operator"] for y in yiginlar for d in y["durum"]})
        print(f"\n-- {sorgu}: {len(yiginlar)} yığın ({len(dolu)} tanesi girdili)")
        s = ozet["sorgu"][sorgu] = {"yigin": len(yiginlar), "girdili": len(dolu), "operator": {}}
        if not dolu:
            continue
        s.update(girdi=sum(y["girdi"] for y in dolu),
                 kirli=sum(y["gozlem"].get("kalite", {}).get("kirli", 0) for y in dolu),
                 tekil=sum(y["gozlem"].get("tekil", {}).get("n", 0) for y in dolu),
                 tekrar_dusen=sum(operator(y, "dedupeWithinWatermark", "tekrar_dusen") for y in dolu))
        print(f"girdi satırı toplamı: {s['girdi']} | kirli toplamı: {s['kirli']} | tekil toplamı: {s['tekil']} | "
              f"tekrar olarak düşen: {s['tekrar_dusen']}")
        s.update(yigin_ort_s=sum(sureler) / len(sureler) / 1000, yigin_en_cok_s=max(sureler) / 1000)
        print(f"mikro-yığın süresi (triggerExecution, girdili): ortalama {s['yigin_ort_s']:.2f} s, "
              f"en az {min(sureler) / 1000:.2f} s, en çok {s['yigin_en_cok_s']:.2f} s")
        if sinirlar:
            s.update(gecikme_ort_s=sum(sinirlar) / len(sinirlar), gecikme_en_cok_s=max(sinirlar))
            print(f"gecikme üst sınırı (bitiş_k − başlangıç_k-1): ortalama {s['gecikme_ort_s']:.2f} s, "
                  f"en çok {s['gecikme_en_cok_s']:.2f} s ({len(sinirlar)} yığın çifti)")
        if ana and ana_sureler:
            s.update(ana_yigin=len(ana_sureler), ana_yigin_ort_s=sum(ana_sureler) / len(ana_sureler) / 1000,
                     ana_yigin_en_cok_s=max(ana_sureler) / 1000)
            print(f"ANA ÜRETİM yığın süresi: {len(ana_sureler)} yığın, ortalama {s['ana_yigin_ort_s']:.2f} s, "
                  f"en çok {s['ana_yigin_en_cok_s']:.2f} s")
            if ana_sinirlar:
                s.update(ana_gecikme_ort_s=sum(ana_sinirlar) / len(ana_sinirlar), ana_gecikme_en_cok_s=max(ana_sinirlar))
                print(f"ANA ÜRETİM gecikme üst sınırı: ortalama {s['ana_gecikme_ort_s']:.2f} s, "
                      f"en çok {s['ana_gecikme_en_cok_s']:.2f} s ({len(ana_sinirlar)} yığın çifti)")
        for ad in adlar:
            o = s["operator"][ad] = {
                "en_cok_durum_satiri": max(operator(y, ad, "satir") for y in yiginlar),
                "watermark_dusen": sum(operator(y, ad, "watermark_dusen") for y in yiginlar),
                "en_cok_bellek_bayt": max(operator(y, ad, "bellek_bayt") for y in yiginlar)}
            print(f"operatör {ad}: en çok durum satırı {o['en_cok_durum_satiri']}, "
                  f"watermark ile düşen toplam {o['watermark_dusen']}, "
                  f"en çok durum belleği {o['en_cok_bellek_bayt']} bayt")
        s["son_watermark"] = yiginlar[-1]["watermark"]
        print(f"son watermark: {s['son_watermark']}")
        yazmalar = [k["yazma_ms"] for k in kayitlar if k["tur"] == "cikti" and k["sorgu"] == sorgu and k.get("satir", 1)]
        if yazmalar and sorgu != "olaylar":
            print(f"foreachBatch süresi: ortalama {sum(yazmalar) / len(yazmalar) / 1000:.2f} s, "
                  f"en çok {max(yazmalar) / 1000:.2f} s")
        kes = [k for k in kayitlar if k["tur"] == "cikti" and k["sorgu"] == sorgu and k.get("kesinlestirme_ms") is not None]
        if kes:
            s.update(kesinlestirme_ort_s=sum(k["kesinlestirme_ms"] for k in kes) / len(kes) / 1000,
                     kesinlestirme_en_cok_s=max(k["kesinlestirme_ms"] for k in kes) / 1000,
                     kesinlestirilen_satir=sum(k.get("kesinlesen") or 0 for k in kes))
            print(f"kesinleştirme UPDATE: {len(kes)} yığında, ortalama {s['kesinlestirme_ort_s']:.2f} s, "
                  f"en çok {s['kesinlestirme_en_cok_s']:.2f} s, kesinleşen satır toplamı {s['kesinlestirilen_satir']}")
    return ozet


def on_kesin_sayilari(alarm):
    """Ön alarm verilen satırların son durumu. 'kesin_once_on' = ön alarm bir önceki yığında görünmüştü,
    'ayni_yiginda' = alarm doğduğu yığında kesinleşti (hiç geçici görünmedi)."""
    ok = alarm.filter(F.col("ilk_alarm_zamani").isNotNull())

    def say(kosul):
        return F.coalesce(F.sum(kosul.cast("int")), F.lit(0))

    d = F.col("alarm_durumu")
    onceki = F.col("ilk_alarm_batch_id") < F.col("kesinlesme_batch_id")
    ayni = F.col("ilk_alarm_batch_id") == F.col("kesinlesme_batch_id")
    r = ok.agg(F.count("*").alias("on_alarm_verilen"),
               say(d == "on").alias("hala_on"),
               say(d == "kesin").alias("kesin"),
               say(d == "geri_cekildi").alias("geri_cekildi"),
               say((d == "kesin") & onceki).alias("kesin_once_on"),
               say((d == "kesin") & ayni).alias("kesin_ayni_yiginda"),
               say((d == "geri_cekildi") & onceki).alias("geri_once_on"),
               say((d == "geri_cekildi") & ayni).alias("geri_ayni_yiginda")).first().asDict()
    kesinlesen = r["kesin"] + r["geri_cekildi"]
    r["geri_cekilme_orani"] = (r["geri_cekildi"] / kesinlesen) if kesinlesen else None
    return r


def x0_dakikalari(ilerleme_kayitlari, ana):
    """İncelenecek :X0:00 anları (UTC)."""
    if ana:
        x0 = ana[0].replace(second=0, microsecond=0)
        if x0 < ana[0]:
            x0 += timedelta(minutes=1)
        x0 += timedelta(minutes=(10 - x0.minute % 10) % 10)
        son = ana[1]
    else:
        girdili = [y for y in ilerleme_kayitlari if y["girdi"] > 0]
        x0 = zaman(girdili[0]["baslangic"]).replace(second=0, microsecond=0)
        x0 += timedelta(minutes=(10 - x0.minute % 10) % 10 or 10)
        son = zaman(girdili[-1]["baslangic"])
    sonuc = []
    while x0 <= son:
        sonuc.append(x0)
        x0 += timedelta(minutes=10)
    return sonuc


def tablo_kontrol(spark, kayitlar, y, ana):
    sonuc = {}
    print("\n══ Delta tabloları")
    tablolar = {}
    for ad, yol in (("akis_alarm", y["alarm"]), ("akis_yol_gecikme", y["yol"]), ("akis_yavas_yol", y["yavas"])):
        df = spark.read.format("delta").load(yol).cache()
        tablolar[ad] = df
        n = df.count()
        tekrarli = df.groupBy(*ANAHTAR).count().filter("count > 1").count()
        print(f"{ad}: {n} satır · {df.select('pencere_baslangic').distinct().count()} pencere · "
              f"aynı (pencere, yol) için birden çok satır: {tekrarli}")
        sonuc[ad] = {"satir": n, "anahtar_tekrari": tekrarli}
    alarm, yol_df, yavas = tablolar["akis_alarm"], tablolar["akis_yol_gecikme"], tablolar["akis_yavas_yol"]

    olaylar = spark.read.parquet(y["olay"]).cache()
    print(f"\n══ olay akışı {y['olay']}")
    print(f"sütunlar: {', '.join(olaylar.columns)}")
    print(f"'ip' sütunu var mı: {'ip' in olaylar.columns} · 'olay_kimligi' var mı: {'olay_kimligi' in olaylar.columns} · "
          f"/24 olmayan ip_maskeli: {olaylar.filter(~F.col('ip_maskeli').rlike(r'[.]0/24$')).count()}")
    n_olay = olaylar.count()
    print(f"satır: {n_olay}")
    sonuc["olay_parquet_satir"] = n_olay
    jvm = spark._jvm
    boyutlar = []
    for dosya in spark.read.parquet(y["olay"]).inputFiles():   # önbellekli df boş liste döner
        yol = jvm.org.apache.hadoop.fs.Path(jvm.java.net.URI(dosya))
        boyutlar.append(yol.getFileSystem(spark._jsc.hadoopConfiguration()).getFileStatus(yol).getLen())
    if boyutlar:
        print(f"Parquet dosyası (işlem günlüğündeki): {len(boyutlar)} adet · toplam {sum(boyutlar)} bayt · "
              f"ortalama {sum(boyutlar) / len(boyutlar):.0f} bayt · en küçük {min(boyutlar)} · en büyük {max(boyutlar)}")

    print("\n══ tutarlılık: üç sorgu aynı olayları saydı mı?")
    p5 = olaylar.groupBy(F.window("olay_zamani", "5 minutes").alias("w"), "yol").count() \
        .select(F.col("w.start").alias("pencere_baslangic"), F.col("w.end").alias("pencere_bitis"), "yol",
                F.col("count").alias("n_olay"))

    def fark(df, ad):
        j = p5.join(df.select(*ANAHTAR, "istek"), ANAHTAR, "left")
        uyusmayan = j.filter(F.col("istek").isNull() | (F.col("istek") != F.col("n_olay"))).count()
        print(f"olay Parquet'i vs {ad} (5 dk pencere, yol): {p5.count()} anahtar, uyuşmayan {uyusmayan}")
        return uyusmayan

    # S1 kayan pencere olduğundan yalnızca S2 ile doğrudan, 5 dk sabit pencere karşılaştırılır.
    sonuc["parquet_vs_yol_gecikme_uyusmayan"] = fark(yol_df, "akis_yol_gecikme")
    p = next(k for k in kayitlar if k["tur"] == "parametre")
    sira = Window.partitionBy("pencere_baslangic").orderBy(F.desc("p95_sure_ms"), F.desc("ort_sure_ms"), "yol")
    beklenen = (yol_df.filter(F.col("istek") >= p["min_istek"]).withColumn("sira", F.row_number().over(sira))
                .filter("sira <= 10").select(*ANAHTAR, "sira", "istek"))
    gercek = yavas.select(*ANAHTAR, "sira", "istek")
    fazla, eksik = gercek.subtract(beklenen).count(), beklenen.subtract(gercek).count()
    en_cok = yavas.groupBy("pencere_baslangic").count().agg(F.max("count")).first()[0]
    print(f"akis_yavas_yol = akis_yol_gecikme'den yeniden hesaplanan ilk 10: fazla {fazla}, eksik {eksik} · "
          f"pencere başına en çok satır {en_cok}")
    sonuc["yavas_yol"] = {"fazla": fazla, "eksik": eksik, "pencere_basina_en_cok": en_cok}

    # ── S1: ön / kesin alarm
    print("\n══ S1 alarmları")
    ilk = alarm.filter(F.col("ilk_alarm_zamani").isNotNull())
    print(f"en az bir kez alarm veren (pencere, yol): {ilk.count()} · son durumda alarm: {ilk.filter('alarm').count()} · "
          f"geçici (sonradan alarm=false): {ilk.filter(~F.col('alarm')).count()} · "
          f"alarm veren farklı yol: {ilk.select('yol').distinct().count()}")
    (alarm.filter("alarm").orderBy(F.desc("istek")).limit(8)
     .select("pencere_baslangic", "pencere_bitis", "yol", "istek", "hata_5xx",
             F.round("hata_orani", 4).alias("oran"), "alarm", "alarm_durumu", "ilk_alarm_zamani").show(8, truncate=False))

    print("══ ön / kesin / geri çekilen alarm (alarm_durumu)")
    yiginlar = [k for k in kayitlar if k["tur"] == "yigin" and k["sorgu"] == "akis_alarm"]
    girdili = [k for k in yiginlar if k["girdi"] > 0]
    uretim_bas = ana[0] if ana else zaman(girdili[0]["baslangic"])
    sonuc["uretim_baslangic"] = f"{uretim_bas:%Y-%m-%dT%H:%M:%SZ}"
    ts = F.lit(f"{uretim_bas:%Y-%m-%d %H:%M:%S}").cast("timestamp")
    sayilar = {"tum": on_kesin_sayilari(alarm), "uretim_sonrasi": on_kesin_sayilari(alarm.filter(F.col("pencere_bitis") > ts))}
    for ad, r in sayilar.items():
        oran = f"%{100 * r['geri_cekilme_orani']:.1f}" if r["geri_cekilme_orani"] is not None else "—"
        print(f"[{ad}] ön alarm verilen {r['on_alarm_verilen']} · hâlâ on {r['hala_on']} · kesin {r['kesin']} "
              f"(önceki yığında ön alarmlı {r['kesin_once_on']}, aynı yığında doğrudan {r['kesin_ayni_yiginda']}) · "
              f"geri çekildi {r['geri_cekildi']} (önceki yığında ön alarmlı {r['geri_once_on']}, "
              f"aynı yığında {r['geri_ayni_yiginda']}) · geri çekilme oranı = geri/(kesin+geri) = {oran}")
    sonuc["on_kesin"] = sayilar
    durumlar = {r["alarm_durumu"]: r["count"] for r in alarm.groupBy("alarm_durumu").count().collect()}
    print(f"alarm_durumu dağılımı (tüm satırlar, None = hiç alarm yok ve kesinleşmemiş ya da alarmsız): {durumlar}")

    # ── denetimler
    print("\n══ denetimler")
    wm_kayit = [k for k in kayitlar if k["tur"] == "cikti" and k["sorgu"] == "akis_alarm" and k.get("watermark_ms")]
    denetim = sonuc["denetim"] = {}
    if wm_kayit:
        son_wm = datetime.fromtimestamp(max(k["watermark_ms"] for k in wm_kayit) / 1000, tz=timezone.utc)
        sonuc["son_watermark_ms_s1"] = max(k["watermark_ms"] for k in wm_kayit)
        wm_ts = F.lit(f"{son_wm:%Y-%m-%d %H:%M:%S.%f}").cast("timestamp")
        kes_ama_ileride = alarm.filter(F.col("kesinlesme_zamani").isNotNull() & (F.col("pencere_bitis") > wm_ts)).count()
        kesmemis_ama_geride = alarm.filter(F.col("kesinlesme_zamani").isNull() & (F.col("pencere_bitis") <= wm_ts)).count()
        print(f"son watermark (S1, offsets dosyasından) {son_wm:%H:%M:%S} UTC · kesinleşmiş ama bitişi > watermark: "
              f"{kes_ama_ileride} · kesinleşmemiş ama bitişi ≤ watermark: {kesmemis_ama_geride}  (ikisi de 0 olmalı)")
        denetim.update(kesinlesmis_ama_bitis_watermark_ustu=kes_ama_ileride,
                       kesinlesmemis_ama_bitis_watermark_alti=kesmemis_ama_geride)
    sonra = alarm.filter(F.col("kesinlesme_batch_id").isNotNull() & (F.col("batch_id") > F.col("kesinlesme_batch_id"))).count()
    print(f"kesinleştikten sonra güncellenen satır (batch_id > kesinlesme_batch_id): {sonra}  (0 olmalı)")
    denetim["kesinlestikten_sonra_guncellenen"] = sonra

    # Olay Parquet'inden S1'i yeniden hesapla. Önce BÜTÜN satırlar (kısa koşuda kesinleşen satır olmayabilir),
    # sonra kesinleşmiş satırlar ve alarm durumu.
    yeniden = (olaylar.groupBy(F.window("olay_zamani", "5 minutes", "1 minute").alias("w"), "yol")
               .agg(F.count("*").alias("istek_p"), F.sum((F.col("durum") >= 500).cast("int")).alias("hata_p"))
               .select(F.col("w.start").alias("pencere_baslangic"), F.col("w.end").alias("pencere_bitis"), "yol",
                       "istek_p", "hata_p")
               .withColumn("alarm_p", (F.col("istek_p") >= p["min_istek"])
                           & (F.col("hata_p") / F.col("istek_p") > F.lit(p["esik"]))))
    s1_uyumsuz = (alarm.select(*ANAHTAR, "istek", "hata_5xx").join(yeniden, ANAHTAR, "full_outer")
                  .filter(~F.col("istek").eqNullSafe(F.col("istek_p"))
                          | ~F.col("hata_5xx").eqNullSafe(F.col("hata_p"))).count())
    print(f"olay Parquet'inden yeniden hesap (bütün S1 satırları): uyuşmayan (pencere, yol) {s1_uyumsuz}")
    denetim["s1_uyumsuz"] = s1_uyumsuz
    kesin_tablo = alarm.filter(F.col("kesinlesme_zamani").isNotNull())
    if wm_kayit:
        yeniden = yeniden.filter(F.col("pencere_bitis") <= wm_ts)
    j = kesin_tablo.join(yeniden, ANAHTAR, "full_outer").cache()
    sadece_tablo = j.filter(F.col("istek_p").isNull()).count()
    sadece_parquet = j.filter(F.col("istek").isNull()).count()
    ikisi = j.filter(F.col("istek").isNotNull() & F.col("istek_p").isNotNull())
    sayim_farkli = ikisi.filter((F.col("istek") != F.col("istek_p")) | (F.col("hata_5xx") != F.col("hata_p"))).count()
    beklenen_durum = (F.when(F.col("alarm_p"), F.lit("kesin"))
                      .when(F.col("ilk_alarm_zamani").isNotNull(), F.lit("geri_cekildi")))
    durum_yanlis = ikisi.filter(~F.col("alarm_durumu").eqNullSafe(beklenen_durum)).count()
    print(f"olay Parquet'inden yeniden hesap (kesinleşmiş satırlar): ikisinde de olan {ikisi.count()} · yalnız tabloda "
          f"{sadece_tablo} · yalnız Parquet'te {sadece_parquet} · istek/5xx sayısı farklı {sayim_farkli} · "
          f"alarm_durumu beklenenden farklı {durum_yanlis}")
    denetim.update(yeniden_hesap_ortak=ikisi.count(), yeniden_hesap_yalniz_tablo=sadece_tablo,
                   yeniden_hesap_yalniz_parquet=sadece_parquet, yeniden_hesap_sayim_farkli=sayim_farkli,
                   yeniden_hesap_durum_yanlis=durum_yanlis)

    # ── ilk ön alarm ve kesinleşme gecikmesi
    if ilk.count() == 0:
        return sonuc
    print("\n══ ilk ön alarm ve kesinleşme gecikmesi (:X0 patlama dakikaları" + (", yalnızca ana üretim)" if ana else ")"))
    ciktilar = {k["batch"]: k for k in kayitlar if k["tur"] == "cikti" and k["sorgu"] == "akis_alarm"}
    sonuc["x0"] = []
    x0lar = x0_dakikalari(yiginlar, ana) if girdili else []
    if not x0lar:
        print("aralıkta patlama dakikası yok; doğrudan ölçüm yapılamadı")
    for x0 in x0lar:
        an = F.lit(f"{x0:%Y-%m-%d %H:%M:%S}").cast("timestamp")
        kayit = {"x0": f"{x0:%H:%M:%S}"}
        icerir = ilk.filter((F.col("pencere_baslangic") <= an) & (F.col("pencere_bitis") > an)
                            & (F.col("ilk_alarm_zamani") >= an)).cache()
        n = icerir.count()
        b = icerir.agg(F.min("ilk_alarm_batch_id")).first()[0] if n else None
        if b in ciktilar:      # yeniden başlatmada yığın önceki koşunun kaydında kalmış olabilir
            bitis = zaman(ciktilar[b]["bitis"])
            kayit.update(ilk_on_alarm_yigin=b, ilk_on_alarm_s=(bitis - x0).total_seconds(), alarm_veren=n,
                         hala_alarm=icerir.filter("alarm").count(), geri_cekilen=icerir.filter(~F.col("alarm")).count())
            print(f"{x0:%H:%M:%S} UTC patlaması → ilk ön alarm yığını {b}, Delta yazımı bitti {bitis:%H:%M:%S.%f} → "
                  f"{kayit['ilk_on_alarm_s']:.1f} s (patlama dakikasının başından; tek koşu)")
            print(f"  bu dakikayı içeren pencerelerde alarm vermiş (pencere, yol): {n} · son durumda hâlâ alarm: "
                  f"{kayit['hala_alarm']} · geri çekilen: {kayit['geri_cekilen']}")
        else:
            print(f"{x0:%H:%M:%S} UTC patlamasını içeren pencerelerde alarm yok")
        # kesinleşme gecikmesi: bu dakikayı içeren 5 pencere, pencere başına en erken kesinleşme − pencere bitişi
        satirlar = (alarm.filter((F.col("pencere_baslangic") <= an) & (F.col("pencere_bitis") > an)
                                 & F.col("kesinlesme_zamani").isNotNull())
                    .groupBy("pencere_bitis").agg(F.min("kesinlesme_zamani").alias("k"))
                    .select("pencere_bitis", (F.col("k").cast("double") - F.col("pencere_bitis").cast("double")).alias("s"))
                    .orderBy("pencere_bitis").collect())
        if satirlar:
            sn = [r["s"] for r in satirlar]
            kayit.update(kesinlesme_pencere=len(sn), kesinlesme_ort_s=sum(sn) / len(sn), kesinlesme_en_az_s=min(sn),
                         kesinlesme_en_cok_s=max(sn))
            print(f"  kesinleşme gecikmesi (kesinlesme_zamani − pencere_bitis), {len(sn)}/5 pencere: ortalama "
                  f"{kayit['kesinlesme_ort_s']:.1f} s, en az {min(sn):.1f} s, en çok {max(sn):.1f} s")
        else:
            print("  bu dakikayı içeren pencerelerden kesinleşen yok")
        sonuc["x0"].append(kayit)
    return sonuc


def surum_karsilastir(spark, y, v1, v2, yigin):
    """Aynı batchId'nin ilk ve yeniden çalışan MERGE'inden sonraki tablo sürümleri."""
    # guncelleme_zamani her yazımda değişir; kesinleşme sütunlarını MERGE değil ayrı UPDATE yazar.
    disarida = ["guncelleme_zamani", "alarm_durumu", "kesinlesme_zamani", "kesinlesme_batch_id"]
    oku = lambda v: spark.read.format("delta").option("versionAsOf", v).load(y["alarm"])
    a, b = oku(v1), oku(v2)
    sa, sb = (d.filter(F.col("batch_id") == yigin).drop(*disarida).cache() for d in (a, b))
    r = {"v1": v1, "v2": v2, "yigin": yigin, "yigin_satir_v1": sa.count(), "yigin_satir_v2": sb.count(),
         "yalniz_v1": sa.exceptAll(sb).count(), "yalniz_v2": sb.exceptAll(sa).count(),
         "tablo_satir_v1": a.count(), "tablo_satir_v2": b.count()}
    print(f"══ akis_alarm sürüm karşılaştırması (karşılaştırma dışı sütunlar: {', '.join(disarida)})")
    for k, v in r.items():
        print(f"{k}={v}")
    return r


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ilerleme-dosya", default="/kit/deney_cikti/akis_ilerleme.jsonl")
    ap.add_argument("--kosu", default=None, help="koşu kimliği (varsayılan: dosyadaki son koşu)")
    ap.add_argument("--sadece-ilerleme", action="store_true")
    ap.add_argument("--deney-etiketi", default=None, help="akis_iskelet.py'ye verilen etiket (yollar için)")
    ap.add_argument("--json", default=None, help="makine okunur özetin yazılacağı dosya")
    ap.add_argument("--ana-bas", default=None, help="ana üretim başlangıcı (UTC, ISO)")
    ap.add_argument("--ana-bit", default=None, help="ana üretim bitişi (UTC, ISO)")
    ap.add_argument("--surum-karsilastir", nargs=2, type=int, default=None, metavar=("V1", "V2"))
    ap.add_argument("--yigin", type=int, default=None, help="--surum-karsilastir için batchId")
    a = ap.parse_args()
    if a.surum_karsilastir:
        spark = (SparkSession.builder.appName("akis-kontrol")
                 .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        r = surum_karsilastir(spark, yollar(a.deney_etiketi), *a.surum_karsilastir, a.yigin)
        if a.json:
            with open(a.json, "w", encoding="utf-8", newline="\n") as f:
                json.dump(r, f, ensure_ascii=False, indent=1)
                f.write("\n")
        return
    ana = (zaman(a.ana_bas), zaman(a.ana_bit)) if a.ana_bas and a.ana_bit else None
    kosu, kayitlar = ilerleme_oku(a.ilerleme_dosya, a.kosu)
    y = yollar(a.deney_etiketi)
    sonuc = {"kosu": kosu, "deney_etiketi": a.deney_etiketi}
    if not a.sadece_ilerleme:
        spark = (SparkSession.builder.appName("akis-kontrol")
                 .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        sonuc["tablolar"] = tablo_kontrol(spark, kayitlar, y, ana)
    sonuc["ilerleme"] = ilerleme_ozeti(kosu, kayitlar, ana)
    if a.json:
        with open(a.json, "w", encoding="utf-8", newline="\n") as f:
            json.dump(sonuc, f, ensure_ascii=False, indent=1, default=str)
            f.write("\n")
        print(f"\nJSON özeti: {a.json}")


if __name__ == "__main__":
    main()
