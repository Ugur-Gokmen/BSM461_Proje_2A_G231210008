# -*- coding: utf-8 -*-
"""Z3 ölçümü: aday bölüm anahtarları, sıcak nokta / tuzlama ve tekrar (idempotentlik).

s3a://ham/log/ altındaki toplu veriyi toplu_is.py ile aynı şema ve temizlik
kuralıyla okur (araclar/kvkk_ve_kalite.py).

  1. Aday anahtarlar (ip, yol, tarih, ip+yol, ip+salt): farklı değer sayısı,
     en büyük anahtarın payı ve 8 bölüme hash'lenince en dolu ÷ ortalama.
  2. Önce/sonra: düz groupBy(ip) ile tuzlanmış iki aşamalı toplulaştırma.
  3. Ham satırlar anahtara göre yeniden bölümlenince denge ve süre.
  4. Tekrar gönderilen olaylar: sayım ve olay kimliğiyle idempotent tekilleştirme.

Hesaplar ham IP ile yapılır; ekrana yazılan her IP /24 olarak maskelenir.

Örnek:
  docker compose exec spark spark-submit is/bolumleme_olcum.py
  docker compose exec spark spark-submit is/bolumleme_olcum.py --olcum-kaydet
"""
import argparse
import csv
import json
import math
import sys
import time
import urllib.request
from datetime import date

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/araclar")
from kvkk_ve_kalite import (
    ZORUNLU_ALANLAR,
    spark_kvkk_maskele,
    spark_log_semasi,
    spark_temiz_kosul,
)

HAM = "s3a://ham/log/"
CSV_YOLU = "/kit/kanit/olcumler.csv"
LOG_ADI = "kanit/bolumleme-olcum.log"
BOLUM = 8
TUR = 3
TEKRAR_BOLUM = 64  # 4. adım süre ölçmez; 1 GB driver belleğine sığması için
ALANLAR = list(ZORUNLU_ALANLAR)


def ham_oku(spark):
    """toplu_is.py ile aynı okuma yolu; her çağrıda S3'ten yeniden okunur."""
    return (
        spark.read.schema(spark_log_semasi())
        .json(HAM)
        .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
    )


def gecerli_oku(spark):
    return ham_oku(spark).filter(spark_temiz_kosul())


def tuz_sutunu(n):
    """Deterministik tuz: aynı olay (tekrarı dahil) her zaman aynı parçaya düşer."""
    return F.pmod(F.xxhash64(*ALANLAR), F.lit(n)).cast("int")


def oran(bolum_satirlari):
    """En dolu ÷ ortalama; boş bölümler ortalamaya dahildir."""
    return max(bolum_satirlari) / (sum(bolum_satirlari) / len(bolum_satirlari))


def bolum_dagilimi(sayimlar, anahtar):
    """(anahtar, count) tablosunu pmod(hash(anahtar), 8) ile bölümlere dağıtır."""
    satirlar = (
        sayimlar.groupBy(F.pmod(F.hash(*anahtar), F.lit(BOLUM)).alias("bolum"))
        .agg(F.sum("count").alias("n"))
        .collect()
    )
    dagilim = [0] * BOLUM
    for s in satirlar:
        dagilim[s["bolum"]] = s["n"]
    return dagilim


def aday_incele(df, ad, anahtar, toplam):
    sayimlar = df.groupBy(*anahtar).count().cache()
    farkli = sayimlar.count()
    ilk5 = sayimlar.orderBy(F.desc("count"), *anahtar).limit(5)
    if "ip" in anahtar:
        ilk5 = spark_kvkk_maskele(ilk5).orderBy(F.desc("count"))
    ilk5 = ilk5.collect()
    dagilim = bolum_dagilimi(sayimlar, anahtar)
    sayimlar.unpersist()
    assert sum(dagilim) == toplam, f"{ad}: bölüm toplamı {sum(dagilim)} != {toplam}"

    en_buyuk_yuzde = 100.0 * ilk5[0]["count"] / toplam
    sonuc = oran(dagilim)
    print(f"\n--- aday: {ad}")
    print(f"farklı değer sayısı: {farkli}")
    print(f"en büyük anahtarın payı: %{en_buyuk_yuzde:.3f}")
    print("ilk 5 anahtar (anahtar | satır | pay):")
    for i, s in enumerate(ilk5, 1):
        parcalar = s.asDict()
        n = parcalar.pop("count")
        metin = ", ".join(f"{k}={v}" for k, v in sorted(parcalar.items()))
        print(f"  {i}. {metin} | {n} | %{100.0 * n / toplam:.3f}")
    print(f"bölüm satırları (0..{BOLUM - 1}): {dagilim}")
    print(f"en dolu ÷ ortalama: {sonuc:.3f}")
    return {"ad": ad, "farkli": farkli, "en_buyuk_yuzde": en_buyuk_yuzde, "oran": sonuc}


# ─────────────────────────────────────────────────────────── önce / sonra
def _olcu():
    return [
        F.count(F.lit(1)).alias("n"),
        F.sum(F.col("sure_ms").cast("decimal(18,1)")).alias("toplam"),
    ]


def _birlestir(kismi):
    return kismi.groupBy("ip").agg(F.sum("n").alias("n"), F.sum("toplam").alias("toplam"))


def _bitir(df):
    return df.select("ip", "n", (F.col("toplam").cast("double") / F.col("n")).alias("ort_sure_ms"))


def sorgu_duz(spark, n_tuz):
    return _bitir(gecerli_oku(spark).groupBy("ip").agg(*_olcu()))


def sorgu_tuzlu(spark, n_tuz):
    df = gecerli_oku(spark).withColumn("salt", tuz_sutunu(n_tuz))
    return _bitir(_birlestir(df.groupBy("ip", "salt").agg(*_olcu())))


def sorgu_duz_bolumlu(spark, n_tuz):
    df = gecerli_oku(spark).repartition(BOLUM, "ip")
    return _bitir(df.groupBy("ip").agg(*_olcu()))


def sorgu_tuzlu_bolumlu(spark, n_tuz):
    df = gecerli_oku(spark).withColumn("salt", tuz_sutunu(n_tuz)).repartition(BOLUM, "ip", "salt")
    return _bitir(_birlestir(df.groupBy("ip", "salt").agg(*_olcu())))


def en_uzun_gorev(spark, grup):
    """İş grubunda en çok shuffle okuyan aşamanın (en uzun, ortanca) görev süresi, saniye."""
    sc = spark.sparkContext
    taban = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"

    def getir(yol):
        with urllib.request.urlopen(taban + yol, timeout=20) as y:
            return json.loads(y.read().decode("utf-8"))

    time.sleep(2)  # durum deposu eşzamansız güncellenir
    izleyici = sc.statusTracker()
    asamalar = set()
    for is_no in izleyici.getJobIdsForGroup(grup):
        bilgi = izleyici.getJobInfo(is_no)
        if bilgi:
            asamalar.update(bilgi.stageIds)
    hepsi = [a for a in getir("/stages") if a["stageId"] in asamalar and a["status"] == "COMPLETE"]
    hedef = max(hepsi, key=lambda a: a["shuffleReadBytes"])
    ozet = getir(f"/stages/{hedef['stageId']}/{hedef['attemptId']}/taskSummary?quantiles=0.5,1.0")
    ortanca, en_uzun = ozet["executorRunTime"]
    return en_uzun / 1000.0, ortanca / 1000.0


def sureleri_olc(spark, ciftler, n_tuz, gorev_olc):
    """Her turda iki sorguyu sırayı değiştirerek koşar; sonuçların eşitliğini denetler."""
    adlar = [ad for ad, _ in ciftler]
    sorgular = dict(ciftler)
    for ad in adlar:  # ısınma turu, sayılmaz
        sorgular[ad](spark, n_tuz).collect()
    sureler = {ad: [] for ad in adlar}
    gorevler = {ad: [] for ad in adlar}
    sonuclar = {}
    for tur in range(1, TUR + 1):
        sira = adlar if tur % 2 else list(reversed(adlar))
        for ad in sira:
            grup = f"{ad}-{tur}"
            spark.sparkContext.setJobGroup(grup, grup)
            t0 = time.time()
            satirlar = sorgular[ad](spark, n_tuz).collect()
            sure = time.time() - t0
            sureler[ad].append(sure)
            sonuclar[ad] = sorted(tuple(s) for s in satirlar)
            ek = ""
            if gorev_olc:
                en_uzun, ortanca = en_uzun_gorev(spark, grup)
                gorevler[ad].append(en_uzun)
                ek = f" | en uzun görev {en_uzun:.3f} s, ortanca görev {ortanca:.3f} s"
            print(f"  tur {tur} {ad}: {sure:.3f} s ({len(satirlar)} grup){ek}")
        assert sonuclar[adlar[0]] == sonuclar[adlar[1]], f"tur {tur}: iki sorgunun sonucu farklı"
    print(f"  sonuç eşitliği ({adlar[0]} = {adlar[1]}): geçti")
    for ad in adlar:
        print(f"  ortalama {ad}: {sum(sureler[ad]) / TUR:.3f} s")
        if gorev_olc:
            print(f"  ortalama en uzun görev {ad}: {sum(gorevler[ad]) / TUR:.3f} s")
    return sureler, gorevler


def repartition_dengesi(df, anahtar):
    satirlar = (
        df.repartition(BOLUM, *anahtar)
        .groupBy(F.spark_partition_id().alias("bolum"))
        .count()
        .collect()
    )
    dagilim = [0] * BOLUM
    for s in satirlar:
        dagilim[s["bolum"]] = s["count"]
    return dagilim


# ─────────────────────────────────────────────────────────── tekrar
def tekrar_incele(spark):
    spark.conf.set("spark.sql.shuffle.partitions", str(TEKRAR_BOLUM))
    print(f"bu adımda shuffle.partitions={TEKRAR_BOLUM}, önbellek DISK_ONLY")
    toplam = ham_oku(spark).count()
    gecerli = gecerli_oku(spark).withColumn(
        "olay_kimligi",
        F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in ALANLAR]), 256),
    ).select("olay_kimligi", *ALANLAR).persist(StorageLevel.DISK_ONLY)
    n_gecerli = gecerli.count()
    tekil = gecerli.dropDuplicates(ALANLAR).select("olay_kimligi", "yol").persist(StorageLevel.DISK_ONLY)
    n_tekil = tekil.count()
    n_kimlik = gecerli.select("olay_kimligi").distinct().count()
    kirli, tekrar = toplam - n_gecerli, n_gecerli - n_tekil

    print(f"toplam satır: {toplam}")
    print(f"kirli satır: {kirli}")
    print(f"geçerli satır: {n_gecerli}")
    print(f"geçerli satırlarda tam satır tekrarı: {tekrar}")
    print(f"tekil geçerli olay: {n_tekil}")
    assert n_kimlik == n_tekil, f"kimlik {n_kimlik} != tekil {n_tekil}"
    print(f"farklı olay_kimligi sayısı = tekil satır sayısı ({n_kimlik}): geçti")

    tekrarli_yol = gecerli.groupBy("yol").agg(F.count(F.lit(1)).alias("tekrarli"))
    tekil_yol = tekil.groupBy("yol").agg(F.count(F.lit(1)).alias("tekil"))
    fark = (
        tekrarli_yol.join(tekil_yol, "yol")
        .withColumn("fark", F.col("tekrarli") - F.col("tekil"))
        .orderBy(F.desc("fark"), "yol")
        .limit(5)
        .collect()
    )
    print("farkı en büyük 5 yol (yol | tekrarlı sayım | tekil sayım | fark):")
    for s in fark:
        print(f"  {s['yol']} | {s['tekrarli']} | {s['tekil']} | {s['fark']}")

    # Bütün veri ikinci kez teslim edilmiş gibi: kimlikle tekilleştirme sonucu değiştirmemeli
    teslim = gecerli.select("olay_kimligi", "yol")
    iki_kez = teslim.unionByName(teslim).dropDuplicates(["olay_kimligi"]).persist(StorageLevel.DISK_ONLY)
    n_iki_kez = iki_kez.count()
    yol_ilk = sorted(tuple(s) for s in tekil.groupBy("yol").count().collect())
    yol_iki = sorted(tuple(s) for s in iki_kez.groupBy("yol").count().collect())
    print(f"iki kez teslim: girdi {2 * n_gecerli} satır → dropDuplicates(olay_kimligi) {n_iki_kez}")
    assert n_iki_kez == n_tekil, "iki kez teslimde olay sayısı değişti"
    assert yol_iki == yol_ilk, "iki kez teslimde yol toplamları değişti"
    print(f"olay sayısı ve {len(yol_ilk)} yolun toplamı ilk hâliyle aynı: geçti")

    spark.catalog.clearCache()
    return {"toplam": toplam, "kirli": kirli, "gecerli": n_gecerli, "tekrar": tekrar, "tekil": n_tekil}


# ─────────────────────────────────────────────────────────── kayıt
def olcum_satirlari_ekle(satirlar):
    with open(CSV_YOLU, "rb") as f:
        sonu_tam = f.read().endswith(b"\n")
    with open(CSV_YOLU, "a", newline="", encoding="utf-8") as f:
        if not sonu_tam:
            f.write("\n")
        csv.writer(f, lineterminator="\n").writerows(satirlar)


def tek_deger(deney, parametre, deger, birim, not_):
    return ["Z3", deney, parametre, deger, "", "", deger, birim, date.today().isoformat(),
            f"Kisi2; {not_}; kaynak {LOG_ADI}"]


def uc_tur(deney, parametre, degerler, birim, not_):
    y = [round(v, 3) for v in degerler]
    return ["Z3", deney, parametre, y[0], y[1], y[2], round(sum(degerler) / TUR, 3), birim,
            date.today().isoformat(), f"Kisi2; {not_}; kaynak {LOG_ADI}"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--olcum-kaydet", action="store_true")
    a = ap.parse_args()

    spark = (
        SparkSession.builder.appName("z3-bolumleme-olcum")
        .config("spark.sql.shuffle.partitions", str(BOLUM))
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"\n=== Z3 bölümleme ölçümü · {date.today().isoformat()} · olcum_kaydet={a.olcum_kaydet}")
    print(f"ayarlar: master={spark.sparkContext.master} "
          f"defaultParallelism={spark.sparkContext.defaultParallelism} "
          f"shuffle.partitions={spark.conf.get('spark.sql.shuffle.partitions')} "
          f"adaptive={spark.conf.get('spark.sql.adaptive.enabled')} "
          f"driver.memory={spark.conf.get('spark.driver.memory', '?')}")
    print(f"girdi: {HAM}")

    # ── 1. Aday anahtarlar ───────────────────────────────────────────────
    print("\n=== 1) Aday bölüm anahtarları (geçerli satırlar, tekrarlar dahil)")
    df = gecerli_oku(spark).withColumn("tarih", F.to_date("olay_zamani")).persist()
    toplam = df.count()
    gunler = df.select(F.min("tarih"), F.max("tarih")).first()
    print(f"geçerli satır: {toplam} · UTC gün aralığı: {gunler[0]} .. {gunler[1]}")

    adaylar = [aday_incele(df, ad, anahtar, toplam) for ad, anahtar in
               (("ip", ["ip"]), ("yol", ["yol"]), ("tarih", ["tarih"]), ("ip+yol", ["ip", "yol"]))]

    p = adaylar[0]["en_buyuk_yuzde"] / 100.0
    n_tuz = max(2, math.ceil(p * BOLUM * 4))
    print(f"\ntuz sayısı kuralı: her parça ortalama bölüm yükünün en fazla 1/4'ü olsun → "
          f"N = max(2, ceil(p*{BOLUM}*4)), p = {p:.5f} → N = {n_tuz}")
    print("salt = pmod(xxhash64(" + ", ".join(ALANLAR) + "), N)")

    adaylar.append(aday_incele(df.withColumn("salt", tuz_sutunu(n_tuz)),
                               f"ip+salt(N={n_tuz})", ["ip", "salt"], toplam))

    print("\ntuz sayısına duyarlılık (ip+salt, en dolu ÷ ortalama):")
    duyarlilik = []
    for n in (n_tuz, 2 * n_tuz, 4 * n_tuz):
        sayimlar = df.withColumn("salt", tuz_sutunu(n)).groupBy("ip", "salt").count()
        r = oran(bolum_dagilimi(sayimlar, ["ip", "salt"]))
        duyarlilik.append((n, r))
        print(f"  N={n}: {r:.3f}")
    print("not: bölüm numarası Spark hash'i (murmur3) ile bulundu; Kafka'nın varsayılan "
          "bölümleyicisi (murmur2) farklı dağıtır.")
    spark.catalog.clearCache()

    # ── 2. Önce / sonra ──────────────────────────────────────────────────
    print(f"\n=== 2) groupBy(ip) süresi: düz (a) ve tuzlanmış iki aşamalı (b), N={n_tuz}")
    print("önbellek yok; her koşu S3'ten okur; 1 ısınma turu sayılmaz; sıra turdan tura değişir")
    print("\nfiziksel plan (a):")
    sorgu_duz(spark, n_tuz).explain(mode="formatted")
    sureler_ab, _ = sureleri_olc(
        spark, [("a_duz", sorgu_duz), ("b_tuzlu", sorgu_tuzlu)], n_tuz, gorev_olc=False)

    # ── 3. Ham satırların yeniden bölümlenmesi ───────────────────────────
    print(f"\n=== 3) Ham satırlar anahtara göre {BOLUM} bölüme dağıtılınca denge")
    df = gecerli_oku(spark).withColumn("salt", tuz_sutunu(n_tuz)).persist()
    denge = {}
    for ad, anahtar in (("duz_ip", ["ip"]), ("tuzlu_ip_salt", ["ip", "salt"])):
        dagilim = repartition_dengesi(df, anahtar)
        denge[ad] = oran(dagilim)
        print(f"{ad}: {dagilim} → en dolu ÷ ortalama {denge[ad]:.3f}")
    assert abs(denge["duz_ip"] - adaylar[0]["oran"]) < 1e-9
    assert abs(denge["tuzlu_ip_salt"] - adaylar[-1]["oran"]) < 1e-9
    print("repartition oranı = pmod(hash) oranı: geçti")
    spark.catalog.clearCache()

    print("\nham satır shuffle edilip toplulaştırma: (a') repartition(ip), (b') repartition(ip, salt)")
    print("görev süresi: en çok shuffle okuyan aşamanın executorRunTime özeti (Spark REST API)")
    sureler_rp, gorevler_rp = sureleri_olc(
        spark, [("a2_duz", sorgu_duz_bolumlu), ("b2_tuzlu", sorgu_tuzlu_bolumlu)], n_tuz, gorev_olc=True)

    # ── 4. Tekrar / idempotentlik ────────────────────────────────────────
    print("\n=== 4) Tekrar gönderilen olaylar ve idempotent tekilleştirme")
    t = tekrar_incele(spark)
    assert t["gecerli"] == toplam
    print("sınır: bu toplu bir benzetimdir; sink'e idempotent yazma ayrıca denenecek.")

    # ── CSV ──────────────────────────────────────────────────────────────
    satirlar = []
    for x in adaylar:
        satirlar.append(tek_deger(
            "anahtar_en_dolu_bolum_orani", x["ad"], round(x["oran"], 3), "oran",
            f"en dolu/ortalama {BOLUM} bolum; farkli {x['farkli']}; en buyuk anahtar %{x['en_buyuk_yuzde']:.3f}"))
    satirlar.append(tek_deger("en_yogun_ip_payi", "ip", round(100 * p, 3), "%", "gecerli satirlar icinde"))
    for n, r in duyarlilik[1:]:
        satirlar.append(tek_deger("tuz_sayisi_duyarlilik", f"ip+salt(N={n})", round(r, 3), "oran",
                                  f"en dolu/ortalama {BOLUM} bolum"))
    satirlar.append(uc_tur("groupby_ip_sure", "duz_once", sureler_ab["a_duz"], "s",
                           "groupBy(ip) count+ort sure_ms; S3 JSON okuma dahil"))
    satirlar.append(uc_tur("groupby_ip_sure", f"tuzlu_sonra(N={n_tuz})", sureler_ab["b_tuzlu"], "s",
                           "iki asamali toplulastirma; S3 JSON okuma dahil"))
    satirlar.append(tek_deger("repartition_bolum_orani", "duz_once", round(denge["duz_ip"], 3), "oran",
                              "ham satir; repartition(8,ip)"))
    satirlar.append(tek_deger("repartition_bolum_orani", f"tuzlu_sonra(N={n_tuz})",
                              round(denge["tuzlu_ip_salt"], 3), "oran", "ham satir; repartition(8,ip,salt)"))
    satirlar.append(uc_tur("repartition_toplulastirma_sure", "duz_once", sureler_rp["a2_duz"], "s",
                           "ham satir shuffle; S3 JSON okuma dahil"))
    satirlar.append(uc_tur("repartition_toplulastirma_sure", f"tuzlu_sonra(N={n_tuz})",
                           sureler_rp["b2_tuzlu"], "s", "ham satir shuffle; S3 JSON okuma dahil"))
    satirlar.append(uc_tur("repartition_en_uzun_gorev", "duz_once", gorevler_rp["a2_duz"], "s",
                           "en cok shuffle okuyan asama; executorRunTime"))
    satirlar.append(uc_tur("repartition_en_uzun_gorev", f"tuzlu_sonra(N={n_tuz})",
                           gorevler_rp["b2_tuzlu"], "s", "en cok shuffle okuyan asama; executorRunTime"))
    for ad, birim_notu in (("toplam", "ham satir"), ("kirli", "temizlik kuralindan gecmeyen"),
                           ("gecerli", "tekrarlar dahil"), ("tekrar", "gecerli satirlarda tam satir tekrari"),
                           ("tekil", "tekillestirme sonrasi; iki kez teslimde degismedi")):
        satirlar.append(tek_deger("tekrar_idempotentlik", ad, t[ad], "satir", birim_notu))

    if a.olcum_kaydet:
        olcum_satirlari_ekle(satirlar)
        print(f"\n✓ {len(satirlar)} Z3 ölçüm satırı kanit/olcumler.csv dosyasına eklendi.")
    else:
        print(f"\n(--olcum-kaydet verilmedi; {len(satirlar)} satır CSV'ye yazılmadı)")
    spark.stop()


if __name__ == "__main__":
    main()
