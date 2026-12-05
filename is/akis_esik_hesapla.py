# -*- coding: utf-8 -*-
"""S1 (5xx alarmı) için eşik hesabı: 14 günlük S3 verisinde yol bazlı 5 dk 5xx oranı dağılımı.

Senaryo kartında 5xx eşiği yok (kanit/senaryo.txt). Veri üreticisi her gün bir saatte büyük bir
hata patlaması ürettiği için "normal gün" yoktur; bu yüzden eşik, her günün OLAY SAATİ çıkarıldıktan
sonra kalan (yol, 5 dk pencere) oranlarının p99'udur. Olay saati de veriden bulunur: her UTC gününde
tüm yollar üzerinden 5xx oranı en yüksek saat.

Okuma, temizleme ve tekilleştirme akış işiyle (akis_iskelet.py) aynıdır. Salt okur.

Çalıştırma:
  docker compose exec spark spark-submit is/akis_esik_hesapla.py
"""
import argparse
import sys

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F

sys.path.insert(0, "/kit/araclar")
from kvkk_ve_kalite import ZORUNLU_ALANLAR, spark_log_semasi, spark_temiz_kosul

HAM = "s3a://ham/log/"
YUZDELIKLER = [0.5, 0.9, 0.95, 0.99, 0.995, 0.999, 1.0]
MIN_ISTEKLER = [10, 30, 100]


def dagilim(df, etiket, esik=None):
    """oran sütununun kesin yüzdelikleri (percentile, yaklaşık değil)."""
    s = df.agg(
        F.count("*").alias("n"),
        F.expr(f"percentile(oran, array({','.join(map(str, YUZDELIKLER))}))").alias("p"),
        F.sum((F.col("oran") > F.lit(esik if esik is not None else 2.0)).cast("long")).alias("asan"),
    ).first()
    if not s["n"]:
        print(f"{etiket}: pencere yok")
        return None
    degerler = " ".join(
        f"{'max' if q == 1.0 else 'p' + format(q * 100, 'g')}={v:.6f}" for q, v in zip(YUZDELIKLER, s["p"])
    )
    ek = "" if esik is None else f" | eşiği aşan {s['asan']} (%{100 * s['asan'] / s['n']:.3f})"
    print(f"{etiket}: n={s['n']} {degerler}{ek}")
    return s["p"][YUZDELIKLER.index(0.99)]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--min-istek", type=int, default=30, help="eşik bu istek sayısının altındaki pencereleri saymaz")
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("akis-esik-hesapla")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    gecerli = (spark.read.schema(spark_log_semasi()).json(HAM)
               .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
               .filter(spark_temiz_kosul()))
    tekil = (gecerli
             .withColumn("olay_kimligi",
                         F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in ZORUNLU_ALANLAR]), 256))
             .select("olay_kimligi", "olay_zamani", "yol", "durum")
             .dropDuplicates(["olay_kimligi"])
             .select("olay_zamani", "yol", (F.col("durum") >= 500).cast("int").alias("h5"))
             .persist(StorageLevel.DISK_ONLY))

    ozet = tekil.agg(F.count("*").alias("n"), F.sum("h5").alias("h"),
                     F.min("olay_zamani").alias("bas"), F.max("olay_zamani").alias("son")).first()
    print(f"kaynak: {HAM} | tekil geçerli olay: {ozet['n']} | 5xx: {ozet['h']} "
          f"(%{100 * ozet['h'] / ozet['n']:.3f}) | aralık (UTC): {ozet['bas']} .. {ozet['son']}")

    # ── olay saati: her UTC gününde 5xx oranı en yüksek saat ─────────────────
    # Gün sınırı UTC'dir: toplu veri UTC günlerine göre üretilir. TR gününe göre gruplayınca
    # TR 00–02 saatleri komşu güne kayıyor, bir güne iki patlama düşerken diğeri boş kalıyor.
    saatlik = (tekil.groupBy(F.date_trunc("hour", "olay_zamani").alias("olay_bas"))
               .agg(F.count("*").alias("istek"), F.sum("h5").alias("h5"))
               .withColumn("gun", F.to_date("olay_bas"))
               .withColumn("oran", F.col("h5") / F.col("istek")))
    pencere = Window.partitionBy("gun").orderBy(F.desc("oran"), "olay_bas")
    sirali = (saatlik.filter(F.col("istek") >= 300)
              .withColumn("sira", F.row_number().over(pencere))
              .filter(F.col("sira") <= 2).orderBy("gun", "sira").collect())
    olay_saatleri = []
    print("\n── olay saati (UTC günü başına en yüksek 5xx oranlı saat; yanında ikinci saat) ──")
    ikinci = {s["gun"]: s for s in sirali if s["sira"] == 2}
    for s in [x for x in sirali if x["sira"] == 1]:
        olay_saatleri.append(s["olay_bas"])
        i = ikinci[s["gun"]]
        print(f"{s['gun']} UTC {s['olay_bas']:%H}:00 (TR {(s['olay_bas'].hour + 3) % 24:02d}:00)  "
              f"oran={s['oran']:.4f} istek={s['istek']}  | ikinci saat: oran={i['oran']:.4f}")
    olay_df = spark.createDataFrame([(t,) for t in olay_saatleri], ["olay_bas"])

    # ── kayan 5 dk / 1 dk pencereler, yol bazında ────────────────────────────
    pen = (tekil.groupBy(F.window("olay_zamani", "5 minutes", "1 minute").alias("w"), "yol")
           .agg(F.count("*").alias("istek"), F.sum("h5").alias("h5"))
           .select(F.col("w.start").alias("bas"), F.col("w.end").alias("son"), "yol", "istek", "h5")
           .filter((F.col("bas") >= F.lit(ozet["bas"])) & (F.col("son") <= F.lit(ozet["son"])))
           .withColumn("oran", F.col("h5") / F.col("istek")))
    kesisim = ((F.col("bas") < F.expr("olay_bas + INTERVAL 1 HOUR")) & (F.col("son") > F.col("olay_bas")))
    etiketli = (pen.join(F.broadcast(olay_df), kesisim, "left")
                .withColumn("olay", F.col("olay_bas").isNotNull())
                # pencere uzunluğu 5 dk: [bas, son) içinde dakikası 10'un katı olan bir dakika var mı
                .withColumn("x0_iceriyor", F.pmod(10 - F.minute("bas"), F.lit(10)) < 5)
                .drop("olay_bas")
                .persist(StorageLevel.DISK_ONLY))
    print(f"\nyol-pencere satırı: {etiketli.count()} | olay saatiyle kesişen: {etiketli.filter('olay').count()}")

    print("\n── NORMAL pencereler (olay saati hariç), 5xx oranı, farklı min_istek ──")
    esikler = {}
    for m in sorted(set(MIN_ISTEKLER + [a.min_istek])):
        esikler[m] = dagilim(etiketli.filter((~F.col("olay")) & (F.col("istek") >= m)), f"min_istek={m}")
    print("\n── karşılaştırma: olay saati ÇIKARILMADAN (tüm pencereler) ──")
    for m in sorted(set(MIN_ISTEKLER + [a.min_istek])):
        dagilim(etiketli.filter(F.col("istek") >= m), f"min_istek={m}")

    esik = esikler[a.min_istek]
    if esik is None:
        raise SystemExit("eşik hesaplanamadı: min_istek koşulunu sağlayan normal pencere yok")
    esik = round(esik, 6)
    temel = etiketli.filter(F.col("istek") >= a.min_istek)
    normal = temel.filter(~F.col("olay"))

    print(f"\n── histogram: normal pencereler, min_istek={a.min_istek}, 1 puanlık dilimler ──")
    for s in (normal.groupBy(F.floor(F.col("oran") * 100).alias("dilim")).count().orderBy("dilim").collect()):
        print(f"[%{s['dilim']}, %{s['dilim'] + 1}): {s['count']}")

    print(f"\nSECILEN ESIK = {esik} (olay saati hariç p99, min_istek={a.min_istek})")
    print("\n── doğrulama (alarm koşulu: istek >= min_istek ve oran > eşik) ──")
    dagilim(temel.filter("olay"), "olay saati pencereleri", esik)
    dagilim(normal, "normal pencereler", esik)
    yakalanan = (temel.filter(F.col("olay") & (F.col("oran") > esik))
                 .select(F.to_date("bas").alias("gun")).distinct().count())
    print(f"olay saati penceresinde en az bir alarm üreten gün: {yakalanan} / {len(olay_saatleri)}")

    print("\n── küçük patlamalar (her 10 dakikanın ilk dakikası), yalnızca normal pencereler ──")
    dagilim(normal.filter("x0_iceriyor"), ":X0 dakikasını İÇEREN 5 dk pencere", esik)
    dagilim(normal.filter(~F.col("x0_iceriyor")), ":X0 dakikasını içermeyen 5 dk pencere", esik)

    # akışta pencere kapanmadan görülen erken (kısmi) duruma yaklaşık bakış: 1 dk'lık oranlar
    dk = (tekil.groupBy(F.window("olay_zamani", "1 minute").alias("w"), "yol")
          .agg(F.count("*").alias("istek"), F.sum("h5").alias("h5"))
          .select(F.col("w.start").alias("bas"), F.col("w.end").alias("son"), "yol", "istek", "h5")
          .withColumn("oran", F.col("h5") / F.col("istek"))
          .join(F.broadcast(olay_df), kesisim, "left_anti")
          .persist(StorageLevel.DISK_ONLY))
    print("\n1 dakikalık yol oranları (olay saati hariç):")
    for m in sorted(set([10, a.min_istek])):
        for ad, kosul in ((":X0 dakikası", F.minute("bas") % 10 == 0), ("diğer dakikalar", F.minute("bas") % 10 != 0)):
            dagilim(dk.filter(kosul & (F.col("istek") >= m)), f"min_istek={m} {ad}", esik)

    print("\n── pencere başına istek sayısı (yol-pencere), tekil olay ──")
    q = etiketli.agg(F.expr("percentile(istek, array(0.5,0.9,0.99,1.0))").alias("p")).first()["p"]
    print(f"p50={q[0]} p90={q[1]} p99={q[2]} max={q[3]}")
    n_min = temel.count()
    print(f"min_istek={a.min_istek} koşulunu sağlayan yol-pencere: {n_min} | farklı yol: "
          f"{temel.select('yol').distinct().count()} / {etiketli.select('yol').distinct().count()}")
    spark.stop()


if __name__ == "__main__":
    main()
