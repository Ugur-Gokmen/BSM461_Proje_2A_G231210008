# -*- coding: utf-8 -*-
"""Akış işi çıktılarını doğrular ve ilerleme dosyasını özetler (salt okur).

  docker compose exec spark spark-submit is/akis_kontrol.py                  # tablolar + son koşu
  docker compose exec spark spark-submit is/akis_kontrol.py --sadece-ilerleme [--kosu <id>]
"""
import argparse
import json
from datetime import datetime, timedelta

from pyspark.sql import SparkSession, Window, functions as F

OLAY_YOLU = "s3a://islenmis/akis/log/"
TABLO_ALARM = "s3a://tablolar/akis_alarm"
TABLO_YOL = "s3a://tablolar/akis_yol_gecikme"
TABLO_YAVAS = "s3a://tablolar/akis_yavas_yol"
ANAHTAR = ["pencere_baslangic", "pencere_bitis", "yol"]


def zaman(metin):
    return datetime.fromisoformat(metin.replace("Z", "+00:00"))


def ilerleme_oku(dosya, kosu):
    with open(dosya, encoding="utf-8") as f:
        kayitlar = [json.loads(s) for s in f if s.strip()]
    kosu = kosu or [k for k in kayitlar if k["tur"] == "parametre"][-1]["kosu_id"]
    return kosu, [k for k in kayitlar if k["kosu_id"] == kosu]


def ilerleme_ozeti(kosu, kayitlar):
    print(f"\n══ ilerleme dosyası · koşu {kosu}")
    p = next(k for k in kayitlar if k["tur"] == "parametre")
    print("parametreler: " + " ".join(f"{a}={p[a]}" for a in
          ("cikti", "watermark_dk", "tetik_sn", "esik", "min_istek", "min_bolum", "max_offset")))
    for sorgu in ("akis_alarm", "akis_yavas_yol", "olaylar"):
        yiginlar = [k for k in kayitlar if k["tur"] == "yigin" and k["sorgu"] == sorgu]
        if not yiginlar:
            continue
        dolu = [y for y in yiginlar if y["girdi"] > 0]
        sureler = [y["sure_ms"]["triggerExecution"] for y in dolu]
        # Uyarı gecikmesi üst sınırı: k-1 yığını başladıktan hemen sonra gelen olay, k yığını bitince görünür.
        # Trafik yokken geçen süre sayılmaz: iki yığın da girdili olmalı.
        sinirlar = []
        for onceki, y in zip(yiginlar, yiginlar[1:]):
            if y["batch"] == onceki["batch"] + 1 and y["girdi"] > 0 and onceki["girdi"] > 0:
                bitis = zaman(y["baslangic"]) + timedelta(milliseconds=y["sure_ms"]["triggerExecution"])
                sinirlar.append((bitis - zaman(onceki["baslangic"])).total_seconds())

        def operator(y, ad, alan):
            return sum((d[alan] or 0) for d in y["durum"] if d["operator"] == ad)

        adlar = sorted({d["operator"] for y in yiginlar for d in y["durum"]})
        print(f"\n-- {sorgu}: {len(yiginlar)} yığın ({len(dolu)} tanesi girdili)")
        if not dolu:
            continue
        print(f"girdi satırı toplamı: {sum(y['girdi'] for y in dolu)} | kirli toplamı: "
              f"{sum(y['gozlem'].get('kalite', {}).get('kirli', 0) for y in dolu)} | tekil toplamı: "
              f"{sum(y['gozlem'].get('tekil', {}).get('n', 0) for y in dolu)} | tekrar olarak düşen: "
              f"{sum(operator(y, 'dedupeWithinWatermark', 'tekrar_dusen') for y in dolu)}")
        print(f"mikro-yığın süresi (triggerExecution, girdili): ortalama {sum(sureler) / len(sureler) / 1000:.2f} s, "
              f"en az {min(sureler) / 1000:.2f} s, en çok {max(sureler) / 1000:.2f} s")
        if sinirlar:
            print(f"gecikme üst sınırı (bitiş_k − başlangıç_k-1): ortalama {sum(sinirlar) / len(sinirlar):.2f} s, "
                  f"en çok {max(sinirlar):.2f} s ({len(sinirlar)} yığın çifti)")
        for ad in adlar:
            print(f"operatör {ad}: en çok durum satırı {max(operator(y, ad, 'satir') for y in yiginlar)}, "
                  f"watermark ile düşen toplam {sum(operator(y, ad, 'watermark_dusen') for y in yiginlar)}, "
                  f"en çok durum belleği {max(operator(y, ad, 'bellek_bayt') for y in yiginlar)} bayt")
        print(f"son watermark: {yiginlar[-1]['watermark']}")
        yazmalar = [k["yazma_ms"] for k in kayitlar if k["tur"] == "cikti" and k["sorgu"] == sorgu and k.get("satir", 1)]
        if yazmalar and sorgu != "olaylar":
            print(f"foreachBatch süresi: ortalama {sum(yazmalar) / len(yazmalar) / 1000:.2f} s, "
                  f"en çok {max(yazmalar) / 1000:.2f} s")


def tablo_kontrol(spark, kayitlar):
    print("\n══ Delta tabloları")
    tablolar = {}
    for ad, yol in (("akis_alarm", TABLO_ALARM), ("akis_yol_gecikme", TABLO_YOL), ("akis_yavas_yol", TABLO_YAVAS)):
        df = spark.read.format("delta").load(yol).cache()
        tablolar[ad] = df
        n = df.count()
        tekrarli = df.groupBy(*ANAHTAR).count().filter("count > 1").count()
        print(f"{ad}: {n} satır · {df.select('pencere_baslangic').distinct().count()} pencere · "
              f"aynı (pencere, yol) için birden çok satır: {tekrarli}")
    alarm, yol_df, yavas = tablolar["akis_alarm"], tablolar["akis_yol_gecikme"], tablolar["akis_yavas_yol"]

    olaylar = spark.read.parquet(OLAY_YOLU).cache()
    print(f"\n══ olay akışı {OLAY_YOLU}")
    print(f"sütunlar: {', '.join(olaylar.columns)}")
    print(f"'ip' sütunu var mı: {'ip' in olaylar.columns} · 'olay_kimligi' var mı: {'olay_kimligi' in olaylar.columns} · "
          f"/24 olmayan ip_maskeli: {olaylar.filter(~F.col('ip_maskeli').rlike(r'[.]0/24$')).count()}")
    print(f"satır: {olaylar.count()}")
    jvm = spark._jvm
    boyutlar = []
    for dosya in spark.read.parquet(OLAY_YOLU).inputFiles():   # önbellekli df boş liste döner
        yol = jvm.org.apache.hadoop.fs.Path(jvm.java.net.URI(dosya))
        boyutlar.append(yol.getFileSystem(spark._jsc.hadoopConfiguration()).getFileStatus(yol).getLen())
    print(f"Parquet dosyası (işlem günlüğündeki): {len(boyutlar)} adet · toplam {sum(boyutlar)} bayt · "
          f"ortalama {sum(boyutlar) / len(boyutlar):.0f} bayt · en küçük {min(boyutlar)} · en büyük {max(boyutlar)}")

    print("\n══ tutarlılık: üç sorgu aynı olayları saydı mı?")
    p5 = olaylar.groupBy(F.window("olay_zamani", "5 minutes").alias("w"), "yol").count() \
        .select(F.col("w.start").alias("pencere_baslangic"), F.col("w.end").alias("pencere_bitis"), "yol",
                F.col("count").alias("n_olay"))

    def fark(df, ad):
        j = p5.join(df.select(*ANAHTAR, "istek"), ANAHTAR, "left")
        print(f"olay Parquet'i vs {ad} (5 dk pencere, yol): {p5.count()} anahtar, uyuşmayan "
              f"{j.filter(F.col('istek').isNull() | (F.col('istek') != F.col('n_olay'))).count()}")

    fark(yol_df, "akis_yol_gecikme")
    fark(alarm, "akis_alarm")
    p = next(k for k in kayitlar if k["tur"] == "parametre")
    sira = Window.partitionBy("pencere_baslangic").orderBy(F.desc("p95_sure_ms"), F.desc("ort_sure_ms"), "yol")
    beklenen = (yol_df.filter(F.col("istek") >= p["min_istek"]).withColumn("sira", F.row_number().over(sira))
                .filter("sira <= 10").select(*ANAHTAR, "sira", "istek"))
    gercek = yavas.select(*ANAHTAR, "sira", "istek")
    print(f"akis_yavas_yol = akis_yol_gecikme'den yeniden hesaplanan ilk 10: "
          f"fazla {gercek.subtract(beklenen).count()}, eksik {beklenen.subtract(gercek).count()} · "
          f"pencere başına en çok satır {yavas.groupBy('pencere_baslangic').count().agg(F.max('count')).first()[0]}")

    print("\n══ S2 örneği: en çok isteği olan 5 dk penceresi (UTC)")
    en_dolu = yavas.groupBy("pencere_baslangic").agg(F.sum("istek").alias("n")).orderBy(F.desc("n")).first()
    (yavas.filter(F.col("pencere_baslangic") == F.lit(en_dolu["pencere_baslangic"])).orderBy("sira")
     .select("pencere_baslangic", "pencere_bitis", "sira", "yol", "istek",
             F.round("ort_sure_ms", 1).alias("ort_ms"), F.round("p95_sure_ms", 1).alias("p95_ms"),
             F.round("ort_bayt", 0).alias("ort_bayt")).show(10, truncate=False))

    print("══ S1 alarmları")
    ilk = alarm.filter(F.col("ilk_alarm_zamani").isNotNull())
    print(f"en az bir kez alarm veren (pencere, yol): {ilk.count()} · son durumda alarm: {ilk.filter('alarm').count()} · "
          f"geçici (sonradan alarm=false): {ilk.filter(~F.col('alarm')).count()} · "
          f"alarm veren farklı yol: {ilk.select('yol').distinct().count()}")
    (alarm.filter("alarm").orderBy(F.desc("istek")).limit(8)
     .select("pencere_baslangic", "pencere_bitis", "yol", "istek", "hata_5xx",
             F.round("hata_orani", 4).alias("oran"), "alarm", "ilk_alarm_zamani").show(8, truncate=False))

    if ilk.count() == 0:
        return
    print("alarm vermiş (pencere, yol) sayısı, pencere ve ilk alarm yığınına göre:")
    (ilk.groupBy("pencere_baslangic", "pencere_bitis").agg(
        F.count("*").alias("alarm_vermis"), F.sum(F.col("alarm").cast("int")).alias("son_durumda_alarm"),
        F.min("ilk_alarm_batch_id").alias("ilk_yigin"), F.max("ilk_alarm_batch_id").alias("son_yigin"))
     .orderBy("pencere_baslangic").show(40, truncate=False))
    print("══ ilk alarm süresi (yalnızca koşu SIRASINDA başlayan :X0 patlama dakikaları)")
    yiginlar = [k for k in kayitlar if k["tur"] == "yigin" and k["sorgu"] == "akis_alarm"]
    ciktilar = {k["batch"]: k for k in kayitlar if k["tur"] == "cikti" and k["sorgu"] == "akis_alarm"}
    girdili = [y for y in yiginlar if y["girdi"] > 0]
    ilk_girdi = zaman(girdili[0]["baslangic"]).replace(tzinfo=None)
    son_girdi = zaman(girdili[-1]["baslangic"]).replace(tzinfo=None)
    x0 = ilk_girdi.replace(second=0, microsecond=0)
    x0 += timedelta(minutes=(10 - x0.minute % 10) % 10 or 10)
    if x0 > son_girdi:
        print("koşu sırasında patlama dakikası yok; doğrudan ölçüm yapılamadı")
    while x0 <= son_girdi:
        an = F.lit(f"{x0:%Y-%m-%d %H:%M:%S}").cast("timestamp")
        icerir = ilk.filter((F.col("pencere_baslangic") <= an) & (F.col("pencere_bitis") > an)
                            & (F.col("ilk_alarm_zamani") >= an)).cache()
        n = icerir.count()
        if n:
            b = icerir.agg(F.min("ilk_alarm_batch_id")).first()[0]
            bitis = zaman(ciktilar[b]["bitis"]).replace(tzinfo=None)
            print(f"{x0:%H:%M:%S} UTC patlaması → ilk alarm yığını {b}, Delta yazımı bitti {bitis:%H:%M:%S.%f} → "
                  f"{(bitis - x0).total_seconds():.1f} s (patlama dakikasının başından; tek koşu)")
            print(f"  bu dakikayı içeren pencerelerde alarm vermiş (pencere, yol): {n} · son durumda hâlâ alarm: "
                  f"{icerir.filter('alarm').count()} · geri çekilen: {icerir.filter(~F.col('alarm')).count()}")
        else:
            print(f"{x0:%H:%M:%S} UTC patlamasını içeren pencerelerde alarm yok")
        x0 += timedelta(minutes=10)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ilerleme-dosya", default="/kit/calisma/akis_ilerleme.jsonl")
    ap.add_argument("--kosu", default=None, help="koşu kimliği (varsayılan: dosyadaki son koşu)")
    ap.add_argument("--sadece-ilerleme", action="store_true")
    a = ap.parse_args()
    kosu, kayitlar = ilerleme_oku(a.ilerleme_dosya, a.kosu)
    if not a.sadece_ilerleme:
        spark = (SparkSession.builder.appName("akis-kontrol")
                 .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        tablo_kontrol(spark, kayitlar)
    ilerleme_ozeti(kosu, kayitlar)


if __name__ == "__main__":
    main()
