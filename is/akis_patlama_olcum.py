# -*- coding: utf-8 -*-
"""Büyük 5xx patlamasının akışta yakalanma ölçümü (salt okur): ilk ön alarm süresi, alarm veren yol sayısı,
ön alarmların kesin / geri çekilen dağılımı ve kesinleşme gecikmesi.

  docker compose exec spark spark-submit is/akis_patlama_olcum.py --deney-etiketi buyuk-patlama \
      --patlama-bas 2026-12-09T17:00:00Z --patlama-bit 2026-12-09T17:15:00Z --ilerleme-dosya deney_cikti/buyuk-patlama/ilerleme.jsonl
"""
import argparse
import json
import os
import sys
from datetime import datetime

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from akis_iskelet import yollar  # noqa: E402


def zaman(m):
    return datetime.fromisoformat(m.replace("Z", "+00:00"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--deney-etiketi", required=True)
    ap.add_argument("--patlama-bas", required=True)
    ap.add_argument("--patlama-bit", required=True)
    ap.add_argument("--ilerleme-dosya", required=True)
    a = ap.parse_args()
    bas, bit = zaman(a.patlama_bas), zaman(a.patlama_bit)
    spark = SparkSession.builder.appName("akis_patlama_olcum").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    alarm = spark.read.format("delta").load(yollar(a.deney_etiketi)["alarm"])
    bas_s = a.patlama_bas.replace("T", " ").replace("Z", "")
    bit_s = a.patlama_bit.replace("T", " ").replace("Z", "")
    ic = alarm.filter((F.col("pencere_baslangic") >= F.lit(bas_s).cast("timestamp"))
                      & (F.col("pencere_baslangic") < F.lit(bit_s).cast("timestamp")))
    dis = alarm.filter(F.col("ilk_alarm_zamani").isNotNull()).subtract(
        ic.filter(F.col("ilk_alarm_zamani").isNotNull()))
    print(f"patlama aralığı (UTC): {bas:%H:%M:%S}–{bit:%H:%M:%S} · tablodaki toplam satır: {alarm.count()} · aralıktaki (pencere,yol): {ic.count()}")
    ilk = ic.filter(F.col("ilk_alarm_zamani").isNotNull()).cache()
    n = ilk.count()
    print(f"\n[patlama içi] en az bir kez ön alarm veren (pencere, yol): {n} · farklı yol: {ilk.select('yol').distinct().count()}")
    for d, c in sorted((r["alarm_durumu"], r["count"]) for r in ilk.groupBy("alarm_durumu").count().collect()):
        print(f"  alarm_durumu={d}: {c}")
    print(f"  kesin: {ilk.filter(F.col('alarm_durumu') == 'kesin').count()} · geri çekildi: {ilk.filter(F.col('alarm_durumu') == 'geri_cekildi').count()}"
          f" · hâlâ ön: {ilk.filter(F.col('alarm_durumu') == 'on').count()} · alarm_durumu boş: {ilk.filter(F.col('alarm_durumu').isNull()).count()}")
    print(f"  kesinleşmeden önce ön alarmlı görünen kesin (ilk_alarm_batch < kesinlesme_batch): "
          f"{ilk.filter((F.col('alarm_durumu') == 'kesin') & (F.col('ilk_alarm_batch_id') < F.col('kesinlesme_batch_id'))).count()}"
          f" · aynı yığında doğrudan kesin: {ilk.filter((F.col('alarm_durumu') == 'kesin') & (F.col('ilk_alarm_batch_id') == F.col('kesinlesme_batch_id'))).count()}")
    if n:
        r = ilk.agg(F.min("ilk_alarm_zamani").alias("t"), F.min("ilk_alarm_batch_id").alias("b")).first()
        t = r["t"]
        print(f"\nilk ön alarm: yığın {r['b']} · ilk_alarm_zamani {t:%H:%M:%S.%f} UTC → patlama başlangıcından {(t - bas.replace(tzinfo=None)).total_seconds():.1f} s")
        ilkler = (ilk.filter(F.col("ilk_alarm_batch_id") == r["b"])
                  .select("pencere_baslangic", "yol", "istek", "hata_5xx", F.round("hata_orani", 4).alias("oran")).orderBy("pencere_baslangic", "yol"))
        ilkler.show(20, truncate=False)
        # yığının Delta yazımının bittiği an (ilerleme dosyası)
        with open(a.ilerleme_dosya, encoding="utf-8") as f:
            k = [json.loads(s) for s in f if s.strip()]
        c = [x for x in k if x["tur"] == "cikti" and x["sorgu"] == "akis_alarm" and x["batch"] == r["b"]]
        if c:
            b = zaman(c[0]["bitis"])
            print(f"ilk ön alarm yığınının (yığın {r['b']}) yazımı bitti: {b:%H:%M:%S.%f} UTC → patlama başlangıcından {(b - bas).total_seconds():.1f} s")
        print("\nkesinleşme gecikmesi (kesinlesme_zamani − pencere_bitis, s; yalnızca ön alarm vermiş ve kesinleşmiş satırlar):")
        kes = ilk.filter(F.col("kesinlesme_zamani").isNotNull()).withColumn(
            "gecikme", F.unix_timestamp("kesinlesme_zamani") - F.unix_timestamp("pencere_bitis"))
        g = kes.agg(F.count("*").alias("n"), F.min("gecikme").alias("min"), F.expr("percentile(gecikme, 0.5)").alias("medyan"),
                    F.max("gecikme").alias("max"), F.avg("gecikme").alias("ort")).first()
        print(f"  n={g['n']} min={g['min']} medyan={g['medyan']} max={g['max']} ort={g['ort']}")
        kk = ic.filter(F.col("kesinlesme_zamani").isNotNull()).withColumn(
            "gecikme", F.unix_timestamp("kesinlesme_zamani") - F.unix_timestamp("pencere_bitis"))
        g2 = kk.agg(F.count("*").alias("n"), F.min("gecikme").alias("min"), F.max("gecikme").alias("max"), F.avg("gecikme").alias("ort")).first()
        print(f"  [aralıktaki tüm kesinleşen satırlar] n={g2['n']} min={g2['min']} max={g2['max']} ort={g2['ort']}")
        print(f"  aralıktaki kesinleşmemiş satır: {ic.filter(F.col('kesinlesme_zamani').isNull()).count()}")
        # patlama penceresi başına: kaç yol alarm, ilk ön alarm ve kesinleşme
        print("\npencere başına: alarm veren yol sayısı, kesin, geri çekilen, ilk ön alarm (UTC)")
        (ilk.groupBy("pencere_baslangic").agg(
            F.count("*").alias("alarm_veren_yol"),
            F.sum((F.col("alarm_durumu") == "kesin").cast("int")).alias("kesin"),
            F.sum((F.col("alarm_durumu") == "geri_cekildi").cast("int")).alias("geri"),
            F.date_format(F.min("ilk_alarm_zamani"), "HH:mm:ss").alias("ilk_on_alarm"),
            F.date_format(F.max("kesinlesme_zamani"), "HH:mm:ss").alias("son_kesinlesme"))
         .orderBy("pencere_baslangic").show(30, truncate=False))
    print(f"[patlama dışı] ön alarm vermiş satır: {dis.count()} (kesin: {dis.filter(F.col('alarm_durumu') == 'kesin').count()}, "
          f"geri çekildi: {dis.filter(F.col('alarm_durumu') == 'geri_cekildi').count()})")
    spark.stop()


if __name__ == "__main__":
    main()
