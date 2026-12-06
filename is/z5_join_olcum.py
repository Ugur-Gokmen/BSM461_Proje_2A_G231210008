# -*- coding: utf-8 -*-
"""Z5 Performans Kararı Ölçümü: SortMergeJoin (Önce) vs BroadcastHashJoin (Sonra).

3.000.000 satırlık veriden üretilen s3a://islenmis/log_parquet/ ve
s3a://ham/boyut/log/ip_bilgisi.csv üzerinde aynı sorguyu 3'er kez çalıştırır:
  - SortMergeJoin için explain çıktısını kanit/explain-2-sortmerge.txt olarak kaydeder.
  - Süreleri ve Spark UI REST API'sinden okunan toplam shuffle baytını kanit/olcumler.csv'ye ekler.
"""
import argparse
import csv
import json
import os
import sys
import time
import urllib.request
from datetime import date

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/araclar")
from kvkk_ve_kalite import spark_boyut_semasi


def sorgu_kur(pq_df, boyut_df, broadcast_kullan):
    sag = F.broadcast(boyut_df) if broadcast_kullan else boyut_df
    return (
        pq_df.filter(F.col("durum") >= 400)
        .join(sag, on="ip", how="left")
        .withColumn("ulke", F.coalesce(F.col("ulke"), F.lit("bilinmiyor")))
        .withColumn("kurum_turu", F.coalesce(F.col("kurum_turu"), F.lit("bilinmiyor")))
        .groupBy("yol", "yontem", "ulke", "kurum_turu")
        .agg(
            F.count("*").alias("hata_sayisi"),
            F.round(F.sum("sure_ms"), 1).alias("toplam_sure_ms"),
            F.round(F.avg("sure_ms"), 2).alias("ort_sure_ms"),
        )
        .orderBy(F.desc("hata_sayisi"))
    )


def toplam_shuffle_bayt(spark):
    """Aktif SparkSession REST API'sinden toplam shuffleWriteBytes değerini okur."""
    try:
        app_id = spark.sparkContext.applicationId
        url = f"http://localhost:4040/api/v1/applications/{app_id}/stages"
        with urllib.request.urlopen(url, timeout=3) as resp:
            stages = json.loads(resp.read().decode("utf-8"))
        return sum(s.get("shuffleWriteBytes", 0) for s in stages if s.get("status") == "COMPLETE")
    except Exception:
        return -1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--olcum-kaydet", action="store_true")
    a = ap.parse_args()

    spark = SparkSession.builder.appName("z5-join-benchmark").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    PARQUET = "s3a://islenmis/log_parquet/"
    BOYUT = "s3a://ham/boyut/log/ip_bilgisi.csv"

    pq_df = spark.read.parquet(PARQUET)
    boyut_df = spark.read.schema(spark_boyut_semasi()).option("header", True).csv(BOYUT).dropDuplicates(["ip"])

    # Isınma turu (JVM + S3A önbellek/bağlantı ısınması)
    sorgu_kur(pq_df, boyut_df, True).limit(5).collect()

    bugun = date.today().isoformat()
    csv_satir = []

    # ── 1. ÖNCE: SortMergeJoin (autoBroadcast kapalı) ────────────────────────
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    sm_sorgu = sorgu_kur(pq_df, boyut_df, broadcast_kullan=False)
    sm_plan = sm_sorgu._jdf.queryExecution().explainString(
        spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
    )
    os.makedirs("kanit", exist_ok=True)
    with open("kanit/explain-2-sortmerge.txt", "w", encoding="utf-8") as f:
        f.write(sm_plan)

    shuf_bas = toplam_shuffle_bayt(spark)
    sm_turlar = []
    for _ in range(3):
        t0 = time.time()
        sorgu_kur(pq_df, boyut_df, broadcast_kullan=False).collect()
        sm_turlar.append(round(time.time() - t0, 4))
    shuf_son = toplam_shuffle_bayt(spark)
    sm_shuffle_mb = round((shuf_son - shuf_bas) / (1024 * 1024), 3) if shuf_bas >= 0 and shuf_son >= 0 else -1
    sm_ort = round(sum(sm_turlar) / 3, 4)
    print(f"[SortMergeJoin] turlar={sm_turlar} ort={sm_ort} s | 3-tur toplam shuffle={sm_shuffle_mb} MB")

    # ── 2. SONRA: BroadcastHashJoin ──────────────────────────────────────────
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    shuf_bas2 = toplam_shuffle_bayt(spark)
    bh_turlar = []
    for _ in range(3):
        t0 = time.time()
        sorgu_kur(pq_df, boyut_df, broadcast_kullan=True).collect()
        bh_turlar.append(round(time.time() - t0, 4))
    shuf_son2 = toplam_shuffle_bayt(spark)
    bh_shuffle_mb = round((shuf_son2 - shuf_bas2) / (1024 * 1024), 3) if shuf_bas2 >= 0 and shuf_son2 >= 0 else -1
    bh_ort = round(sum(bh_turlar) / 3, 4)
    print(f"[BroadcastHashJoin] turlar={bh_turlar} ort={bh_ort} s | 3-tur toplam shuffle={bh_shuffle_mb} MB")

    csv_satir.append(["Z5", "join_stratejisi_sure", "SortMergeJoin_once", sm_turlar[0], sm_turlar[1], sm_turlar[2], sm_ort, "s", bugun, f"3 tur toplam shuffle {sm_shuffle_mb} MB"])
    csv_satir.append(["Z5", "join_stratejisi_sure", "BroadcastHashJoin_sonra", bh_turlar[0], bh_turlar[1], bh_turlar[2], bh_ort, "s", bugun, f"3 tur toplam shuffle {bh_shuffle_mb} MB"])
    if sm_shuffle_mb >= 0 and bh_shuffle_mb >= 0:
        csv_satir.append(["Z5", "join_stratejisi_shuffle", "SortMergeJoin_once", round(sm_shuffle_mb / 3, 3), "", "", round(sm_shuffle_mb / 3, 3), "MB", bugun, "tur basina ortalama shuffle"])
        csv_satir.append(["Z5", "join_stratejisi_shuffle", "BroadcastHashJoin_sonra", round(bh_shuffle_mb / 3, 3), "", "", round(bh_shuffle_mb / 3, 3), "MB", bugun, "tur basina ortalama shuffle"])

    if a.olcum_kaydet:
        with open("kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows(csv_satir)
        print(f"✓ {len(csv_satir)} Z5 ölçüm satırı kanit/olcumler.csv dosyasına eklendi.")

    spark.stop()


if __name__ == "__main__":
    main()
