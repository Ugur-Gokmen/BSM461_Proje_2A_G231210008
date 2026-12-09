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
    """Aktif SparkSession içinden tamamlanan aşamaların toplam shuffleWriteBytes değerini okur."""
    try:
        store = spark._jsparkSession.sharedState().statusStore()
        stages = store.stageList(None)
        toplam = 0
        it = stages.iterator()
        while it.hasNext():
            st = it.next()
            if str(st.status()) == "COMPLETE":
                toplam += int(st.shuffleWriteBytes())
        return toplam
    except Exception:
        pass

    app_id = spark.sparkContext.applicationId
    url = f"http://localhost:4040/api/v1/applications/{app_id}/stages"
    for deneme in range(3):
        try:
            time.sleep(0.5)
            with urllib.request.urlopen(url, timeout=30) as resp:
                stages = json.loads(resp.read().decode("utf-8"))
            return sum(s.get("shuffleWriteBytes", 0) for s in stages if s.get("status") == "COMPLETE")
        except Exception as e:
            if deneme == 2:
                print(f"[WARN] REST API shuffle okuma hatasi: {e}")
    return -1


def calistir_strateji(spark, pq_df, boyut_df, ad, broadcast_kullan):
    """Tek stratejiyi 1 ısınma turu + 3 ölçüm turuyla koşturur."""
    threshold = str(10 * 1024 * 1024) if broadcast_kullan else "-1"
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", threshold)

    # Her strateji için ayrı ısınma turu (soğuk başlangıç / sıra etkisini azaltır)
    sorgu_kur(pq_df, boyut_df, broadcast_kullan=broadcast_kullan).collect()

    shuf_bas = toplam_shuffle_bayt(spark)
    turlar = []
    for _ in range(3):
        t0 = time.time()
        sorgu_kur(pq_df, boyut_df, broadcast_kullan=broadcast_kullan).collect()
        turlar.append(round(time.time() - t0, 4))
    shuf_son = toplam_shuffle_bayt(spark)
    shuffle_mb = round((shuf_son - shuf_bas) / (1024 * 1024), 3) if shuf_bas >= 0 and shuf_son >= 0 else -1
    ort = round(sum(turlar) / 3, 4)
    print(f"[{ad}] turlar={turlar} ort={ort} s | 3-tur toplam shuffle={shuffle_mb} MB")
    return turlar, ort, shuffle_mb


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--olcum-kaydet", action="store_true")
    ap.add_argument("--ters-sira", action="store_true", help="Önce Broadcast, sonra SortMerge çalıştırır")
    a = ap.parse_args()

    spark = SparkSession.builder.appName("z5-join-benchmark").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    PARQUET = "s3a://islenmis/log_parquet/"
    BOYUT = "s3a://ham/boyut/log/ip_bilgisi.csv"

    pq_df = spark.read.parquet(PARQUET)
    boyut_df = spark.read.schema(spark_boyut_semasi()).option("header", True).csv(BOYUT).dropDuplicates(["ip"])

    # S3A dosya listeleme, JVM JIT ve Parquet metadata ısınması (ölçüm öncesi)
    boyut_df.count()
    pq_df.filter(F.col("durum") >= 400).count()

    # SortMergeJoin explain çıktısını kanit/explain-2-sortmerge.txt olarak güncelle
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    sm_sorgu = sorgu_kur(pq_df, boyut_df, broadcast_kullan=False)
    sm_plan = sm_sorgu._jdf.queryExecution().explainString(
        spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
    )
    os.makedirs("kanit", exist_ok=True)
    with open("kanit/explain-2-sortmerge.txt", "w", encoding="utf-8") as f:
        f.write(sm_plan)

    bugun = date.today().isoformat()
    csv_satir = []

    if a.ters_sira:
        bh_turlar, bh_ort, bh_shuffle_mb = calistir_strateji(spark, pq_df, boyut_df, "BroadcastHashJoin (1. sıra)", True)
        sm_turlar, sm_ort, sm_shuffle_mb = calistir_strateji(spark, pq_df, boyut_df, "SortMergeJoin (2. sıra)", False)
        etiket = "ters_sira_once_broadcast"
    else:
        sm_turlar, sm_ort, sm_shuffle_mb = calistir_strateji(spark, pq_df, boyut_df, "SortMergeJoin", False)
        bh_turlar, bh_ort, bh_shuffle_mb = calistir_strateji(spark, pq_df, boyut_df, "BroadcastHashJoin", True)
        etiket = "isinmali"

    csv_satir.append(["Z5", "join_stratejisi_sure", "SortMergeJoin_once", sm_turlar[0], sm_turlar[1], sm_turlar[2], sm_ort, "s", bugun, f"{etiket}; 3 tur toplam shuffle {sm_shuffle_mb} MB"])
    csv_satir.append(["Z5", "join_stratejisi_sure", "BroadcastHashJoin_sonra", bh_turlar[0], bh_turlar[1], bh_turlar[2], bh_ort, "s", bugun, f"{etiket}; 3 tur toplam shuffle {bh_shuffle_mb} MB"])
    if sm_shuffle_mb >= 0:
        csv_satir.append(["Z5", "join_stratejisi_shuffle", "SortMergeJoin_once", round(sm_shuffle_mb / 3, 3), "", "", round(sm_shuffle_mb / 3, 3), "MB", bugun, f"{etiket}; tur basina ortalama shuffle"])
    if bh_shuffle_mb >= 0:
        csv_satir.append(["Z5", "join_stratejisi_shuffle", "BroadcastHashJoin_sonra", round(bh_shuffle_mb / 3, 3), "", "", round(bh_shuffle_mb / 3, 3), "MB", bugun, f"{etiket}; tur basina ortalama shuffle"])

    if a.olcum_kaydet:
        with open("kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows(csv_satir)
        print(f"✓ {len(csv_satir)} Z5 ölçüm satırı kanit/olcumler.csv dosyasına eklendi.")

    spark.stop()


if __name__ == "__main__":
    main()
