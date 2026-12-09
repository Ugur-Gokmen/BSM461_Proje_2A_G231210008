# -*- coding: utf-8 -*-
"""Şablon 1 (Web sunucu log analizi) için PySpark Toplu İş Hattı.

Akış:
  1. Ham JSONL (s3a://ham/log/) verisini açık StructType şemasıyla okur.
  2. Kirli kayıtları ayırıp s3a://islenmis/log_karantina/ altına yazar, tekrarları eler.
  3. Temiz veriyi önce Parquet'e (seçilen kodekle) yazar ve dosya sayısı/boyutunu ölçer.
  4. Parquet + boyut tablosu (ip_bilgisi.csv) üzerinde Broadcast vs SortMerge join
     performansını ölçer ve explain(mode="formatted") planını üretir (Z2, Z5).
  5. KVKK IP maskelemesi (/24) uygulayıp zenginleştirilmiş tabloyu ve 2 toplu analiz
     özetini Delta Lake (s3a://tablolar/) formatında atomik olarak yazar (Z7, Z10).

Örnek çalıştırma:
  docker compose exec spark spark-submit is/toplu_is.py --sablon log
  docker compose exec spark spark-submit is/toplu_is.py --sablon log --join-tipi sortmerge
"""
import argparse
import os
import sys
import time

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/araclar")
from kvkk_ve_kalite import (
    spark_boyut_semasi,
    spark_kvkk_maskele,
    spark_log_semasi,
    spark_temiz_kosul,
)


def s3_dosya_istatistik(spark, yol):
    """Verilen S3A yolu altındaki veri dosyalarının sayısını ve toplam/ortalama MB boyutunu döner."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(yol)
    fs = path.getFileSystem(hconf)
    if not fs.exists(path):
        return 0, 0.0, 0.0

    sayac = 0
    toplam_bayt = 0
    it = fs.listFiles(path, True)
    while it.hasNext():
        st = it.next()
        ad = st.getPath().getName()
        if ad.endswith(".parquet") or ad.endswith(".jsonl"):
            sayac += 1
            toplam_bayt += st.getLen()

    toplam_mb = toplam_bayt / (1024 * 1024)
    ort_mb = toplam_mb / sayac if sayac else 0.0
    return sayac, toplam_mb, ort_mb


def main():
    ap = argparse.ArgumentParser(description="Şablon 1 Spark Toplu İş Hattı")
    ap.add_argument("--sablon", default="log", choices=["log"], help="Bu hat Şablon 1 (log) içindir")
    ap.add_argument("--kodek", default="snappy", choices=["snappy", "zstd", "gzip"])
    ap.add_argument("--join-tipi", default="broadcast", choices=["broadcast", "sortmerge"])
    ap.add_argument("--shuffle-parca", type=int, default=8)
    ap.add_argument("--dosya-birlestir", type=int, default=0, help=">0 ise yazmadan önce coalesce(N) uygular")
    ap.add_argument("--explain-dosya", default=None, help="explain(mode='formatted') çıktısını dosyaya kaydet")
    ap.add_argument("--bekle", action="store_true", help="Spark UI (localhost:4040) görüntüsü için sonunda bekler")
    a = ap.parse_args()

    spark = (
        SparkSession.builder.appName(f"toplu-{a.sablon}-{a.join_tipi}-{a.kodek}")
        .config("spark.sql.shuffle.partitions", str(a.shuffle_parca))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    if a.join_tipi == "sortmerge":
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

    HAM = "s3a://ham/log/"
    BOYUT = "s3a://ham/boyut/log/ip_bilgisi.csv"
    PARQUET_TEMIZ = "s3a://islenmis/log_parquet/"
    KARANTINA = "s3a://islenmis/log_karantina/"
    TABLO_DETAY = "s3a://tablolar/log"
    TABLO_SAATLIK = "s3a://tablolar/log_ozet_saatlik"
    TABLO_HATA_YOL = "s3a://tablolar/log_ozet_hata_yol"

    # ── 1. Ham veriyi açık şemayla oku ───────────────────────────────────────
    t0 = time.time()
    ham = (
        spark.read.schema(spark_log_semasi())
        .json(HAM)
        .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
        .withColumn("tarih", F.to_date("olay_zamani"))
    )
    ham_sayisi = ham.count()
    print(f"[1] Ham satır: {ham_sayisi:,} ({time.time() - t0:.2f} s)")

    # ── 2. Veri kalitesi, karantina ve tekilleştirme (Z10) ───────────────────
    gecerli_kosul = spark_temiz_kosul()
    gecerli_df = ham.filter(gecerli_kosul)
    kirli_df = spark_kvkk_maskele(ham.filter(~gecerli_kosul), ip_sutun="ip", tut_orijinal=False)

    gecerli_sayisi = gecerli_df.count()
    kirli_sayisi = ham_sayisi - gecerli_sayisi
    if kirli_sayisi > 0:
        kirli_df.coalesce(1).write.mode("overwrite").parquet(KARANTINA)

    temiz_df = gecerli_df.dropDuplicates(
        ["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]
    ).cache()
    temiz_sayisi = temiz_df.count()
    tekrar_sayisi = gecerli_sayisi - temiz_sayisi

    print(
        f"[2] Kalite özeti -> Geçerli: {gecerli_sayisi:,} | Kirli (karantina): {kirli_sayisi:,} | "
        f"Tekrar (elenen): {tekrar_sayisi:,} | Net temiz: {temiz_sayisi:,}"
    )

    # ── 3. Temiz veriyi Parquet olarak yaz (Z2, Z4) ──────────────────────────
    t0 = time.time()
    yazilacak = temiz_df.coalesce(a.dosya_birlestir) if a.dosya_birlestir > 0 else temiz_df
    (
        yazilacak.write.mode("overwrite")
        .option("compression", a.kodek)
        .partitionBy("tarih")
        .parquet(PARQUET_TEMIZ)
    )
    parquet_yazma_s = time.time() - t0
    ham_adet, ham_mb, ham_ort = s3_dosya_istatistik(spark, HAM)
    pq_adet, pq_mb, pq_ort = s3_dosya_istatistik(spark, PARQUET_TEMIZ)
    temiz_df.unpersist()
    print(
        f"[3] Parquet ({a.kodek}) yazıldı ({parquet_yazma_s:.2f} s) | "
        f"Ham JSON: {ham_adet} dosya, {ham_mb:.2f} MB (ort {ham_ort:.2f} MB) | "
        f"Parquet: {pq_adet} dosya, {pq_mb:.2f} MB (ort {pq_ort:.2f} MB)"
    )

    # ── 4. Parquet + Boyut Join + Pushdown + explain() (Z2, Z5) ──────────────
    pq_okunan = spark.read.parquet(PARQUET_TEMIZ)
    boyut_df = spark.read.schema(spark_boyut_semasi()).option("header", True).csv(BOYUT).dropDuplicates(["ip"])
    boyut_sag = F.broadcast(boyut_df) if a.join_tipi == "broadcast" else boyut_df

    # Toplu Soru 2 temel sorgusu: 4xx/5xx hatalarının yol + yöntem + ülke/kurum maliyeti
    hata_join_sorgu = (
        pq_okunan.filter(F.col("durum") >= 400)
        .join(boyut_sag, on="ip", how="left")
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

    plan_metni = hata_join_sorgu._jdf.queryExecution().explainString(
        spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
    )
    print(f"\n[4] Fiziksel Plan ({a.join_tipi}):\n{plan_metni}")
    if a.explain_dosya:
        os.makedirs(os.path.dirname(a.explain_dosya), exist_ok=True)
        with open(a.explain_dosya, "w", encoding="utf-8") as f:
            f.write(plan_metni)

    t0 = time.time()
    hata_sonuc = hata_join_sorgu.cache()
    hata_satir = hata_sonuc.count()
    join_sorgu_s = time.time() - t0
    print(f"[4] Sorgu 2 ({a.join_tipi}) tamamlandı: {hata_satir} grup ({join_sorgu_s:.3f} s)")
    hata_sonuc.show(10, truncate=False)

    # ── 5. KVKK maskeli tam tablo + 2 toplu özet -> Delta Lake (Z7, Z10) ──────
    zengin_maskeli = spark_kvkk_maskele(
        pq_okunan.join(F.broadcast(boyut_df), on="ip", how="left")
        .withColumn("ulke", F.coalesce(F.col("ulke"), F.lit("bilinmiyor")))
        .withColumn("kurum_turu", F.coalesce(F.col("kurum_turu"), F.lit("bilinmiyor"))),
        ip_sutun="ip",
        tut_orijinal=False,
    )

    t0 = time.time()
    zengin_maskeli.write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO_DETAY)
    print(f"[5] Delta ana tablo yazıldı: {TABLO_DETAY} ({time.time() - t0:.2f} s)")

    delta_tablo = spark.read.format("delta").load(TABLO_DETAY)

    # Toplu Soru 1: Günün saatine (TR UTC+3) ve kurum türüne göre trafik + hata oranı
    saatlik_ozet = (
        delta_tablo.withColumn("tr_saat", (F.hour("olay_zamani") + F.lit(3)) % F.lit(24))
        .groupBy("tr_saat", "kurum_turu")
        .agg(
            F.count("*").alias("istek_sayisi"),
            F.sum(F.when(F.col("durum") >= 400, 1).otherwise(0)).alias("hata_4xx_5xx"),
            F.sum(F.when(F.col("durum") >= 500, 1).otherwise(0)).alias("hata_5xx"),
            F.round(F.avg("sure_ms"), 2).alias("ort_sure_ms"),
        )
        .withColumn("hata_orani_yuzde", F.round(F.lit(100.0) * F.col("hata_4xx_5xx") / F.col("istek_sayisi"), 2))
        .orderBy("tr_saat", F.desc("istek_sayisi"))
    )
    print("[5a] Toplu Soru 1 — Saatlik trafik ve kurum türü özeti:")
    saatlik_ozet.show(15, truncate=False)

    saatlik_ozet.write.format("delta").mode("overwrite").save(TABLO_SAATLIK)
    hata_sonuc.write.format("delta").mode("overwrite").save(TABLO_HATA_YOL)

    print("[5b] Delta sürümleri (DESCRIBE HISTORY):")
    spark.sql(f"DESCRIBE HISTORY delta.`{TABLO_DETAY}`").select("version", "timestamp", "operation").show(truncate=False)

    # ── 6. Z3/Z5 Çarpıklık kontrolü (maskelenmiş alt ağ üzerinden) ─────────────
    ip_dagilim = (
        delta_tablo.groupBy("ip_maskeli")
        .count()
        .orderBy(F.desc("count"))
    )
    en_yogun = ip_dagilim.first()
    if en_yogun:
        print(
            f"[6] En yoğun /24 alt ağ ({en_yogun['ip_maskeli']}): "
            f"{en_yogun['count']:,} olay (%{100 * en_yogun['count'] / temiz_sayisi:.2f})"
        )

    hata_sonuc.unpersist()

    if a.bekle:
        input("Spark UI (http://localhost:4040) incelemesi bitince Enter'a basın...")

    spark.stop()


if __name__ == "__main__":
    main()
