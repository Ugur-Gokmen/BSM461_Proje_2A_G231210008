# -*- coding: utf-8 -*-
"""Z7 Deney Betiği: Delta Lake Zaman Yolculuğu ve Atomik Yazma (Yarıda Kesme) Deneyi.

Kullanım kipleri:
  1) Zaman yolculuğu (Sürüm 0 yaz -> Sürüm 1 ekle -> DESCRIBE HISTORY + versionAsOf=0):
     docker compose exec spark spark-submit is/delta_deney.py --kip zaman-yolculugu

  2) Atomik yazma / yarıda kesme hazırlığı (yazma sürerken Ctrl+C ile kesin!):
     docker compose exec spark spark-submit is/delta_deney.py --kip kesinti-yaz --hedef delta --carpan 25
     docker compose exec spark spark-submit is/delta_deney.py --kip kesinti-yaz --hedef parquet --carpan 25

  3) Kesinti sonrası tablo bütünlüğü kontrolü:
     docker compose exec spark spark-submit is/delta_deney.py --kip kesinti-kontrol
"""
import argparse
import time

from pyspark.sql import SparkSession, functions as F


def _listele_s3(spark, yol):
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(yol)
    fs = path.getFileSystem(hconf)
    if not fs.exists(path):
        return 0, False, 0
    dosya = 0
    success_var = False
    toplam_bayt = 0
    it = fs.listFiles(path, True)
    while it.hasNext():
        st = it.next()
        ad = st.getPath().getName()
        if ad == "_SUCCESS":
            success_var = True
        elif ad.endswith(".parquet"):
            dosya += 1
            toplam_bayt += st.getLen()
    return dosya, success_var, toplam_bayt


def zaman_yolculugu(spark, kaynak, delta_yol):
    df = spark.read.parquet(kaynak)
    v0_sayisi = df.count()

    # Sürüm 0: ilk temiz tablo
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(delta_yol)
    print(f"[Sürüm 0] Yazıldı -> satır sayısı: {v0_sayisi:,}")

    # Sürüm 1: yeni bir gün / düzeltme ekleme (son günün tarihini +1 gün kaydırarak ekleme)
    son_tarih = df.agg(F.max("tarih").alias("m")).first()["m"]
    yeni_gun = (
        df.filter(F.col("tarih") == F.lit(son_tarih))
        .withColumn("tarih", F.date_add(F.col("tarih"), 1))
        .withColumn("olay_zamani", F.expr("olay_zamani + INTERVAL 1 DAY"))
    )
    eklenen = yeni_gun.count()
    yeni_gun.write.format("delta").mode("append").save(delta_yol)
    print(f"[Sürüm 1] Yeni gün eklendi (+{eklenen:,} satır)")

    print("\n[DESCRIBE HISTORY]")
    spark.sql(f"DESCRIBE HISTORY delta.`{delta_yol}`").select(
        "version", "timestamp", "operation", "operationMetrics"
    ).show(truncate=False)

    v0_oku = spark.read.format("delta").option("versionAsOf", 0).load(delta_yol).count()
    v1_oku = spark.read.format("delta").load(delta_yol).count()
    print(f"[Zaman Yolculuğu Doğrulaması] versionAsOf=0: {v0_oku:,} satır | Güncel (v1): {v1_oku:,} satır")


def kesinti_yaz(spark, kaynak, delta_yol, parquet_yol, hedef, carpan):
    temel = spark.read.parquet(kaynak).cache()
    temel_sayisi = temel.count()

    # Önce temiz v0 hazırla (kesintinin eski sağlam sürümü bozmadığını kanıtlamak için)
    if hedef == "delta":
        temel.write.format("delta").mode("overwrite").save(delta_yol)
        print(f"[Hazırlık] Delta v0 yazıldı ({temel_sayisi:,} satır): {delta_yol}")
    else:
        temel.write.mode("overwrite").parquet(parquet_yol)
        print(f"[Hazırlık] Çıplak Parquet yazıldı ({temel_sayisi:,} satır): {parquet_yol}")

    # Çoklu satır (milyonlarca satır simülasyonu) üreterek uzun yazma başlat
    buyuk = temel.crossJoin(spark.range(carpan).withColumnRenamed("id", "_kopya")).drop("_kopya")
    hedef_satir = temel_sayisi * carpan
    print(f"\n⚠️  ŞİMDİ {hedef.upper()} ÜZERİNE {hedef_satir:,} SATIRLIK YAZMA BAŞLIYOR...")
    print(">>> 3–8 saniye bekleyip terminalde Ctrl+C ile yazmayı YARIDA KESİN! <<<")

    t0 = time.time()
    if hedef == "delta":
        buyuk.write.format("delta").mode("overwrite").save(delta_yol)
    else:
        buyuk.write.mode("overwrite").parquet(parquet_yol)
    print(f"ℹ️  Yazma kesilmeden tamamlandı ({time.time() - t0:.2f} s). Kesmek için --carpan değerini artırın.")


def kesinti_kontrol(spark, delta_yol, parquet_yol):
    print("── 1. Delta Lake Kontrolü ──")
    try:
        d_count = spark.read.format("delta").load(delta_yol).count()
        print(f"✅ Delta tablosu SAĞLAM okunuyor: {d_count:,} satır")
        spark.sql(f"DESCRIBE HISTORY delta.`{delta_yol}`").select("version", "timestamp", "operation").show(5, truncate=False)
    except Exception as e:
        print(f"❌ Delta okuma hatası: {e}")

    print("── 2. Çıplak Parquet Kontrolü ──")
    dosya, success_var, bayt = _listele_s3(spark, parquet_yol)
    print(f"Parquet klasörü: {dosya} dosya, {bayt / (1024*1024):.2f} MB, _SUCCESS var mı? -> {success_var}")
    try:
        p_count = spark.read.parquet(parquet_yol).count()
        print(f"⚠️  Çıplak Parquet okunan satır: {p_count:,} (yarım/tutarsız dosya riski!)")
    except Exception as e:
        print(f"💥 Çıplak Parquet BOZULDU / OKUNAMADI: {e}")


def main():
    ap = argparse.ArgumentParser(description="Z7 Delta Lake Zaman Yolculuğu ve Atomik Yazma Deneyi")
    ap.add_argument("--kip", required=True, choices=["zaman-yolculugu", "kesinti-yaz", "kesinti-kontrol"])
    ap.add_argument("--hedef", default="delta", choices=["delta", "parquet"])
    ap.add_argument("--carpan", type=int, default=20, help="kesinti-yaz için veri büyütme çarpanı")
    ap.add_argument("--kaynak", default="s3a://islenmis/log_parquet/")
    ap.add_argument("--delta-yol", default="s3a://tablolar/log_z7_deney")
    ap.add_argument("--parquet-yol", default="s3a://islenmis/log_z7_kesinti_parquet")
    a = ap.parse_args()

    spark = SparkSession.builder.appName(f"z7-{a.kip}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    if a.kip == "zaman-yolculugu":
        zaman_yolculugu(spark, a.kaynak, a.delta_yol)
    elif a.kip == "kesinti-yaz":
        kesinti_yaz(spark, a.kaynak, a.delta_yol, a.parquet_yol, a.hedef, a.carpan)
    else:
        kesinti_kontrol(spark, a.delta_yol, a.parquet_yol)

    spark.stop()


if __name__ == "__main__":
    main()
