# -*- coding: utf-8 -*-
"""Z2 & Z4 Ölçüm Betiği: JSON vs Parquet (snappy, zstd, gzip) ve Küçük Dosya Birleştirme.

Aynı temiz veri ve aynı sorgu (4xx/5xx hatalarının yol bazlı sayısı ve ortalama süresi)
üzerinde:
  1. Ham JSON vs Parquet boyut ve okuma süresi (3 tur)
  2. snappy vs zstd vs gzip yazma süresi, boyut ve okuma süresi (3 tur)
  3. Küçük dosya problemi: varsayılan bölümleme vs coalesce/repartition sonrası S3 LIST
     süresi, dosya sayısı ve okuma süresi

Örnek çalıştırma:
  docker compose exec spark spark-submit is/parquet_kodek_test.py
  docker compose exec spark spark-submit is/parquet_kodek_test.py --olcum-kaydet
"""
import argparse
import csv
import os
import sys
import time
from datetime import date

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/kit/araclar")
from kvkk_ve_kalite import spark_kvkk_maskele, spark_log_semasi, spark_temiz_kosul


def s3_dosya_bilgisi(spark, yol, uzanti=(".parquet", ".jsonl")):
    """S3A yolundaki veri dosyalarını listeler; (dosya_sayisi, toplam_mb, ort_mb, list_s) döner."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(yol)
    fs = path.getFileSystem(hconf)

    t0 = time.time()
    if not fs.exists(path):
        return 0, 0.0, 0.0, time.time() - t0

    sayac = 0
    toplam_bayt = 0
    it = fs.listFiles(path, True)
    while it.hasNext():
        st = it.next()
        ad = st.getPath().getName()
        if any(ad.endswith(u) for u in uzanti):
            sayac += 1
            toplam_bayt += st.getLen()
    list_s = time.time() - t0

    toplam_mb = toplam_bayt / (1024 * 1024)
    ort_mb = toplam_mb / sayac if sayac else 0.0
    return sayac, toplam_mb, ort_mb, list_s


def olcum_sorgusu(df):
    """Z2 kıyaslaması için yalnızca 3 sütun okuyan (pushdown dostu) standart sorgu."""
    return (
        df.filter(F.col("durum") >= 400)
        .groupBy("yol")
        .agg(
            F.count("*").alias("hata_sayisi"),
            F.round(F.avg("sure_ms"), 2).alias("ort_sure_ms"),
        )
        .orderBy(F.desc("hata_sayisi"))
        .collect()
    )


def uc_tur_olcum(okuma_fn):
    """Verilen okuma fonksiyonu üzerinde 3 tur sorgu çalıştırıp süreleri döner."""
    turlar = []
    for _ in range(3):
        t0 = time.time()
        olcum_sorgusu(okuma_fn())
        turlar.append(round(time.time() - t0, 4))
    ort = round(sum(turlar) / len(turlar), 4)
    return turlar[0], turlar[1], turlar[2], ort


def csv_ekle(satirlar, dosya="kanit/olcumler.csv"):
    os.makedirs(os.path.dirname(dosya), exist_ok=True)
    mevcut_baslik = os.path.exists(dosya) and os.path.getsize(dosya) > 0
    with open(dosya, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if not mevcut_baslik:
            w.writerow(["bilesen", "deney", "parametre", "tur1", "tur2", "tur3", "ortalama", "birim", "tarih", "notlar"])
        w.writerows(satirlar)


def main():
    ap = argparse.ArgumentParser(description="Z2 & Z4 Parquet Kodek ve Küçük Dosya Ölçüm Aracı")
    ap.add_argument("--olcum-kaydet", action="store_true", help="Sonuçları kanit/olcumler.csv dosyasına ekler")
    a = ap.parse_args()

    spark = SparkSession.builder.appName("z2-z4-parquet-kodek-test").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    HAM = "s3a://ham/log/"
    bugun = date.today().isoformat()
    csv_satirlari = []

    # ── 1. Ham JSON ölçümü ───────────────────────────────────────────────────
    ham_adet, ham_mb, ham_ort, ham_list_s = s3_dosya_bilgisi(spark, HAM, (".jsonl",))
    t1, t2, t3, ort_json = uc_tur_olcum(
        lambda: spark.read.schema(spark_log_semasi()).json(HAM)
    )
    print(f"[JSON] dosya={ham_adet}, boyut={ham_mb:.2f} MB, LIST={ham_list_s:.3f} s, sorgu=({t1}, {t2}, {t3}) ort={ort_json:.4f} s")
    csv_satirlari.append(["Z2", "bicim_karsilastirma", "ham_json_boyut", round(ham_mb, 3), "", "", round(ham_mb, 3), "MB", bugun, f"{ham_adet} dosya"])
    csv_satirlari.append(["Z2", "bicim_karsilastirma", "ham_json_sorgu", t1, t2, t3, ort_json, "s", bugun, "3 sutun sorgu"])

    # Temiz + KVKK maskeli veri seti (kodek kıyaslamasında girdi aynı tutulur)
    temiz = (
        spark_kvkk_maskele(
            spark.read.schema(spark_log_semasi())
            .json(HAM)
            .filter(spark_temiz_kosul())
            .dropDuplicates(["olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan"]),
            ip_sutun="ip",
            tut_orijinal=False,
        )
        .withColumn("tarih", F.to_date(F.to_timestamp("olay_zamani")))
        .cache()
    )
    satir_sayisi = temiz.count()
    print(f"[Hazırlık] Temiz benzersiz satır: {satir_sayisi:,}")

    # ── 2. Üç kodek karşılaştırması (snappy, zstd, gzip) ─────────────────────
    for kodek in ["snappy", "zstd", "gzip"]:
        hedef = f"s3a://islenmis/bench_{kodek}/"
        t0 = time.time()
        temiz.repartition("tarih").write.mode("overwrite").option("compression", kodek).partitionBy("tarih").parquet(hedef)
        yazma_s = round(time.time() - t0, 3)

        adet, mb, ort_mb, list_s = s3_dosya_bilgisi(spark, hedef, (".parquet",))
        s1, s2, s3, s_ort = uc_tur_olcum(lambda p=hedef: spark.read.parquet(p))
        print(
            f"[Parquet-{kodek}] yazma={yazma_s:.3f} s | dosya={adet}, boyut={mb:.2f} MB (ort {ort_mb:.2f} MB) | "
            f"sorgu=({s1}, {s2}, {s3}) ort={s_ort:.4f} s"
        )
        csv_satirlari.append(["Z2", "kodek_boyut", kodek, round(mb, 3), "", "", round(mb, 3), "MB", bugun, f"{adet} dosya, ort {ort_mb:.2f} MB"])
        csv_satirlari.append(["Z2", "kodek_yazma", kodek, yazma_s, "", "", yazma_s, "s", bugun, f"{satir_sayisi} satir"])
        csv_satirlari.append(["Z2", "kodek_sorgu", kodek, s1, s2, s3, s_ort, "s", bugun, "3 sutun pushdown sorgusu"])

    # ── 3. Z4 Küçük Dosya Deneyi: varsayılan (8 parça/gün) vs birleştirilmiş ──
    kucuk_yol = "s3a://islenmis/bench_kucuk_dosya/"
    t0 = time.time()
    temiz.repartition(8).write.mode("overwrite").option("compression", "snappy").partitionBy("tarih").parquet(kucuk_yol)
    kucuk_yaz_s = round(time.time() - t0, 3)
    k_adet, k_mb, k_ort_mb, k_list_s = s3_dosya_bilgisi(spark, kucuk_yol, (".parquet",))
    kt1, kt2, kt3, kt_ort = uc_tur_olcum(lambda: spark.read.parquet(kucuk_yol))
    print(f"[Z4-KüçükDosya] dosya={k_adet} (ort {k_ort_mb:.3f} MB) | LIST={k_list_s:.3f} s | sorgu ort={kt_ort:.4f} s")

    birlesik_yol = "s3a://islenmis/bench_birlesik/"
    t0 = time.time()
    temiz.repartition("tarih").write.mode("overwrite").option("compression", "snappy").partitionBy("tarih").parquet(birlesik_yol)
    b_yaz_s = round(time.time() - t0, 3)
    b_adet, b_mb, b_ort_mb, b_list_s = s3_dosya_bilgisi(spark, birlesik_yol, (".parquet",))
    bt1, bt2, bt3, bt_ort = uc_tur_olcum(lambda: spark.read.parquet(birlesik_yol))
    print(f"[Z4-Birleşik]    dosya={b_adet} (ort {b_ort_mb:.3f} MB) | LIST={b_list_s:.3f} s | sorgu ort={bt_ort:.4f} s")

    csv_satirlari.append(["Z4", "kucuk_dosya_sayisi", "daginik_8_parca", k_adet, "", "", k_adet, "dosya", bugun, f"ort {k_ort_mb:.3f} MB, yazma {kucuk_yaz_s} s"])
    csv_satirlari.append(["Z4", "kucuk_dosya_sorgu", "daginik_8_parca", kt1, kt2, kt3, kt_ort, "s", bugun, f"LIST {k_list_s:.3f} s"])
    csv_satirlari.append(["Z4", "kucuk_dosya_sayisi", "birlesik_gunluk", b_adet, "", "", b_adet, "dosya", bugun, f"ort {b_ort_mb:.3f} MB, yazma {b_yaz_s} s"])
    csv_satirlari.append(["Z4", "kucuk_dosya_sorgu", "birlesik_gunluk", bt1, bt2, bt3, bt_ort, "s", bugun, f"LIST {b_list_s:.3f} s"])

    temiz.unpersist()

    if a.olcum_kaydet:
        csv_ekle(csv_satirlari)
        print(f"✓ {len(csv_satirlari)} ölçüm satırı kanit/olcumler.csv dosyasına eklendi.")
    else:
        print("ℹ️  Deneme modu: kanit/olcumler.csv güncellenmedi (kaydetmek için --olcum-kaydet verin).")

    spark.stop()


if __name__ == "__main__":
    main()
