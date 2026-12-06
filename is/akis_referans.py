# -*- coding: utf-8 -*-
"""Yer gerçeği: bir offset aralığındaki Kafka mesajlarını AKIŞTAN BAĞIMSIZ olarak (toplu okuma) sayar ve
akış işinin olay Parquet'inde kaç tanesinin bulunduğunu karşılaştırır. IP yazdırmaz.

  docker compose exec spark spark-submit is/akis_referans.py --deney-etiketi E \\
      --baslangic-offset '{"web-loglari":{"0":10,...}}' --bitis-offset '{"web-loglari":{"0":99,...}}' \\
      [--gonderildi N] [--json calisma/watermark/E/referans.json]

Çıktı alanları (hepsi mesaj düzeyinde, tekrarlar dahil, aksi belirtilmedikçe):
  offset_farki       Σ (bitiş − başlangıç offset'i) bölüm başına
  okunan_mesaj       toplu okumada gelen satır (offset_farki'na eşit olmalı)
  farkli_ham_mesaj   farklı ham mesaj değeri (= üreticinin gönderdiği, tekrarlar sayılmaz)
  kirli / temiz      spark_temiz_kosul() ile ayrım (tekrar gönderimler dahil)
  tekil_temiz        temiz olayların farklı olay_kimligi sayısı (akışın yazması gereken en çok satır)
  akista_yazilan     akışın olay Parquet'indeki satır sayısı
  kacan              tekil_temiz − akista_yazilan; kacan_yuzde = kacan ÷ tekil_temiz × 100
                     (negatif olabilir: akış tekrar olayı ikinci kez yazdıysa çıktı fazladır)
"""
import argparse
import json
import os
import sys

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, "/kit/araclar")
from akis_iskelet import olay_kimligi_ifadesi, yollar  # noqa: E402
from kvkk_ve_kalite import spark_log_semasi, spark_temiz_kosul  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--deney-etiketi", default=None)
    ap.add_argument("--baslangic-offset", required=True, help='JSON: {"web-loglari": {"0": n, ...}}')
    ap.add_argument("--bitis-offset", required=True)
    ap.add_argument("--gonderildi", type=int, default=None, help="üreticinin bildirdiği toplam (karşılaştırma)")
    ap.add_argument("--json", default=None)
    a = ap.parse_args()
    def yukle(deger):    # '@dosya' ya da satır içi JSON
        return json.load(open(deger[1:], encoding="utf-8")) if deger.startswith("@") else json.loads(deger)

    bas, bit = yukle(a.baslangic_offset), yukle(a.bitis_offset)
    a.baslangic_offset, a.bitis_offset = json.dumps(bas), json.dumps(bit)
    farki = sum(bit["web-loglari"][p] - bas["web-loglari"][p] for p in bit["web-loglari"])

    spark = (SparkSession.builder.appName("akis-referans")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    y = yollar(a.deney_etiketi)

    ham = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", "web-loglari")
           .option("startingOffsets", a.baslangic_offset).option("endingOffsets", a.bitis_offset)
           .load().select(F.col("value").cast("string").alias("v")).cache())
    okunan = ham.count()
    farkli_ham = ham.select("v").distinct().count()
    ayrik = (ham.select(F.from_json("v", spark_log_semasi()).alias("o")).select("o.*")
             .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
    temiz_kosul = spark_temiz_kosul()
    temiz = ayrik.filter(temiz_kosul)
    n_temiz = temiz.count()
    kirli = okunan - n_temiz
    tekil_temiz = temiz.select(olay_kimligi_ifadesi().alias("k")).distinct().count()
    akista = spark.read.parquet(y["olay"]).count()
    kacan = tekil_temiz - akista

    sonuc = {"offset_farki": farki, "okunan_mesaj": okunan, "farkli_ham_mesaj": farkli_ham,
             "gonderildi_uretici": a.gonderildi, "kirli": kirli, "temiz": n_temiz, "tekil_temiz": tekil_temiz,
             "akista_yazilan": akista, "kacan": kacan,
             "kacan_yuzde": (100.0 * kacan / tekil_temiz) if tekil_temiz else None}
    print("══ referans (Kafka toplu okuma, akıştan bağımsız)")
    for k, v in sonuc.items():
        print(f"{k}={v}")
    uyum = [f"okunan_mesaj == offset_farki: {okunan == farki}"]
    if a.gonderildi is not None:
        uyum.append(f"farkli_ham_mesaj == üreticinin gönderdiği: {farkli_ham == a.gonderildi}")
    print("uyum: " + " · ".join(uyum))
    sonuc["uyum_offset"] = okunan == farki
    sonuc["uyum_gonderildi"] = (farkli_ham == a.gonderildi) if a.gonderildi is not None else None
    if a.json:
        with open(a.json, "w", encoding="utf-8", newline="\n") as f:
            json.dump(sonuc, f, ensure_ascii=False, indent=1)
            f.write("\n")


if __name__ == "__main__":
    main()
