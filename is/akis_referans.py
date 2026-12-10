# -*- coding: utf-8 -*-
"""Yer gerçeği: bir offset aralığındaki Kafka mesajlarını AKIŞTAN BAĞIMSIZ olarak (toplu okuma) sayar ve
akış işinin olay Parquet'inde kaç tanesinin bulunduğunu karşılaştırır. IP yazdırmaz.

  docker compose exec spark spark-submit is/akis_referans.py --deney-etiketi E \\
      --baslangic-offset '{"web-loglari":{"0":10,...}}' --bitis-offset '{"web-loglari":{"0":99,...}}' \\
      [--gonderildi N] [--json deney_cikti/watermark/E/referans.json]

--deney-etiketi birden çok değer alabilir (checkpoint'siz yeniden başlatma: iki klasörün birleşimi).

Çıktı alanları (hepsi mesaj düzeyinde, tekrarlar dahil, aksi belirtilmedikçe):
  offset_farki       Σ (bitiş − başlangıç offset'i) bölüm başına
  okunan_mesaj       toplu okumada gelen satır (offset_farki'na eşit olmalı)
  farkli_ham_mesaj   farklı ham mesaj değeri (= üreticinin gönderdiği, tekrarlar sayılmaz)
  kirli / temiz      spark_temiz_kosul() ile ayrım (tekrar gönderimler dahil)
  tekil_temiz        temiz olayların farklı olay_kimligi sayısı (akışın yazması gereken en çok satır)
  akista_yazilan     akışın olay Parquet'indeki satır sayısı
  kacan              tekil_temiz − akista_yazilan; kacan_yuzde = kacan ÷ tekil_temiz × 100
                     (negatif olabilir: akış tekrar olayı ikinci kez yazdıysa çıktı fazladır)

Mesaj adresiyle (kafka_bolum, kafka_offset) eşleştirme: net farkın gizleyebileceği kayıp ve tekrarı ayırır.
  kayip                  hiçbir offset'i çıktıda olmayan tekil temiz olay
  ayni_offset_tekrari    aynı (bölüm, offset)'in çıktıdaki fazladan satırları (yeniden işleme)
  uretici_tekrari_sizan  aynı olayın iki ayrı offset'le yazılması (tekilleştirmeden sızan)
  tekrar_sayisi          son ikisinin toplamı
  aralik_disi            offset aralığındaki temiz bir mesaja eşleşmeyen çıktı satırı
  diskteki_satir         klasördeki BÜTÜN Parquet dosyalarının satırı (_spark_metadata'ya bakmadan)
  gunluk_disi_satir      diskteki_satir − akista_yazilan (işlem günlüğünde olmayan yetim dosyalar)
  s1_gercek_uyumsuz      Kafka'daki tekil temiz olaylardan hesaplanan kayan pencere sayımı ile akis_alarm
                         tablosunun (istek ya da 5xx) farklı olduğu (pencere, yol) sayısı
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
    ap.add_argument("--deney-etiketi", nargs="+", default=[None])
    ap.add_argument("--baslangic-offset", required=True, help='JSON: {"web-loglari": {"0": n, ...}}')
    ap.add_argument("--bitis-offset", required=True)
    ap.add_argument("--gonderildi", type=int, default=None, help="üreticinin bildirdiği toplam (karşılaştırma)")
    ap.add_argument("--json", default=None)
    ap.add_argument("--alarm-dogruluk", action="store_true",
                    help="Kafka yer gerçeğinden 5/1 dk (pencere, yol) alarmı ile akis_alarm.alarm son değerini karşılaştır")
    ap.add_argument("--esik", type=float, default=0.166667, help="--alarm-dogruluk: 5xx oranı eşiği")
    ap.add_argument("--min-istek", type=int, default=30, help="--alarm-dogruluk: alarm için en az istek")
    a = ap.parse_args()
    def yukle(deger):    # '@dosya' ya da satır içi JSON
        return json.load(open(deger[1:], encoding="utf-8")) if deger.startswith("@") else json.loads(deger)

    bas, bit = yukle(a.baslangic_offset), yukle(a.bitis_offset)
    a.baslangic_offset, a.bitis_offset = json.dumps(bas), json.dumps(bit)
    farki = sum(bit["web-loglari"][p] - bas["web-loglari"][p] for p in bit["web-loglari"])

    spark = (SparkSession.builder.appName("akis-referans")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    klasorler = [yollar(e) for e in a.deney_etiketi]

    ham = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", "web-loglari")
           .option("startingOffsets", a.baslangic_offset).option("endingOffsets", a.bitis_offset)
           .load().select(F.col("value").cast("string").alias("v"), F.col("partition").alias("kafka_bolum"),
                          F.col("offset").alias("kafka_offset")).cache())
    okunan = ham.count()
    farkli_ham = ham.select("v").distinct().count()
    ADRES = ["kafka_bolum", "kafka_offset"]
    ayrik = (ham.select(F.from_json("v", spark_log_semasi()).alias("o"), *ADRES).select("o.*", *ADRES)
             .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
    temiz_kosul = spark_temiz_kosul()
    temiz = ayrik.filter(temiz_kosul)
    n_temiz = temiz.count()
    kirli = okunan - n_temiz
    kimlikli = temiz.withColumn("k", olay_kimligi_ifadesi()).cache()
    tekil_temiz = kimlikli.select("k").distinct().count()

    def birlestir(okuyucu):
        df = okuyucu(klasorler[0])
        for y in klasorler[1:]:
            df = df.unionByName(okuyucu(y))
        return df

    cikti = birlestir(lambda y: spark.read.parquet(y["olay"]).select(*ADRES)).cache()
    akista = cikti.count()
    kacan = tekil_temiz - akista
    # tarih=* bir klasör değil desendir: Spark işlem günlüğünü kullanmadan bütün dosyaları okur.
    diskteki = sum(spark.read.parquet(y["olay"] + "tarih=*").count() for y in klasorler)

    adres_say = cikti.groupBy(*ADRES).count()
    eslesen = adres_say.join(kimlikli.select(*ADRES, "k"), ADRES, "left").cache()
    topla = lambda df, ifade: df.agg(F.coalesce(F.sum(ifade), F.lit(0))).first()[0]
    aralik_disi = topla(eslesen.filter(F.col("k").isNull()), F.col("count"))
    bulunan = eslesen.filter(F.col("k").isNotNull())
    ayni_offset = topla(bulunan, F.col("count") - 1)
    kimlik_basina = bulunan.groupBy("k").count()
    yazilan_kimlik = kimlik_basina.count()
    sizan = topla(kimlik_basina, F.col("count") - 1)
    kayip = tekil_temiz - yazilan_kimlik

    anahtar = ["pencere_baslangic", "pencere_bitis", "yol"]
    gercek = (kimlikli.dropDuplicates(["k"])
              .groupBy(F.window("olay_zamani", "5 minutes", "1 minute").alias("w"), "yol")
              .agg(F.count("*").alias("istek_g"), F.sum((F.col("durum") >= 500).cast("int")).alias("hata_g"))
              .select(F.col("w.start").alias("pencere_baslangic"), F.col("w.end").alias("pencere_bitis"), "yol",
                      "istek_g", "hata_g"))
    tablo = (birlestir(lambda y: spark.read.format("delta").load(y["alarm"]).select(*anahtar, "istek", "hata_5xx"))
             .groupBy(*anahtar).agg(F.sum("istek").alias("istek"), F.sum("hata_5xx").alias("hata_5xx")))
    s1_gercek_uyumsuz = (gercek.join(tablo, anahtar, "full_outer")
                         .filter(~F.col("istek").eqNullSafe(F.col("istek_g"))
                                 | ~F.col("hata_5xx").eqNullSafe(F.col("hata_g"))).count())

    alarm_sonuc = {}
    if a.alarm_dogruluk:
        # Yer gerçeği alarmı: tekil temiz olaylardan (geç gelenler dahil, watermark'a bakılmadan) hesaplanır.
        gercek_alarm = gercek.withColumn("g_alarm", (F.col("istek_g") >= a.min_istek) & (F.col("hata_g") / F.col("istek_g") > a.esik))
        tablo_alarm = (birlestir(lambda y: spark.read.format("delta").load(y["alarm"]).select(*anahtar, "alarm"))
                       .groupBy(*anahtar).agg(F.max(F.col("alarm").cast("int")).alias("t_alarm")))
        j = gercek_alarm.join(tablo_alarm, anahtar, "full_outer")
        g = F.coalesce(F.col("g_alarm"), F.lit(False))
        t = F.coalesce(F.col("t_alarm") == 1, F.lit(False))
        alarm_sonuc = {"alarm_gercek": j.filter(g).count(), "alarm_tabloda": j.filter(t).count(),
                       "alarm_dogru": j.filter(g & t).count(), "alarm_kacan": j.filter(g & ~t).count(),
                       "alarm_yanlis": j.filter(~g & t).count()}
    sonuc = {"offset_farki": farki, "okunan_mesaj": okunan, "farkli_ham_mesaj": farkli_ham,
             "gonderildi_uretici": a.gonderildi, "kirli": kirli, "temiz": n_temiz, "tekil_temiz": tekil_temiz,
             "akista_yazilan": akista, "kacan": kacan,
             "kacan_yuzde": (100.0 * kacan / tekil_temiz) if tekil_temiz else None,
             "kayip": kayip, "ayni_offset_tekrari": ayni_offset, "uretici_tekrari_sizan": sizan,
             "tekrar_sayisi": ayni_offset + sizan, "aralik_disi": aralik_disi, "diskteki_satir": diskteki,
             "gunluk_disi_satir": diskteki - akista, "s1_gercek_uyumsuz": s1_gercek_uyumsuz}
    sonuc.update(alarm_sonuc)
    print("══ referans (Kafka toplu okuma, akıştan bağımsız)")
    for k, v in sonuc.items():
        print(f"{k}={v}")
    uyum = [f"okunan_mesaj == offset_farki: {okunan == farki}",
            "yazilan == tekil_temiz − kayip + tekrar_sayisi + aralik_disi: "
            f"{akista == tekil_temiz - kayip + ayni_offset + sizan + aralik_disi}"]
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
