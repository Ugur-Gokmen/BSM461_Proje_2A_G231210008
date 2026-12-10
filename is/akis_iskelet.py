# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Kafka → Spark Structured Streaming → pencereli sonuçlar → konsol / Delta.

Çalıştırma (iki ayrı terminalde):
  1) docker compose exec araclar python araclar/uretici.py --grup G231210008 --sablon log --hiz 200
  2) docker compose exec spark spark-submit is/akis_iskelet.py --sablon log [--cikti s3]

Şablon 1 (log) iki akış sorusunu çözer:
  S1  Kayan 5 dk pencere / 1 dk adım: yol başına istek, 5xx sayısı ve oranı; eşiği aşanlar alarm.
  S2  Sabit 5 dk pencere: yol başına ortalama ve p95 sure_ms, ortalama bayt; en yavaş ilk 10 yol.

Diğer şablonlar (satis, iot, haber) kitteki iskelet davranışıyla çalışır.

--cikti s3 çıktıları
  s3a://tablolar/akis_alarm/        Delta · S1 · anahtar (pencere_baslangic, pencere_bitis, yol)
  s3a://tablolar/akis_yol_gecikme/  Delta · S2'nin bütün yolları (ilk 10 bundan hesaplanır)
  s3a://tablolar/akis_yavas_yol/    Delta · S2 · pencere başına en yavaş ilk 10 yol
  s3a://islenmis/akis/log/          Parquet · maskeli, temiz, tekil olay akışı (kafka_bolum, kafka_offset ile)
  s3a://islenmis/_checkpoint/log/<sorgu>/   her sorgunun kendi checkpoint'i
  --deney-etiketi X ile hepsi deneye özel yollara gider (bkz. yollar()).

Alarm durumu (akis_alarm.alarm_durumu), update modunun geçici sonucunu kesin sonuçtan ayırır:
  on            alarm koşulu bir yığında doğdu, pencere henüz kesinleşmedi (geçici)
  kesin         pencere kesinleşti (bitişi ≤ watermark) ve alarm koşulu hâlâ sağlanıyor
  geri_cekildi  pencere kesinleşti, daha önce ön alarm verilmişti, ama koşul artık sağlanmıyor
  (boş)         hiç alarm verilmedi

Bağlantılı haftalar: H3 (idempotentlik) · H10 (Kafka, ofset, teslim) · H11 (pencere, watermark, garanti)
"""
import argparse
import json
import os
import re
import sys
import threading
import time
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window, functions as F

KAFKA_SUNUCU = "kafka:29092"
CHECKPOINT_KOK = "s3a://islenmis/_checkpoint/"
OLAY_YOLU = "s3a://islenmis/akis/log/"
TABLO_ALARM = "s3a://tablolar/akis_alarm"
TABLO_YOL = "s3a://tablolar/akis_yol_gecikme"
TABLO_YAVAS = "s3a://tablolar/akis_yavas_yol"
ANAHTAR_SUTUNLARI = ("pencere_baslangic", "pencere_bitis", "yol")
# Bir kez verilen değer sonraki MERGE'lerde ezilmez (coalesce(hedef, yeni)).
ILK_DEGER_KORUNAN = ("ilk_alarm_zamani", "ilk_alarm_batch_id",
                     "alarm_durumu", "kesinlesme_zamani", "kesinlesme_batch_id")


def yollar(etiket=None, sablon="log"):
    """Çıktı ve checkpoint yollarını üreten TEK yer (akis_kontrol.py ve akis_referans.py da kullanır).
    Etiket yoksa üretim yolları aynen kalır; varsa her şey deneye özel bir önekin altına gider."""
    if etiket:
        t = f"s3a://tablolar/akis_deney/{etiket}/"
        return {"alarm": t + "akis_alarm", "yol": t + "akis_yol_gecikme", "yavas": t + "akis_yavas_yol",
                "olay": f"s3a://islenmis/akis_deney/{etiket}/log/",
                "kok": f"{CHECKPOINT_KOK}akis_deney/{etiket}/"}
    return {"alarm": TABLO_ALARM, "yol": TABLO_YOL, "yavas": TABLO_YAVAS, "olay": OLAY_YOLU,
            "kok": f"{CHECKPOINT_KOK}{sablon}/"}


def olay_kimligi_ifadesi():
    """Olayın içerik kimliği (P2 ile aynı tanım): 8 alanın dizgeleri '|' ile birleştirilip sha2-256.
    Ham IP'yi içeren bir özettir; hiçbir çıktıya yazılmaz (KVKK). Referans betiği de bunu kullanır."""
    from kvkk_ve_kalite import ZORUNLU_ALANLAR
    return F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in ZORUNLU_ALANLAR]), 256)


def argumanlar():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
    ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3"],
                    help="konsol: ekrana yaz (geliştirme) · s3: Delta tabloları + Parquet olay akışı")
    # Aşağıdakiler yalnızca --sablon log için geçerlidir.
    # 11 dk: senaryo kartında geç olay en fazla 10 dk + 1 dk pay (2 tetik). Watermark bir önceki
    # yığının en büyük olay zamanından hesaplanır; sıcak bölümün okuma kayması bazı olayları daha
    # geride bırakabilir. Tekilleştirme olay düzeyinde eler, pay da olay düzeyinde gerekir.
    ap.add_argument("--watermark-dk", type=int, default=11, help="olay zamanı watermark'ı (dk)")
    # 30 s: uyarı süresi sınırı 120 s. En kötü gecikme ≈ tetik + yığın süresi; yığına 90 s kalır.
    # Daha kısa tetik daha çok Delta commit'i ve küçük dosya demektir.
    ap.add_argument("--tetik-sn", type=int, default=30, help="processingTime tetik aralığı (s)")
    # 0.166667: 14 günlük S3 verisinde olay saati hariç (yol, 5 dk) 5xx oranının p99'u
    # (is/akis_esik_hesapla.py, kanit/akis-esik-hesabi.log). Senaryo kartında 5xx eşiği yok.
    ap.add_argument("--esik", type=float, default=0.166667, help="S1: 5xx oranı bu değeri aşarsa alarm")
    # 30: oran ve p95'in tek tük istekle savrulmaması için. Eşik de bu koşulla hesaplandı.
    ap.add_argument("--min-istek", type=int, default=30, help="alarm ve ilk-10 için en az istek sayısı")
    # 32: konu 16 bölümlü ve spark 16 çekirdekli; 16'dan büyük olmazsa sıcak bölüm bölünmez.
    ap.add_argument("--min-bolum", type=int, default=32, help="Kafka kaynağı minPartitions (0: kapalı)")
    # 1.440.000 = tepe 48.000 olay/s × 30 s: tepe yükte bir yığın bir tetiklik veri alır,
    # yeniden başlatmadan sonraki birikim de bu boyda parçalarla işlenir.
    ap.add_argument("--max-offset", type=int, default=1_440_000, help="maxOffsetsPerTrigger")
    ap.add_argument("--ilerleme-dosya", default="/kit/deney_cikti/akis_ilerleme.jsonl",
                    help="mikro-yığın ölçümlerinin yazıldığı JSONL (git dışı)")
    # Deney koşuları üretim tablolarına ve checkpoint'ine dokunmasın diye ayrı yollar (yollar()).
    ap.add_argument("--deney-etiketi", default=None, help="tablo, olay ve checkpoint yollarına deney öneki")
    # Aşağıdaki dördü yalnızca yeniden başlatma deneyi içindir; --deney-etiketi olmadan reddedilir.
    ap.add_argument("--olay-yazimi", default="dosya", choices=["dosya", "duz-ekleme"],
                    help="deney: duz-ekleme = foreachBatch + idempotent olmayan append (en-az-bir-kez karşıtlığı)")
    ap.add_argument("--yazma-sonrasi-bekle-sn", type=int, default=0,
                    help="deney: duz-ekleme'de yazımdan sonra, yığın commit edilmeden önce bekleme")
    ap.add_argument("--olay-bekle-isareti", default=None,
                    help="deney: bu dosya varsa olay yazımının 0 numaralı görevi bir kez bekler")
    ap.add_argument("--olay-bekle-sn", type=int, default=30, help="deney: yukarıdaki beklemenin süresi")
    a = ap.parse_args()
    if a.deney_etiketi and not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", a.deney_etiketi):
        ap.error("--deney-etiketi yalnızca harf, rakam, _ ve - içerebilir")
    if not a.deney_etiketi and (a.olay_yazimi != "dosya" or a.yazma_sonrasi_bekle_sn or a.olay_bekle_isareti):
        ap.error("deney bayrakları yalnızca --deney-etiketi ile kullanılabilir")
    return a


# ═══════════════════════════════════════════ kitteki iskelet (satis, iot, haber)
def kit_akisi(a):
    konu = {"satis": "satislar", "iot": "sensorler", "haber": "haberler"}[a.sablon]
    anahtar = {"satis": "urun_id", "iot": "sensor_id", "haber": "kaynak"}[a.sablon]
    sema = {
        "satis": "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING",
        "iot":   "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE",
        "haber": "olay_zamani STRING, haber_id STRING, kaynak STRING, kategori STRING, baslik STRING, metin STRING",
    }[a.sablon]

    spark = SparkSession.builder.appName(f"akis-{a.sablon}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    ham = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_SUNUCU)
           .option("subscribe", konu)
           .option("startingOffsets", "latest")
           .load())

    olaylar = (ham.select(F.from_json(F.col("value").cast("string"), sema).alias("o"),
                          F.col("timestamp").alias("islem_zamani"))     # Kafka'ya ulaştığı an
                  .select("o.*", "islem_zamani")
                  .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))   # olayın gerçekte olduğu an

    pencereli = (olaylar
                 .withWatermark("olay_zamani", "2 minutes")
                 .groupBy(F.window("olay_zamani", "1 minute"), F.col(anahtar))
                 .agg(F.count("*").alias("olay_sayisi")))

    if a.cikti == "konsol":
        sorgu = (pencereli.writeStream.outputMode("update").format("console")
                 .option("truncate", False).option("numRows", 20)
                 .trigger(processingTime="10 seconds").start())
    else:
        sorgu = (pencereli.writeStream.outputMode("append").format("parquet")
                 .option("path", f"s3a://islenmis/akis/{a.sablon}/")
                 .option("checkpointLocation", f"{CHECKPOINT_KOK}{a.sablon}/")   # kalınan yer
                 .trigger(processingTime="30 seconds").start())

    sorgu.awaitTermination()


# ═══════════════════════════════════════════ gözlem (ilerleme dosyası)
class Ilerleme:
    """JSONL ilerleme dosyası. Yazmalar tek kilitle sıraya sokulur."""

    def __init__(self, yol, kosu_id):
        os.makedirs(os.path.dirname(yol) or ".", exist_ok=True)
        self.yol, self.kosu_id, self.kilit = yol, kosu_id, threading.Lock()

    def yaz(self, tur, **alanlar):
        kayit = {"tur": tur, "kosu_id": self.kosu_id, "yazildi": simdi(), **alanlar}
        with self.kilit, open(self.yol, "a", encoding="utf-8", newline="\n") as f:
            f.write(json.dumps(kayit, ensure_ascii=False) + "\n")


def simdi():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def dinleyici(ilerleme):
    from pyspark.sql.streaming import StreamingQueryListener

    class Dinleyici(StreamingQueryListener):
        def onQueryStarted(self, olay):
            ilerleme.yaz("basladi", sorgu=olay.name, baslangic=olay.timestamp)

        def onQueryProgress(self, olay):
            p = json.loads(olay.progress.json)
            ilerleme.yaz(
                "yigin",
                sorgu=p.get("name"),
                batch=p["batchId"],
                baslangic=p["timestamp"],                    # tetiğin başladığı an (UTC)
                girdi=p["numInputRows"],
                islem_hizi=p.get("processedRowsPerSecond"),
                sure_ms=p.get("durationMs", {}),             # triggerExecution = mikro-yığın süresi
                watermark=p.get("eventTime", {}).get("watermark"),
                en_buyuk_olay=p.get("eventTime", {}).get("max"),
                durum=[{
                    "operator": s.get("operatorName"),
                    "satir": s.get("numRowsTotal"),
                    "guncellenen": s.get("numRowsUpdated"),
                    "watermark_dusen": s.get("numRowsDroppedByWatermark"),
                    "tekrar_dusen": s.get("customMetrics", {}).get("numDroppedDuplicateRows"),
                    "bellek_bayt": s.get("memoryUsedBytes"),
                } for s in p.get("stateOperators", [])],
                gozlem=p.get("observedMetrics", {}),         # kalite: toplam, kirli · tekil: n
                kaynak=[{"bas_offset": s.get("startOffset"), "son_offset": s.get("endOffset"),
                         "en_yeni": s.get("latestOffset")}
                        for s in p.get("sources", [])],
            )

        def onQueryIdle(self, olay):
            pass

        def onQueryTerminated(self, olay):
            ilerleme.yaz("bitti", hata=(olay.exception or "")[:500] or None)

    return Dinleyici()


# ═══════════════════════════════════════════ ortak hazırlık
def temiz_tekil_olaylar(spark, a):
    """Kafka → ayrıştır → kirliyi ayır → watermark → tekilleştir. Her sorgu kendi kopyasını kurar."""
    from kvkk_ve_kalite import spark_log_semasi, spark_temiz_kosul

    # startingOffsets=latest yalnızca İLK başlangıçta kullanılır: sıcak yol "son 5 dakika" sorusuna
    # bakar, geçmiş soğuk yolun işidir. Yeniden başlatmada Spark checkpoint'teki offset'ten devam
    # eder ve bu seçeneği yok sayar.
    # failOnDataLoss=true: kayıp sınırı 0. Offset'ler retention ya da konu yeniden oluşturma
    # yüzünden kaybolmuşsa iş sessizce atlamasın, dursun.
    okuyucu = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", KAFKA_SUNUCU)
               .option("subscribe", "web-loglari")
               .option("startingOffsets", "latest")
               .option("failOnDataLoss", "true")
               .option("maxOffsetsPerTrigger", a.max_offset))
    # minPartitions: büyük bir Kafka bölümü birkaç göreve bölünür (en sıcak IP tek bölümde).
    # Bölüm içi sıra bozulur; sorularımız için sorun değil: sayım, toplam ve yüzdelik sıradan
    # bağımsız birleştirilir, gruplama olay zamanı + yol ile, tekilleştirme içerik kimliğiyle yapılır.
    if a.min_bolum > 0:
        okuyucu = okuyucu.option("minPartitions", a.min_bolum)

    temiz = spark_temiz_kosul()
    kimlik = olay_kimligi_ifadesi()
    return (okuyucu.load()
            .select(F.from_json(F.col("value").cast("string"), spark_log_semasi()).alias("o"),
                    F.col("timestamp").alias("kafka_zamani"),
                    # Mesajın Kafka'daki adresi: çıktıda tekrar ve kayıp tespiti için. IP içermez.
                    F.col("partition").alias("kafka_bolum"), F.col("offset").alias("kafka_offset"))
            .select("o.*", "kafka_zamani", "kafka_bolum", "kafka_offset")
            .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
            .observe("kalite",                                   # her yığında kirli kayıt sayısı
                     F.count(F.lit(1)).alias("toplam"),
                     F.count(F.when(~temiz, 1)).alias("kirli"))
            .filter(temiz)
            .withWatermark("olay_zamani", f"{a.watermark_dk} minutes")
            # olay_kimligi ham IP'yi içeren bir özettir; hiçbir çıktıya yazılmaz (KVKK).
            .withColumn("olay_kimligi", kimlik)                  # P2 ile aynı tanım
            # Durum watermark ile sınırlıdır: kimlik, olay zamanı + watermark süresi geçince silinir.
            .dropDuplicatesWithinWatermark(["olay_kimligi"])
            .observe("tekil", F.count(F.lit(1)).alias("n")))


def s1_toplulastir(olaylar):
    return (olaylar
            .groupBy(F.window("olay_zamani", "5 minutes", "1 minute").alias("w"), "yol")
            .agg(F.count("*").alias("istek"),
                 F.sum((F.col("durum") >= 500).cast("int")).alias("hata_5xx"),
                 F.max("kafka_zamani").alias("son_kafka_zamani"))
            .select(F.col("w.start").alias("pencere_baslangic"), F.col("w.end").alias("pencere_bitis"),
                    "yol", "istek", "hata_5xx", "son_kafka_zamani"))


def s2_toplulastir(olaylar):
    return (olaylar
            .groupBy(F.window("olay_zamani", "5 minutes").alias("w"), "yol")
            .agg(F.count("*").alias("istek"),
                 F.avg("sure_ms").alias("ort_sure_ms"),
                 F.percentile_approx("sure_ms", 0.95, 1000).alias("p95_sure_ms"),  # sıra hatası ≤ %0,1
                 F.avg("bayt").alias("ort_bayt"))
            .select(F.col("w.start").alias("pencere_baslangic"), F.col("w.end").alias("pencere_bitis"),
                    "yol", "istek", "ort_sure_ms", "p95_sure_ms", "ort_bayt"))


def s1_zenginlestir(df, batch_id, a):
    alarm = (F.col("istek") >= a.min_istek) & (F.col("hata_5xx") / F.col("istek") > F.lit(a.esik))
    return df.select(
        "pencere_baslangic", "pencere_bitis", "yol", "istek", "hata_5xx",
        (F.col("hata_5xx") / F.col("istek")).alias("hata_orani"),
        alarm.alias("alarm"),
        F.lit(a.esik).alias("esik"),
        "son_kafka_zamani",
        F.when(alarm, F.current_timestamp()).alias("ilk_alarm_zamani"),
        F.when(alarm, F.lit(batch_id)).cast("bigint").alias("ilk_alarm_batch_id"),
        # Update modunda her sonuç geçicidir: alarm ise 'on'. Kesinleşme kesinlestir() ile gelir.
        F.when(alarm, F.lit("on")).cast("string").alias("alarm_durumu"),
        F.lit(None).cast("timestamp").alias("kesinlesme_zamani"),
        F.lit(None).cast("bigint").alias("kesinlesme_batch_id"),
        F.lit(batch_id).cast("bigint").alias("batch_id"),
        F.current_timestamp().alias("guncelleme_zamani"),
        F.to_date("pencere_baslangic").alias("tarih"),
    )


def olay_ciktisi(olaylar):
    """Dışarı çıkan olay satırı: ip yalnızca /24 maskeli, olay_kimligi yok."""
    from kvkk_ve_kalite import spark_kvkk_maskele

    return spark_kvkk_maskele(olaylar, ip_sutun="ip").select(
        "olay_zamani", "ip_maskeli", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan",
        "kafka_zamani", "kafka_bolum", "kafka_offset", F.to_date("olay_zamani").alias("tarih"))


# ═══════════════════════════════════════════ S3 / Delta yazıcıları
def tablolari_hazirla(spark, y):
    pencere = "pencere_baslangic TIMESTAMP, pencere_bitis TIMESTAMP, yol STRING, istek BIGINT"
    semalar = {
        y["alarm"]: f"{pencere}, hata_5xx BIGINT, hata_orani DOUBLE, alarm BOOLEAN, esik DOUBLE, "
                    "son_kafka_zamani TIMESTAMP, ilk_alarm_zamani TIMESTAMP, ilk_alarm_batch_id BIGINT, "
                    "alarm_durumu STRING, kesinlesme_zamani TIMESTAMP, kesinlesme_batch_id BIGINT, "
                    "batch_id BIGINT, guncelleme_zamani TIMESTAMP, tarih DATE",
        y["yol"]: f"{pencere}, ort_sure_ms DOUBLE, p95_sure_ms DOUBLE, ort_bayt DOUBLE, "
                  "batch_id BIGINT, guncelleme_zamani TIMESTAMP, tarih DATE",
        y["yavas"]: f"{pencere}, sira INT, ort_sure_ms DOUBLE, p95_sure_ms DOUBLE, ort_bayt DOUBLE, "
                    "batch_id BIGINT, guncelleme_zamani TIMESTAMP, tarih DATE",
    }
    for yol, sema in semalar.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS delta.`{yol}` ({sema}) USING delta PARTITIONED BY (tarih)")


def zaman_listesi(degerler):
    return ", ".join(f"TIMESTAMP '{d}'" for d in degerler)


def upsert(df, tablo, gorunum, ilk_deger_korunan=()):
    """(pencere_baslangic, pencere_bitis, yol) anahtarıyla MERGE. Aynı batchId yeniden işlense de
    anahtar başına tek satır ve aynı sayımlar kalır (idempotent)."""
    sinir = df.agg(F.collect_set(F.col("tarih").cast("string")).alias("tarihler"),
                   F.min("pencere_baslangic").cast("string").alias("en_eski")).first()
    tarihler = ", ".join(f"DATE '{t}'" for t in sinir["tarihler"])
    guncelle = ", ".join(
        f"h.{c} = coalesce(h.{c}, y.{c})" if c in ilk_deger_korunan else f"h.{c} = y.{c}"
        for c in df.columns if c not in ANAHTAR_SUTUNLARI + ("tarih",))
    esitlik = " AND ".join(f"h.{c} = y.{c}" for c in ("tarih",) + ANAHTAR_SUTUNLARI)
    df.createOrReplaceTempView(gorunum)
    # tarih ve en eski pencere sabitleri hedefte yalnızca ilgili dosyaların taranmasını sağlar
    df.sparkSession.sql(f"""
        MERGE INTO delta.`{tablo}` h USING {gorunum} y
        ON h.tarih IN ({tarihler}) AND h.pencere_baslangic >= TIMESTAMP '{sinir["en_eski"]}' AND {esitlik}
        WHEN MATCHED THEN UPDATE SET {guncelle}
        WHEN NOT MATCHED THEN INSERT *""")


def en_yavas_on(df, a):
    """Pencere başına p95'e (eşitlikte ortalamaya) göre en yavaş 10 yol."""
    sira = Window.partitionBy("pencere_baslangic").orderBy(
        F.desc("p95_sure_ms"), F.desc("ort_sure_ms"), "yol")
    return (df.filter(F.col("istek") >= a.min_istek)
            .withColumn("sira", F.row_number().over(sira))
            .filter(F.col("sira") <= 10))


def yigin_watermark_ms(spark, sorgu_checkpoint, batch_id):
    """Yığının watermark'ı: <checkpoint>/offsets/<batchId> dosyasındaki batchWatermarkMs.
    Spark bunu yığın çalışmadan ÖNCE yazar; yığın yeniden çalıştırılırsa aynı değeri verir."""
    satirlar = spark.read.text(f"{sorgu_checkpoint}offsets/{batch_id}").collect()
    for s in satirlar:
        m = re.search(r'"batchWatermarkMs"\s*:\s*(-?\d+)', s["value"])
        if m:
            return int(m.group(1))
    return None


def kesinlestir(spark, tablo, batch_id, wm_ms):
    """Pencere bitişi ≤ watermark olan satırları kesinleştirir (boş yığında da çağrılır).
    Dayanak: k yığınında geç veri eşiği önceki watermark, durum atma eşiği wm_k; yani k'dan sonra
    bitişi ≤ wm_k olan pencereye güncelleme gelemez. Kesinleşmiş satır koşul dışı kalır → idempotent."""
    wm = datetime.fromtimestamp(wm_ms / 1000, tz=timezone.utc)
    sonuc = spark.sql(f"""
        UPDATE delta.`{tablo}`
        SET alarm_durumu = CASE WHEN alarm THEN 'kesin'
                                WHEN ilk_alarm_zamani IS NOT NULL THEN 'geri_cekildi' END,
            kesinlesme_zamani = current_timestamp(),
            kesinlesme_batch_id = {int(batch_id)}
        WHERE kesinlesme_zamani IS NULL
          AND tarih <= DATE '{wm:%Y-%m-%d}'
          AND pencere_bitis <= TIMESTAMP '{wm:%Y-%m-%d %H:%M:%S.%f}'""").first()
    return int(sonuc["num_affected_rows"]) if sonuc is not None else 0


def s1_delta(a, ilerleme, y):
    def yaz(df, batch_id):
        t0 = time.time()
        spark = df.sparkSession
        df = s1_zenginlestir(df, batch_id, a).persist()
        satir = df.count()
        alarm = df.filter("alarm").count() if satir else 0
        if satir:
            upsert(df, y["alarm"], "s1_yeni", ilk_deger_korunan=ILK_DEGER_KORUNAN)
            # MERGE commit edildi, yığın henüz commit edilmedi (yeniden başlatma deneyi bu anı izler).
            ilerleme.yaz("asama", sorgu="akis_alarm", asama="merge_bitti", batch=batch_id, satir=satir)
        df.unpersist()
        # Kesinleştirme veri içermeyen yığında da çalışır: watermark yalnızca yeni veriyle değil,
        # veri gelmeyen yığında da ilerleyebilir.
        t1 = time.time()
        wm_ms = yigin_watermark_ms(spark, f"{y['kok']}akis_alarm/", batch_id)
        kesinlesen = kesinlestir(spark, y["alarm"], batch_id, wm_ms) if wm_ms and wm_ms > 0 else 0
        ilerleme.yaz("cikti", sorgu="akis_alarm", batch=batch_id, satir=satir, alarm=alarm,
                     yazma_ms=int((t1 - t0) * 1000), watermark_ms=wm_ms, kesinlesen=kesinlesen,
                     kesinlestirme_ms=int((time.time() - t1) * 1000), bitis=simdi())
    return yaz


def s2_delta(a, ilerleme, y):
    def yaz(df, batch_id):
        t0 = time.time()
        df = df.select("*",
                       F.lit(batch_id).cast("bigint").alias("batch_id"),
                       F.current_timestamp().alias("guncelleme_zamani"),
                       F.to_date("pencere_baslangic").alias("tarih")).persist()
        satir = df.count()
        yazilan_ilk10 = 0
        if satir:
            upsert(df, y["yol"], "s2_yeni")
            # update modunda yığında yalnızca değişen yollar vardır; ilk 10, etkilenen pencerelerin
            # BÜTÜN yollarından yeniden hesaplanır ve o pencereler tabloda değiştirilir.
            etkilenen = df.select(F.col("tarih").cast("string").alias("t"),
                                  F.col("pencere_baslangic").cast("string").alias("p")).distinct().collect()
            tarihler = ", ".join(f"DATE '{t}'" for t in sorted({s["t"] for s in etkilenen}))
            kosul = (f"tarih IN ({tarihler}) AND "
                     f"pencere_baslangic IN ({zaman_listesi(sorted({s['p'] for s in etkilenen}))})")
            ilk10 = (en_yavas_on(df.sparkSession.read.format("delta").load(y["yol"]).filter(kosul), a)
                     .select("pencere_baslangic", "pencere_bitis", "yol", "istek", "sira", "ort_sure_ms",
                             "p95_sure_ms", "ort_bayt", "batch_id", "guncelleme_zamani", "tarih")
                     .coalesce(1).persist())
            yazilan_ilk10 = ilk10.count()
            ilk10.write.format("delta").mode("overwrite").option("replaceWhere", kosul).save(y["yavas"])
            ilk10.unpersist()
        df.unpersist()
        ilerleme.yaz("cikti", sorgu="akis_yavas_yol", batch=batch_id, satir=satir, ilk10_satir=yazilan_ilk10,
                     yazma_ms=int((time.time() - t0) * 1000), bitis=simdi())
    return yaz


# ═══════════════════════════════════════════ yalnızca yeniden başlatma deneyi
def olay_duz_ekleme(a, ilerleme, y):
    """Karşıtlık: dosya sink'i yerine foreachBatch + düz append. batchId kullanılmaz, yazım idempotent
    DEĞİLDİR: yazımdan sonra, commit'ten önce çökülürse yığın yeniden çalışır ve satırlar ikilenir."""
    def yaz(df, batch_id):
        df = df.persist()
        satir = df.count()
        if satir:
            df.write.mode("append").partitionBy("tarih").parquet(y["olay"])
            ilerleme.yaz("asama", sorgu="olaylar", asama="olay_yazildi", batch=batch_id, satir=satir)
            time.sleep(a.yazma_sonrasi_bekle_sn)
        df.unpersist()
    return yaz


def bekletme_filtresi(df, isaret, sn):
    """Dosya sink'inin yarım yazım anını açar: işaret dosyası varsa 0 numaralı yazma görevi BİR KEZ uyur.
    Öteki görevler Parquet dosyalarını yazar; _spark_metadata kaydı ise bütün görevleri bekler.
    Satır elemez, şemayı değiştirmez; işaret dosyası yokken etkisizdir."""
    def gecir(_):
        from pyspark import TaskContext
        if TaskContext.get().partitionId() == 0 and os.path.exists(isaret):
            try:
                with open(isaret + ".bekliyor", "x") as f:
                    f.write(str(time.time()))
            except FileExistsError:
                return True
            time.sleep(sn)
        return True
    # asNondeterministic: Catalyst süzgeci tekilleştirmenin (shuffle'ın) altına itemesin.
    return df.filter(F.udf(gecir, "boolean").asNondeterministic()(F.col("yol")))


# ═══════════════════════════════════════════ konsol yazıcıları (yalnızca geliştirme)
EKRAN = threading.Lock()


def tablo_metni(satirlar, sutunlar):
    def bicim(v):
        if isinstance(v, float):
            return f"{v:.4f}"
        if isinstance(v, datetime):
            return v.strftime("%H:%M:%S")
        return str(v)
    veri = [[bicim(s[c]) for c in sutunlar] for s in satirlar]
    en = [max([len(c)] + [len(v[i]) for v in veri]) for i, c in enumerate(sutunlar)]
    return "\n".join("  ".join(v.ljust(en[i]) for i, v in enumerate(satir)) for satir in [list(sutunlar)] + veri)


def bas(baslik, govde):
    with EKRAN:
        print(f"\n── {baslik}\n{govde}", flush=True)


def s1_konsol(a, ilerleme):
    def yaz(df, batch_id):
        t0 = time.time()
        df = s1_zenginlestir(df, batch_id, a).persist()
        satir = df.count()
        if satir:
            alarmlar = df.filter("alarm")
            n_alarm = alarmlar.count()
            ornek = (alarmlar if n_alarm else df).orderBy(
                F.desc("hata_orani") if n_alarm else F.desc("istek"), "pencere_baslangic", "yol").limit(10).collect()
            bas(f"S1 yığın {batch_id}: güncellenen (pencere, yol) {satir} · alarm {n_alarm} "
                f"(eşik {a.esik}, en az {a.min_istek} istek) · {'alarm satırları' if n_alarm else 'en yoğun satırlar'} (UTC)",
                tablo_metni(ornek, ["pencere_baslangic", "pencere_bitis", "yol", "istek", "hata_5xx",
                                    "hata_orani", "alarm"]))
        else:
            n_alarm = 0
        df.unpersist()
        ilerleme.yaz("cikti", sorgu="akis_alarm", batch=batch_id, satir=satir, alarm=n_alarm,
                     yazma_ms=int((time.time() - t0) * 1000), bitis=simdi())
    return yaz


def s2_konsol(a, ilerleme):
    def yaz(df, batch_id):
        t0 = time.time()
        df = df.persist()
        satir = df.count()
        if satir:
            # Geliştirme görünümü: yalnızca BU yığında güncellenen yollar arasında sıralar.
            # Tam sıralama --cikti s3 dalındaki akis_yavas_yol tablosundadır.
            satirlar = en_yavas_on(df, a).orderBy("pencere_baslangic", "sira").collect()
            for bas_zamani in sorted({s["pencere_baslangic"] for s in satirlar}):
                grup = [s for s in satirlar if s["pencere_baslangic"] == bas_zamani]
                bas(f"S2 yığın {batch_id}: pencere {bas_zamani:%H:%M}-{grup[0]['pencere_bitis']:%H:%M} UTC · "
                    f"en yavaş {len(grup)} yol (bu yığında güncellenenler arasında)",
                    tablo_metni(grup, ["sira", "yol", "istek", "ort_sure_ms", "p95_sure_ms", "ort_bayt"]))
        df.unpersist()
        ilerleme.yaz("cikti", sorgu="akis_yavas_yol", batch=batch_id, satir=satir,
                     yazma_ms=int((time.time() - t0) * 1000), bitis=simdi())
    return yaz


def olay_konsol(ilerleme):
    def yaz(df, batch_id):
        t0 = time.time()
        # Durumlu operatör (tekilleştirme) bütün bölümlerde commit etsin diye yığın tamamen tüketilir.
        df = df.persist()
        df.count()
        satirlar = df.limit(5).collect()
        df.unpersist()
        if satirlar:
            bas(f"Olay akışı yığın {batch_id}: maskeli örnek (en fazla 5 satır)",
                tablo_metni(satirlar, ["olay_zamani", "ip_maskeli", "yontem", "yol", "durum", "bayt", "sure_ms"]))
        ilerleme.yaz("cikti", sorgu="olaylar", batch=batch_id, ornek=len(satirlar),
                     yazma_ms=int((time.time() - t0) * 1000), bitis=simdi())
    return yaz


# ═══════════════════════════════════════════ Şablon 1
def log_akisi(a):
    sys.path.insert(0, "/kit/araclar")
    # Durum deposu RocksDB: tekilleştirme durumu hız × watermark ile büyür, sürücü belleği 1 GB.
    # Sağlayıcı ve shuffle.partitions (8) checkpoint oluştuktan sonra değiştirilemez.
    spark = (SparkSession.builder.appName(f"akis-{a.sablon}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.streaming.stateStore.providerClass",
                     "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
             # 3 sorgu × 32 okuma parçası varsayılan 64'lük Kafka tüketici önbelleğini aşıyor.
             .config("spark.kafka.consumer.cache.capacity", "128")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    kosu_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:4]
    ilerleme = Ilerleme(a.ilerleme_dosya, kosu_id)
    ilerleme.yaz("parametre", cikti=a.cikti, watermark_dk=a.watermark_dk, tetik_sn=a.tetik_sn, esik=a.esik,
                 min_istek=a.min_istek, min_bolum=a.min_bolum, max_offset=a.max_offset,
                 deney_etiketi=a.deney_etiketi, olay_yazimi=a.olay_yazimi,
                 yazma_sonrasi_bekle_sn=a.yazma_sonrasi_bekle_sn, olay_bekle_isareti=a.olay_bekle_isareti)
    spark.streams.addListener(dinleyici(ilerleme))
    print(f"koşu {kosu_id} · çıktı={a.cikti} · watermark={a.watermark_dk} dk · tetik={a.tetik_sn} s · "
          f"eşik={a.esik} · min_istek={a.min_istek} · minPartitions={a.min_bolum} · "
          f"maxOffsetsPerTrigger={a.max_offset}", flush=True)

    # Uyarı süresi (120 s) ile geç veri (10 dk) çelişir. update modu: pencere kapanmadan her
    # mikro-yığında ara sonuç çıkar, geç olay geldikçe aynı (pencere, yol) satırı güncellenir,
    # watermark geçince sonuç sabitlenir. Ödün: erken sonuç geçicidir.
    # append + kısa watermark reddedildi: geç olayları atar (kayıp 0 çiğnenir).
    tetik = f"{a.tetik_sn} seconds"

    def toplulastirma_sorgusu(df, ad, yazici, kok):
        return (df.writeStream.queryName(ad).outputMode("update").foreachBatch(yazici)
                .option("checkpointLocation", f"{kok}{ad}/")
                .trigger(processingTime=tetik).start())

    if a.cikti == "s3":
        # Teslim garantisi: offset + durum checkpoint'te, sink'ler idempotent (MERGE, replaceWhere)
        # ya da kendi işlem günlüğü olan dosya sink'i → uçtan uca tam-bir-kez ETKİSİ.
        y = yollar(a.deney_etiketi, a.sablon)
        kok = y["kok"]
        print(f"yollar: {y}", flush=True)
        tablolari_hazirla(spark, y)
        toplulastirma_sorgusu(s1_toplulastir(temiz_tekil_olaylar(spark, a)), "akis_alarm", s1_delta(a, ilerleme, y), kok)
        toplulastirma_sorgusu(s2_toplulastir(temiz_tekil_olaylar(spark, a)), "akis_yavas_yol", s2_delta(a, ilerleme, y), kok)
        olaylar = temiz_tekil_olaylar(spark, a)
        if a.olay_bekle_isareti:
            olaylar = bekletme_filtresi(olaylar, a.olay_bekle_isareti, a.olay_bekle_sn)
        yazim = olay_ciktisi(olaylar).writeStream.queryName("olaylar").outputMode("append")
        if a.olay_yazimi == "dosya":
            yazim = yazim.format("parquet").partitionBy("tarih").option("path", y["olay"])
        else:
            yazim = yazim.foreachBatch(olay_duz_ekleme(a, ilerleme, y))
        yazim.option("checkpointLocation", f"{kok}olaylar/").trigger(processingTime=tetik).start()
    else:
        # Konsol yalnızca denemeler içindir: checkpoint her koşuda yeni bir /tmp klasörü,
        # yani kalınan yer SAKLANMAZ.
        kok = f"/tmp/akis_konsol/{kosu_id}/"
        toplulastirma_sorgusu(s1_toplulastir(temiz_tekil_olaylar(spark, a)), "akis_alarm", s1_konsol(a, ilerleme), kok)
        toplulastirma_sorgusu(s2_toplulastir(temiz_tekil_olaylar(spark, a)), "akis_yavas_yol", s2_konsol(a, ilerleme), kok)
        (olay_ciktisi(temiz_tekil_olaylar(spark, a)).writeStream.queryName("olaylar")
         .outputMode("append").foreachBatch(olay_konsol(ilerleme))
         .option("checkpointLocation", f"{kok}olaylar/")
         .trigger(processingTime=tetik).start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    arg = argumanlar()
    if arg.sablon == "log":
        log_akisi(arg)
    else:
        kit_akisi(arg)
