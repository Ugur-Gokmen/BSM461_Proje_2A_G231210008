# -*- coding: utf-8 -*-
"""Şablon 1 (Web sunucu logları) için ortak KVKK maskeleme ve veri kalitesi kuralları.

Hem saf Python betiklerinde (testler, Elasticsearch/analiz yardımcıları) hem de
PySpark işlerinde (toplu_is.py ve akis_iskelet.py) Python UDF yükü olmadan
doğrudan Catalyst ifadeleriyle çalışacak şekilde tasarlanmıştır.
"""
import re

ZORUNLU_ALANLAR = (
    "olay_zamani",
    "ip",
    "yontem",
    "yol",
    "durum",
    "bayt",
    "sure_ms",
    "ajan",
)

_IPV4_RE = re.compile(r"^(\d{1,3}\.\d{1,3}\.\d{1,3})\.\d{1,3}$")


def maskele_ip_python(ip):
    """KVKK uyumu için IPv4 adresinin son oktetini sıfırlar (a.b.c.0/24)."""
    if ip is None:
        return None
    metin = str(ip).strip()
    if not metin:
        return None
    eslesme = _IPV4_RE.match(metin)
    if eslesme:
        return f"{eslesme.group(1)}.0/24"
    return "gecersiz-ip"


def kayit_gecerli_mi_python(kayit):
    """Bir ham web log kaydının tüm zorunlu alanlara ve geçerli aralıklara sahip olup olmadığını döner."""
    if not isinstance(kayit, dict):
        return False
    for alan in ZORUNLU_ALANLAR:
        deger = kayit.get(alan)
        if deger is None:
            return False
        if isinstance(deger, str) and not deger.strip():
            return False

    if not _IPV4_RE.match(str(kayit["ip"]).strip()):
        return False

    try:
        durum = int(kayit["durum"])
        bayt = int(kayit["bayt"])
        sure_ms = float(kayit["sure_ms"])
    except (TypeError, ValueError):
        return False

    return 100 <= durum <= 599 and bayt >= 0 and sure_ms >= 0.0


def spark_log_semasi():
    """Ham JSON web logları için açık PySpark şeması (şema çıkarımı okumasını önler)."""
    from pyspark.sql import types as T

    return T.StructType(
        [
            T.StructField("olay_zamani", T.StringType(), True),
            T.StructField("ip", T.StringType(), True),
            T.StructField("yontem", T.StringType(), True),
            T.StructField("yol", T.StringType(), True),
            T.StructField("durum", T.IntegerType(), True),
            T.StructField("bayt", T.LongType(), True),
            T.StructField("sure_ms", T.DoubleType(), True),
            T.StructField("ajan", T.StringType(), True),
        ]
    )


def spark_boyut_semasi():
    """s3://ham/boyut/log/ip_bilgisi.csv boyut tablosu için açık PySpark şeması."""
    from pyspark.sql import types as T

    return T.StructType(
        [
            T.StructField("ip", T.StringType(), True),
            T.StructField("ulke", T.StringType(), True),
            T.StructField("kurum_turu", T.StringType(), True),
        ]
    )


def spark_temiz_kosul():
    """Catalyst üzerinde çalışan yerel Spark veri kalitesi filtresi (Python UDF kullanmaz)."""
    from pyspark.sql import functions as F

    return (
        F.col("olay_zamani").isNotNull()
        & F.col("ip").isNotNull()
        & F.col("ip").rlike(r"^\d{1,3}(\.\d{1,3}){3}$")
        & F.col("yontem").isNotNull()
        & (F.length(F.trim(F.col("yontem"))) > 0)
        & F.col("yol").isNotNull()
        & (F.length(F.trim(F.col("yol"))) > 0)
        & F.col("ajan").isNotNull()
        & (F.length(F.trim(F.col("ajan"))) > 0)
        & F.col("durum").isNotNull()
        & F.col("durum").between(100, 599)
        & F.col("bayt").isNotNull()
        & (F.col("bayt") >= 0)
        & F.col("sure_ms").isNotNull()
        & (F.col("sure_ms") >= 0.0)
    )


def spark_kvkk_maskele(df, ip_sutun="ip", tut_orijinal=False):
    """Spark DataFrame'de KVKK gereği ham IP yerine /24 maskeli ip_maskeli sütunu üretir."""
    from pyspark.sql import functions as F

    maskeli_df = df.withColumn(
        "ip_maskeli",
        F.when(
            F.col(ip_sutun).isNotNull() & F.col(ip_sutun).rlike(r"^\d{1,3}(\.\d{1,3}){3}$"),
            F.regexp_replace(F.col(ip_sutun), r"\.\d+$", ".0/24"),
        ).otherwise(F.lit(None).cast("string")),
    )
    if not tut_orijinal and ip_sutun in maskeli_df.columns:
        maskeli_df = maskeli_df.drop(ip_sutun)
    return maskeli_df
