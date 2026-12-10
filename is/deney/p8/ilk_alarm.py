# -*- coding: utf-8 -*-
"""K2: akis_alarm Delta kopyalarından (yerel) :X0 patlaması için ilk ön alarm gecikmesi (akis_kontrol OOM verdiğinde)."""
import sys
from datetime import datetime
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("ilk-alarm").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
for etiket, x0 in [a.split("=") for a in sys.argv[1:]]:
    df = spark.read.format("delta").load(f"/kit/deney_cikti/p8/{etiket}/alarm")
    t0 = datetime.fromisoformat(x0)
    sel = df.filter((F.col("pencere_baslangic") <= F.lit(x0).cast("timestamp")) & (F.col("pencere_bitis") > F.lit(x0).cast("timestamp"))
                    & F.col("ilk_alarm_zamani").isNotNull() & (F.col("ilk_alarm_zamani") >= F.lit(x0).cast("timestamp")))
    r = sel.agg(F.min("ilk_alarm_zamani").alias("ilk"), F.count("*").alias("n")).first()
    sure = (r["ilk"] - t0).total_seconds() if r["ilk"] else None
    print(f"ILK_ON_ALARM etiket={etiket} patlama={x0} ilk_on_alarm={r['ilk']} alarm_veren_pencere_yol={r['n']} gecikme_s={sure}")
