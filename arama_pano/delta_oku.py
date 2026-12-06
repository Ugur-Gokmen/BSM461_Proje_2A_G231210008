# -*- coding: utf-8 -*-
"""S3'teki bir Delta Lake tablosunun GÜNCEL sürümünü Spark olmadan okur (boto3 + pyarrow).

Neden: servis deposu yükleyicisi, ES yükleyicisi ve grafik betikleri `araclar` kapsayıcısında saf Python
ile çalışır. Delta tablosunun klasöründeki bütün Parquet dosyalarını okumak YANLIŞ olur: overwrite ile
eskiyen dosyalar silinmez, yalnızca _delta_log'da "remove" olarak işaretlenir. Bu modül _delta_log'u
(checkpoint + JSON commit'ler) baştan oynatıp yalnızca canlı ("add" edilmiş, "remove" edilmemiş)
dosyaları okur; bölüm (partition) sütunlarını da partitionValues'tan geri ekler.

  from delta_oku import delta_tablo_oku
  tablo, surum = delta_tablo_oku("s3a://tablolar/log_ozet_saatlik")   # pyarrow.Table, int
"""
import io
import json
import os
import sys
from urllib.parse import unquote

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "araclar"))


def _kova_onek(yol):
    yol = yol.replace("s3a://", "").replace("s3://", "").rstrip("/")
    kova, _, onek = yol.partition("/")
    return kova, onek


def _listele(s3, kova, onek):
    for sayfa in s3.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
        for o in sayfa.get("Contents", []):
            yield o["Key"]


def canli_dosyalar(yol, s3=None):
    """(sürüm, [(göreli_yol, partitionValues), ...]) döner."""
    import pyarrow.parquet as pq
    if s3 is None:
        from ortak import s3 as s3_istemci
        s3 = s3_istemci()
    kova, onek = _kova_onek(yol)
    log = f"{onek}/_delta_log/"
    anahtarlar = sorted(_listele(s3, kova, log))
    if not anahtarlar:
        raise FileNotFoundError(f"Delta tablosu değil ya da yok: {yol}")

    canli, baslangic = {}, -1
    if log + "_last_checkpoint" in anahtarlar:
        cp = json.loads(s3.get_object(Bucket=kova, Key=log + "_last_checkpoint")["Body"].read())
        baslangic = int(cp["version"])
        parcalar = [k for k in anahtarlar if k.startswith(f"{log}{baslangic:020d}.checkpoint") and k.endswith(".parquet")]
        for k in parcalar:
            t = pq.read_table(io.BytesIO(s3.get_object(Bucket=kova, Key=k)["Body"].read()), columns=["add"])
            for ek in t.column("add").to_pylist():
                if ek:
                    canli[unquote(ek["path"])] = dict(ek.get("partitionValues") or {})

    surum = baslangic
    for k in anahtarlar:
        ad = k[len(log):]
        if not (ad.endswith(".json") and ad[:20].isdigit()):
            continue
        v = int(ad[:20])
        if v <= baslangic:
            continue
        surum = max(surum, v)
        for satir in s3.get_object(Bucket=kova, Key=k)["Body"].read().decode("utf-8").splitlines():
            if not satir.strip():
                continue
            e = json.loads(satir)
            if "add" in e:
                canli[unquote(e["add"]["path"])] = dict(e["add"].get("partitionValues") or {})
            elif "remove" in e:
                canli.pop(unquote(e["remove"]["path"]), None)
    return surum, sorted(canli.items())


def delta_tablo_oku(yol, sutunlar=None, filtre_bolum=None, s3=None):
    """Delta tablosunun güncel hâlini pyarrow.Table olarak döner: (tablo, sürüm).
    filtre_bolum: {"tarih": {"2026-11-18", ...}} gibi bölüm budaması (yalnızca o dosyalar okunur)."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    if s3 is None:
        from ortak import s3 as s3_istemci
        s3 = s3_istemci()
    kova, onek = _kova_onek(yol)
    surum, dosyalar = canli_dosyalar(yol, s3)
    parcalar = []
    for goreli, bolum in dosyalar:
        if filtre_bolum and any(bolum.get(k) not in v for k, v in filtre_bolum.items()):
            continue
        veri = s3.get_object(Bucket=kova, Key=f"{onek}/{goreli}")["Body"].read()
        okunacak = [c for c in sutunlar if c not in bolum] if sutunlar else None
        t = pq.read_table(io.BytesIO(veri), columns=okunacak)
        for k, deger in bolum.items():
            if sutunlar is None or k in sutunlar:
                t = t.append_column(k, pa.array([deger] * t.num_rows, pa.string()))
        parcalar.append(t)
    if not parcalar:
        return pa.table({}), surum
    return pa.concat_tables(parcalar, promote_options="default"), surum


def bolum_degerleri(yol, anahtar, s3=None):
    """Tablodaki bir bölüm sütununun (ör. tarih) farklı değerleri, sıralı."""
    _, dosyalar = canli_dosyalar(yol, s3)
    return sorted({b.get(anahtar) for _, b in dosyalar if anahtar in b})
