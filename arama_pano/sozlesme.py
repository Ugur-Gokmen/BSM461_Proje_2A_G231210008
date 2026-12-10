# -*- coding: utf-8 -*-
"""Şablon 1 — Elasticsearch indeks adları ve MongoDB koleksiyon şeması SÖZLEŞMESİ (Kişi 3 → Kişi 2).

Bu dosya, akış (is/akis_iskelet.py) ve toplu (is/toplu_is.py) işlerinin Elasticsearch ve MongoDB'ye
yazarken kullanacağı TEK KAYNAKTIR: indeks/koleksiyon adları, alan adları ve belge kimliği (_id)
kuralları burada tanımlıdır. Ayrıntılı açıklama: arama_pano/SOZLESME.md

Bağımlılık yoktur (saf Python); Spark sütun yardımcıları pyspark'ı yalnızca çağrıldıklarında içe aktarır.
Kullanım (Spark işinden):
    import sys; sys.path.insert(0, "/kit/arama_pano")
    import sozlesme as S
"""
import hashlib
import re
from datetime import datetime, timezone

# ─────────────────────────────────────────────────────────── Elasticsearch
ES_LOG_ONEK = "web-loglari"          # ham/maskeli web logları      → web-loglari-YYYY.MM.DD (günlük)
ES_ALARM_ONEK = "log-alarmlar"       # Akış Sorusu 1: 5xx alarmları  → log-alarmlar-YYYY.MM   (aylık)
ES_YAVAS_ONEK = "log-yavas-yollar"   # Akış Sorusu 2: en yavaş 10 yol → log-yavas-yollar-YYYY.MM (aylık)

ES_LOG_DESEN = ES_LOG_ONEK + "-*"            # Kibana veri görünümü / sorgu deseni
ES_ALARM_DESEN = ES_ALARM_ONEK + "-*"
ES_YAVAS_DESEN = ES_YAVAS_ONEK + "-*"

ES_LOG_PIPELINE = "web-loglari-hazirla"      # indeks şablonunda default_pipeline olarak tanımlı

# web-loglari-* belgesinde YAZARIN göndermesi gereken alanlar (gerisini ingest pipeline üretir)
ES_LOG_ALANLAR = (
    "olay_id",       # keyword  · zorunlu · olay_id_hesapla() ile; _id ile aynı
    "olay_zamani",   # date     · zorunlu · ISO-8601 UTC (ör. 2026-12-05T11:43:06.676Z)
    "ip_maskeli",    # keyword  · zorunlu · KVKK: a.b.c.0/24 (ham IP ASLA gönderilmez)
    "yontem",        # keyword  · zorunlu
    "yol",           # keyword  · zorunlu · ham yol (/urun/123)
    "durum",         # short    · zorunlu
    "bayt",          # long     · zorunlu
    "sure_ms",       # float    · zorunlu
    "ajan",          # text+keyword · zorunlu
    "kaynak",        # keyword  · zorunlu · "akis" | "toplu" | "ornek"
    "islem_zamani",  # date     · isteğe bağlı · Kafka timestamp (gecikme analizi için)
    "ulke",          # keyword  · isteğe bağlı · ip_bilgisi.csv join'i yapıldıysa
    "kurum_turu",    # keyword  · isteğe bağlı · ip_bilgisi.csv join'i yapıldıysa
)
# Pipeline'ın eklediği alanlar: yol_sablon, durum_sinifi, ip_ag, bot_mu, es_alinma_zamani

ES_ALARM_ALANLAR = (
    "alarm_id", "pencere_baslangic", "pencere_bitis", "yol", "toplam_istek",
    "hata_5xx_sayisi", "hata_orani", "esik", "alarm_durumu", "parti_id", "yazilma_zamani",
)
ES_YAVAS_ALANLAR = (
    "kayit_id", "pencere_baslangic", "pencere_bitis", "sira", "yol", "istek_sayisi",
    "ort_sure_ms", "p95_sure_ms", "toplam_bayt", "ort_bayt", "parti_id", "yazilma_zamani",
)

ALARM_VAR = "ALARM"
ALARM_YOK = "NORMAL"

# Kişi 2 eki (akış işi ön / kesin alarm ayrımı): isteğe bağlı iki alan; zorunlu değildir, mevcut belgeler geçerli kalır.
#   alarm_asamasi      "on"  = pencere henüz kesinleşmedi (geçici) · "kesin" = kesinleşti, koşul sürüyor ·
#                      "geri_cekildi" = kesinleşti, ön alarm vardı ama koşul artık yok
#   kesinlesme_zamani  pencerenin kesinleştiği an (aşama "on" iken yoktur)
# alarm_durumu ("ALARM"/"NORMAL") aynen kalır: "ALARM" ⇔ aşama "on" ya da "kesin".
ES_ALARM_ISTEGE_BAGLI = ("alarm_asamasi", "kesinlesme_zamani")
ALARM_ASAMALARI = ("on", "kesin", "geri_cekildi")

# ─────────────────────────────────────────────────────────── MongoDB
MONGO_DB = "bsm461"
MONGO_CANLI_ALARMLAR = "canli_alarmlar"      # Akış Sorusu 1 (Kişi 2 yazar)
MONGO_YAVAS_YOLLAR = "yavas_yollar"          # Akış Sorusu 2 (Kişi 2 yazar)
MONGO_SAATLIK_ANALIZ = "saatlik_analiz"      # Toplu Soru 1  (Kişi 1 çıktısı, Kişi 3 yükler)
MONGO_YOL_SAGLIK = "yol_saglik_ozeti"        # Toplu Soru 2  (Kişi 1 çıktısı, Kişi 3 yükler)


# ─────────────────────────────────────────────────────────── yardımcılar
def _zaman(deger):
    """str (ISO-8601) / datetime → UTC'ye çevrilmiş, saat dilimi bilgili datetime."""
    if isinstance(deger, datetime):
        return deger.replace(tzinfo=timezone.utc) if deger.tzinfo is None else deger.astimezone(timezone.utc)
    metin = str(deger).strip().replace("Z", "+00:00")
    # Python 3.10 (Spark kapsayıcısı) kesirli saniyeyi yalnızca 3 ya da 6 haneyle okur → 6 haneye tamamla
    metin = _KESIR_RE.sub(lambda m: "." + (m.group(1) + "000000")[:6], metin)
    return _zaman(datetime.fromisoformat(metin))


_KESIR_RE = re.compile(r"\.(\d+)(?=[+-]\d\d:\d\d$|$)")


def iso(deger):
    """Elasticsearch'e yazılacak zaman: milisaniyeli ISO-8601 UTC."""
    return _zaman(deger).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def epoch_ms(deger):
    return int(round(_zaman(deger).timestamp() * 1000))


def es_indeks_adi(onek, zaman):
    """web-loglari → günlük, diğerleri → aylık indeks adı (olayın kendi zamanına göre, UTC)."""
    z = _zaman(zaman)
    return f"{onek}-{z:%Y.%m.%d}" if onek == ES_LOG_ONEK else f"{onek}-{z:%Y.%m}"


def olay_id_hesapla(olay_zamani, ip_maskeli, yontem, yol, durum, bayt, sure_ms, ajan):
    """Deterministik olay kimliği (ES _id). Üreticinin TEKRAR gönderdiği olay aynı kimliği alır →
    ES'e ikinci yazım yeni belge açmaz, aynı belgenin üzerine yazar (idempotent sink).

    KVKK: girdide ham IP yerine maskeli IP vardır; böylece kimlikten IP geri çözülemez.
    Biçim Spark tarafındaki spark_olay_id_sutunu() ile birebir aynıdır (testler/test_sozlesme.py).
    """
    parca = [
        str(epoch_ms(olay_zamani)), str(ip_maskeli), str(yontem), str(yol),
        str(int(durum)), str(int(bayt)), f"{float(sure_ms):.3f}", str(ajan),
    ]
    return hashlib.sha256("|".join(parca).encode("utf-8")).hexdigest()[:32]


def alarm_id_hesapla(yol, pencere_baslangic):
    """canli_alarmlar._id ve log-alarmlar _id: aynı (yol, pencere) her zaman aynı belge."""
    return f"{yol}|{iso(pencere_baslangic)}"


def yavas_kayit_id(pencere_baslangic, sira):
    return f"{iso(pencere_baslangic)}|{int(sira):02d}"


def saatlik_id(tr_saat, kurum_turu):
    """saatlik_analiz._id (Toplu Soru 1)."""
    return f"{int(tr_saat):02d}|{kurum_turu}"


def yol_saglik_id(yol, yontem, ulke, kurum_turu):
    """yol_saglik_ozeti._id (Toplu Soru 2)."""
    return f"{yol}|{yontem}|{ulke}|{kurum_turu}"


def maskele_ip(ip):
    """araclar/kvkk_ve_kalite.py ile aynı kural (tekrar yazmamak için oradan alınır)."""
    import sys, os
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "araclar"))
    from kvkk_ve_kalite import maskele_ip_python
    return maskele_ip_python(ip)


# ─────────────────────────────────────────────────────────── belge üreticiler (Python)
def es_log_belgesi(kayit, kaynak="akis"):
    """Temiz bir ham log kaydından (dict) ES bulk eylemi üretir. Ham 'ip' varsa burada maskelenir.
    Dönüş: {"_index", "_id", "_source"} — elasticsearch.helpers.bulk'a doğrudan verilebilir."""
    ip_maskeli = kayit.get("ip_maskeli") or maskele_ip(kayit.get("ip"))
    kaynak_belge = {
        "olay_zamani": iso(kayit["olay_zamani"]),
        "ip_maskeli": ip_maskeli,
        "yontem": kayit["yontem"],
        "yol": kayit["yol"],
        "durum": int(kayit["durum"]),
        "bayt": int(kayit["bayt"]),
        "sure_ms": float(kayit["sure_ms"]),
        "ajan": kayit["ajan"],
        "kaynak": kaynak,
    }
    for alan in ("islem_zamani",):
        if kayit.get(alan) is not None:
            kaynak_belge[alan] = iso(kayit[alan])
    for alan in ("ulke", "kurum_turu"):
        if kayit.get(alan) is not None:
            kaynak_belge[alan] = kayit[alan]
    oid = olay_id_hesapla(kaynak_belge["olay_zamani"], ip_maskeli, kaynak_belge["yontem"], kaynak_belge["yol"],
                          kaynak_belge["durum"], kaynak_belge["bayt"], kaynak_belge["sure_ms"], kaynak_belge["ajan"])
    kaynak_belge["olay_id"] = oid
    return {"_index": es_indeks_adi(ES_LOG_ONEK, kaynak_belge["olay_zamani"]), "_id": oid, "_source": kaynak_belge}


def alarm_belgesi(satir, esik, parti_id=None):
    """Akış Sorusu 1 satırı → (mongo_filtre, mongo_belge, es_eylemi).
    satir: pencere_baslangic, pencere_bitis, yol, toplam_istek, hata_5xx_sayisi (dict / Row.asDict())."""
    toplam = int(satir["toplam_istek"])
    hata = int(satir["hata_5xx_sayisi"])
    oran = (hata / toplam) if toplam else 0.0
    simdi = datetime.now(timezone.utc)
    _id = alarm_id_hesapla(satir["yol"], satir["pencere_baslangic"])
    belge = {
        "yol": satir["yol"],
        "pencere_baslangic": _zaman(satir["pencere_baslangic"]),
        "pencere_bitis": _zaman(satir["pencere_bitis"]),
        "toplam_istek": toplam,
        "hata_5xx_sayisi": hata,
        "hata_orani": round(oran, 6),
        "esik": float(esik),
        "alarm_durumu": ALARM_VAR if oran >= esik else ALARM_YOK,
        "parti_id": parti_id,
        "yazilma_zamani": simdi,
    }
    es_kaynak = {k: (iso(v) if isinstance(v, datetime) else v) for k, v in belge.items()}
    es_kaynak["alarm_id"] = _id
    es_eylem = {"_index": es_indeks_adi(ES_ALARM_ONEK, belge["pencere_baslangic"]), "_id": _id, "_source": es_kaynak}
    return {"_id": _id}, belge, es_eylem


def yavas_yollar_belgesi(pencere_baslangic, pencere_bitis, satirlar, parti_id=None):
    """Akış Sorusu 2 — bir pencerenin en yavaş 10 yolu → (mongo_filtre, mongo_belge, es_eylemleri).
    satirlar: yol, istek_sayisi, ort_sure_ms, p95_sure_ms, toplam_bayt alanlı, p95'e göre SIRALI liste."""
    simdi = datetime.now(timezone.utc)
    yollar = []
    for i, s in enumerate(satirlar[:10], start=1):
        istek = int(s["istek_sayisi"])
        toplam_bayt = int(s["toplam_bayt"])
        yollar.append({
            "sira": i, "yol": s["yol"], "istek_sayisi": istek,
            "ort_sure_ms": round(float(s["ort_sure_ms"]), 2),
            "p95_sure_ms": round(float(s["p95_sure_ms"]), 2),
            "toplam_bayt": toplam_bayt,
            "ort_bayt": round(toplam_bayt / istek, 2) if istek else 0.0,
        })
    _id = iso(pencere_baslangic)
    belge = {
        "pencere_baslangic": _zaman(pencere_baslangic), "pencere_bitis": _zaman(pencere_bitis),
        "yollar": yollar, "parti_id": parti_id, "yazilma_zamani": simdi,
    }
    es_eylemler = []
    for y in yollar:
        kid = yavas_kayit_id(pencere_baslangic, y["sira"])
        es_eylemler.append({
            "_index": es_indeks_adi(ES_YAVAS_ONEK, pencere_baslangic), "_id": kid,
            "_source": {"kayit_id": kid, "pencere_baslangic": iso(pencere_baslangic),
                        "pencere_bitis": iso(pencere_bitis), "parti_id": parti_id,
                        "yazilma_zamani": iso(simdi), **y},
        })
    return {"_id": _id}, belge, es_eylemler


# ─────────────────────────────────────────────────────────── Spark yardımcıları
def spark_olay_id_sutunu(zaman_sutun="olay_zamani", ip_maskeli_sutun="ip_maskeli"):
    """olay_id_hesapla() ile birebir aynı değeri üreten Spark ifadesi (Python UDF yok).
    zaman_sutun TimestampType olmalıdır (F.to_timestamp sonrası)."""
    from pyspark.sql import functions as F
    return F.substring(F.sha2(F.concat_ws(
        "|",
        F.expr(f"CAST(unix_millis(`{zaman_sutun}`) AS STRING)"),
        F.col(ip_maskeli_sutun).cast("string"),
        F.col("yontem").cast("string"),
        F.col("yol").cast("string"),
        F.col("durum").cast("int").cast("string"),
        F.col("bayt").cast("long").cast("string"),
        F.format_string("%.3f", F.col("sure_ms").cast("double")),
        F.col("ajan").cast("string"),
    ), 256), 1, 32)
