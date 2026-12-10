import sys; sys.path.insert(0,"/kit/araclar"); sys.path.insert(0,"/kit/arama_pano")
from ortak import s3, ES_ADRES, MONGO_ADRES
import sozlesme as S
from elasticsearch import Elasticsearch
from pymongo import MongoClient
c=s3()
for k,p in (("islenmis","_checkpoint/log/"),("islenmis","akis/log/"),("tablolar","akis_alarm/"),("tablolar","akis_yavas_yol/"),("tablolar","akis_yol_gecikme/")):
    n=0
    for sayfa in c.get_paginator("list_objects_v2").paginate(Bucket=k,Prefix=p):
        ks=[{"Key":o["Key"]} for o in sayfa.get("Contents",[])]
        if ks: c.delete_objects(Bucket=k,Delete={"Objects":ks}); n+=len(ks)
    print("silindi",k,p,n)
es=Elasticsearch(ES_ADRES)
for d in ("web-loglari-*","log-alarmlar-*","log-yavas-yollar-*"):
    for ad in list(es.indices.get(index=d, ignore_unavailable=True, allow_no_indices=True)):
        es.indices.delete(index=ad); print("ES indeks silindi", ad)
print("ES indeks kalan:", [i for i in es.indices.get(index="*", ignore_unavailable=True) if not i.startswith(".")])
db=MongoClient(MONGO_ADRES)[S.MONGO_DB]
for k in (S.MONGO_CANLI_ALARMLAR,S.MONGO_YAVAS_YOLLAR): print("mongo sil",k,db[k].delete_many({}).deleted_count)
