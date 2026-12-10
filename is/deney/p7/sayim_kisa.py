import sys; sys.path.insert(0,"/kit/araclar"); sys.path.insert(0,"/kit/arama_pano")
from ortak import ES_ADRES, MONGO_ADRES
import sozlesme as S
from elasticsearch import Elasticsearch
from pymongo import MongoClient
es=Elasticsearch(ES_ADRES); es.indices.refresh(index="web-loglari-*,log-alarmlar-*,log-yavas-yollar-*", ignore_unavailable=True)
c=lambda d,q=None: es.count(index=d,query=q,ignore_unavailable=True,allow_no_indices=True)["count"]
db=MongoClient(MONGO_ADRES)[S.MONGO_DB]
asama=es.search(index="log-alarmlar-*",size=0,aggs={"a":{"terms":{"field":"alarm_asamasi","missing":"yok"}}})["aggregations"]["a"]["buckets"]
print(f"ES olay {c('web-loglari-*',{'term':{'kaynak':'akis'}})} · alarm {c('log-alarmlar-*')} · yavas {c('log-yavas-yollar-*')} · Mongo alarm {db[S.MONGO_CANLI_ALARMLAR].count_documents({})} · yavas {db[S.MONGO_YAVAS_YOLLAR].count_documents({})} · aşamalar ES {{{', '.join(str(b['key'])+':'+str(b['doc_count']) for b in asama)}}}")
