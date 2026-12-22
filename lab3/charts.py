import csv, json, collections, matplotlib
matplotlib.use("Agg"); import matplotlib.pyplot as plt
import os
U=os.path.join(os.path.dirname(os.path.abspath(__file__)), "results") + "/"
plt.rcParams.update({"font.size":10,"axes.spines.top":False,"axes.spines.right":False})
d=collections.defaultdict(list)
for r in csv.DictReader(open(U+"latency_raw.csv")): d[r["query"]].append(float(r["ms"]))
C={"wide":"#8a8f98","day":"#2a6fdb","session":"#e08a1e","summary":"#2e9e5b","filter":"#c0392b","mv":"#2e9e5b"}
N={"wide":"Simple (wide)","day":"Daily (by_day)","session":"Session (by_session)","summary":"daily_summary","filter":"ALLOW FILTERING","mv":"Materialized View"}
# 1 boxplots read
fig,axs=plt.subplots(1,3,figsize=(10,3.4),sharey=False)
for ax,(q,t) in zip(axs,[("latest","Останні 100 записів"),("range","Діапазон 6 годин"),("aggregate","Добова агрегація")]):
    keys=[k for k in ["wide","day","session","summary"] if f"{q}/{k}" in d]
    bp=ax.boxplot([d[f"{q}/{k}"] for k in keys],patch_artist=True,widths=0.6,showfliers=True,flierprops=dict(markersize=3))
    for p,k in zip(bp["boxes"],keys): p.set_facecolor(C[k]); p.set_alpha(.8)
    for m in bp["medians"]: m.set_color("black")
    ax.set_xticks(range(1,len(keys)+1)); ax.set_xticklabels([N[k].split(" ")[0] if k!="summary" else "Summary" for k in keys],fontsize=9)
    ax.set_title(t,fontsize=10); ax.set_ylabel("мс" if q=="latest" else ""); ax.set_ylim(0,None)
fig.suptitle("Розподіл затримки читання (50 повторів, EV001)",fontsize=11); fig.tight_layout(); fig.savefig("fig/read_box.png",dpi=160)
# 2 percentile bars
s=json.load(open(U+"latency_summary.json"))["summary"]
rows=[("latest","wide"),("latest","day"),("latest","session"),("range","wide"),("range","day"),("range","session"),("aggregate","wide"),("aggregate","day"),("aggregate","session"),("aggregate","summary")]
lab=[f"{q}\n{k}" for q,k in rows]
fig,ax=plt.subplots(figsize=(10,3.4)); import numpy as np; x=np.arange(len(rows)); w=.27
for i,(p,c) in enumerate([("p50_ms","#9cc0f5"),("p95_ms","#2a6fdb"),("p99_ms","#1d3f80")]):
    ax.bar(x+(i-1)*w,[s[f"{q}/{k}"][p] for q,k in rows],w,label=p[:3],color=c)
ax.axhline(20,ls="--",color="#c0392b",lw=1); ax.text(9.5,19,"ціль p95 < 20 мс",ha="right",va="top",color="#c0392b",fontsize=8)
ax.set_xticks(x); ax.set_xticklabels(lab,fontsize=8); ax.set_ylabel("мс"); ax.legend(frameon=False,ncol=3); ax.set_ylim(0,6)
ax.set_title("p50 / p95 / p99 затримки читання за схемами (усі значення нижче цілі p95 < 20 мс)",fontsize=10)
ax.lines[0].remove(); ax.texts[0].remove()
fig.tight_layout(); fig.savefig("fig/read_pct.png",dpi=160)
# 3 MV
fig,ax=plt.subplots(figsize=(6.5,3)); qs=[("status","Доступні станції\n(status='available')"),("connector","Тип роз'єму\n(connector='CCS')")]
x=np.arange(2)
for i,k in enumerate(["filter","mv"]):
    v=[s[f"{q}/{k}"]["mean_ms"] for q,_ in qs]; b=ax.bar(x+(i-.5)*.35,v,.35,color=C[k],label=N[k])
    for xx,vv in zip(x+(i-.5)*.35,v): ax.text(xx,vv+.02,f"{vv:.3f}",ha="center",fontsize=8)
ax.set_xticks(x); ax.set_xticklabels([t for _,t in qs]); ax.set_ylabel("середнє, мс"); ax.legend(frameon=False,fontsize=8)
ax.set_title("Запит із фільтром: ALLOW FILTERING vs MV",fontsize=10); fig.tight_layout(); fig.savefig("fig/mv.png",dpi=160)
# 4 disk & partitions
fig,(a,b,c)=plt.subplots(1,3,figsize=(10,3))
names=["Simple\n(wide)","Session\n(by_session)","Daily\n(by_day)"]; cols=["#8a8f98","#e08a1e","#2a6fdb"]
live=[13973218,15346822,14433788]; pmax=[263210,1331,9887]; parts=[200,36000,6000]
a.bar(names,[v/2**20 for v in live],color=cols); a.set_title("Обсяг SSTable, МіБ",fontsize=10)
for i,v in enumerate(live): a.text(i,v/2**20+.2,f"{v/2**20:.1f}",ha="center",fontsize=8)
b.bar(names,pmax,color=cols); b.set_yscale("log"); b.set_title("Макс. розмір партиції, байт (log)",fontsize=10)
for i,v in enumerate(pmax): b.text(i,v*1.2,f"{v:,}".replace(","," "),ha="center",fontsize=8)
c.bar(names,parts,color=cols); c.set_yscale("log"); c.set_title("Кількість партицій (log)",fontsize=10)
for i,v in enumerate(parts): c.text(i,v*1.2,f"{v:,}".replace(","," "),ha="center",fontsize=8)
for ax in (a,b,c): ax.tick_params(axis='x',labelsize=8)
fig.tight_layout(); fig.savefig("fig/disk.png",dpi=160)
# 5 write
fig,(a,b)=plt.subplots(1,2,figsize=(8.5,3))
wr=[67826,75583,59189]; a.bar(names,[v/1000 for v in wr],color=cols); a.set_title("Пакетне завантаження, тис. рядків/с",fontsize=10)
for i,v in enumerate(wr): a.text(i,v/1000+1,f"{v/1000:.1f}",ha="center",fontsize=8)
p50=[310,50,215]; p99=[3311,258,1597]
xx=np.arange(3); b.bar(xx-.18,p50,.36,color="#9cc0f5",label="p50"); b.bar(xx+.18,p99,.36,color="#1d3f80",label="p99")
b.set_xticks(xx); b.set_xticklabels(names,fontsize=8); b.set_title("Локальна затримка запису batch, мкс\n(nodetool tablehistograms)",fontsize=10); b.legend(frameon=False,fontsize=8)
for ax in (a,): ax.tick_params(axis='x',labelsize=8)
fig.tight_layout(); fig.savefig("fig/write.png",dpi=160)
