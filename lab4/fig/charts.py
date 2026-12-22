import matplotlib, numpy as np
matplotlib.use("Agg"); import matplotlib.pyplot as plt
plt.rcParams.update({"font.size":10,"axes.spines.top":False,"axes.spines.right":False})
C=["#e08a1e","#2a6fdb","#2e9e5b"]; N=["at-most-once","at-least-once","exactly-once"]
fig,(a,b,c)=plt.subplots(1,3,figsize=(11,3.3))
tp=[[48649,58208,58158],[53813,49169,49906],[39375,31686,34848]]
med=[np.median(x)/1000 for x in tp]
a.bar(N,med,color=C); 
for i,x in enumerate(tp): a.plot([i]*3,[v/1000 for v in x],"k.",ms=4)
for i,v in enumerate(med): a.text(i,v+1.5,f"{v:.1f}",ha="center",fontsize=9)
a.set_title("Пропускна здатність, тис. подій/с\n(200 000 подій, медіана з 3)",fontsize=10); a.tick_params(axis="x",labelsize=8)
lat={"p50":[11,6,95],"p95":[302,233,425],"p99":[356,295,472]}; x=np.arange(3); w=.27
for i,(k,col) in enumerate(zip(lat,["#9cc0f5","#2a6fdb","#1d3f80"])): b.bar(x+(i-1)*w,lat[k],w,label=k,color=col)
b.set_xticks(x); b.set_xticklabels(N,fontsize=8); b.legend(frameon=False,fontsize=8); b.set_title("Наскрізна затримка, мс\n(2 000 подій/с, read_committed)",fontsize=10)
miss=[250,0,0]; dup=[0,250,0]
c.bar(x-.18,miss,.36,color="#c0392b",label="втрачено"); c.bar(x+.18,dup,.36,color="#8a8f98",label="дублікати")
for i in range(3): c.text(i-.18,miss[i]+5,str(miss[i]),ha="center",fontsize=9); c.text(i+.18,dup[i]+5,str(dup[i]),ha="center",fontsize=9)
c.set_xticks(x); c.set_xticklabels(N,fontsize=8); c.legend(frameon=False,fontsize=8); c.set_ylim(0,300); c.set_title("Збій після 20 250 записів\n(50 000 подій)",fontsize=10)
fig.tight_layout(); fig.savefig("fig/semantics.png",dpi=160)
