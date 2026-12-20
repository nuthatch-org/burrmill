import os,re,resource,subprocess,sys,statistics
bins=[(sys.argv[1],sys.argv[2]),(sys.argv[3],sys.argv[4])];rounds=int(sys.argv[5])
env=dict(os.environ,DIR=os.path.expanduser("~/burrmill-orchestra/data/tpch/sf10"),QUERIES="21",ENGINE="burrmill",THREADS="8",BUDGET=str(2<<30))
env.pop("ANALYZE",None)
def run(binp,runs):
    e=dict(env,RUNS=str(runs))
    r0=resource.getrusage(resource.RUSAGE_CHILDREN)
    out=subprocess.run([binp,"tpch"],env=e,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True).stdout
    r1=resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu=(r1.ru_utime+r1.ru_stime)-(r0.ru_utime+r0.ru_stime)
    ms=int(re.search(r"^\| 21 \| [^|]*\| [^|]*\| (\d+) \| (\d+)",out,re.M).group(1))
    pk=re.search(r"pool held at most (\d+) MiB",out)
    return cpu,ms,int(pk.group(1)) if pk else None,out
R={l:[] for _,l in bins}
for i in range(rounds):
    for binp,label in bins:
        c1,m1,p1,_=run(binp,1); c4,m4,p4,_=run(binp,4)
        R[label].append(((c4-c1)/3,m4,p4 or 0,os.getloadavg()[0]))
        print(label,i,"cpu/run %.2f s wall(best of 4) %d ms pool peak %s MiB load1 %.1f"%R[label][-1],flush=True)
for label,res in R.items():
  for k,n in ((0,"cpu s"),(1,"wall ms"),(2,"pool MiB"),(3,"load1")):
    v=[r[k] for r in res]; print(label,n,"min %.2f median %.2f max %.2f"%(min(v),statistics.median(v),max(v)))
