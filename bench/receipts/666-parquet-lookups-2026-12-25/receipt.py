import os,subprocess,time,hashlib,statistics,json
H='/home/grokbot/cbench/hits.parquet'
uid=open('uid').read().strip(); ids=open('ids').read().strip()
Q={'point-lookup':f"SELECT * FROM raw WHERE UserID = {uid}",
   'in-list-25':f"SELECT count(*), min(URL), max(Title), sum(UserID % 1000) FROM raw WHERE CounterID IN ({ids})"}
def evict():
    fd=os.open(H,os.O_RDONLY); os.posix_fadvise(fd,0,0,os.POSIX_FADV_DONTNEED); os.close(fd)
def run(b,sql):
    t=time.perf_counter()
    p=subprocess.Popen(['./burrmill-'+b,'q',sql,'raw='+H,'--threads','8','--memory','8589934592','--format','csv'],stdout=subprocess.PIPE)
    o=p.stdout.read(); _,st,ru=os.wait4(p.pid,0); w=time.perf_counter()-t
    assert st==0
    return w*1000,ru.ru_utime+ru.ru_stime,ru.ru_maxrss/1024,hashlib.sha256(b''.join(sorted(o.splitlines(True)))).hexdigest()
out={'load_start':os.getloadavg(),'queries':Q,'rows':[]}
for name,sql in Q.items():
    for cache in ('cold','warm'):
        S={'base':[],'new':[]}
        if cache=='warm':
            for b in S: run(b,sql)
        for i in range(10):
            for b in S:
                if cache=='cold': evict()
                S[b].append(run(b,sql))
        for b,s in S.items():
            w=[x[0] for x in s]; q=statistics.quantiles(w,n=4); hi=q[2]+1.5*(q[2]-q[0]); lo=q[0]-1.5*(q[2]-q[0])
            kept=[x for x in w if lo<=x<=hi]
            row=dict(query=name,cache=cache,build=b,n=10,median_ms=round(statistics.median(w)),outliers=10-len(kept),median_ms_without_outliers=round(statistics.median(kept)),
                     median_cpu_s=round(statistics.median(x[1] for x in s),2),peak_rss_mb=round(max(x[2] for x in s)),answers=sorted({x[3][:16] for x in s}),samples_ms=[round(x) for x in w])
            out['rows'].append(row); print({k:v for k,v in row.items() if k!='samples_ms'},flush=True)
out['load_end']=os.getloadavg()
json.dump(out,open('receipt.json','w'),indent=1)
