import re,sys
def num(s):
    s=s.strip(); m=re.match(r'([\d.]+)\s*([A-Za-zµ]*)',s); x=float(m.group(1)); u=m.group(2)
    return x*{'':1,'K':1e3,'M':1e6,'G':1e9,'ns':1e-9,'µs':1e-6,'ms':1e-3,'s':1}[u]
txt=open(sys.argv[1]).read().split('\n')
q=None
for line in txt:
    m=re.match(r'^Q(\d+) EXPLAIN ANALYZE',line)
    if m: q=m.group(1)
    if 'DataSourceExec' not in line or '/lineitem/' not in line: continue
    mets=dict(re.findall(r'(\w+(?:\[\w+\])?)=([^,\]]+)',line.split('metrics=[')[1]))
    rows=num(mets['output_rows']); dec=num(mets['decode_time'])
    cols=[k[len('sample_decode_time['):-1] for k in mets if k.startswith('sample_decode_time[')]
    sr=num(mets['sample_rows[%s]'%cols[0]]); f=rows/sr
    tot=sum(num(mets['sample_decode_time[%s]'%c]) for c in cols)*f
    print(f'\nQ{q}: lineitem output_rows {rows:.4g}, sample rows {sr:.4g} (scale x{f:.3f}), decode_time {dec:.2f} s, sum of scaled column times {tot:.2f} s, time_elapsed_processing {num(mets["time_elapsed_processing"]):.2f} s')
    print('| column | sampled ms | scaled to the scan ms | share | ns/row | compressed MB | uncompressed MB | uncompressed MB/s per core-s |')
    print('|---|---:|---:|---:|---:|---:|---:|---:|')
    for c in sorted(cols,key=lambda c:-num(mets['sample_decode_time[%s]'%c])):
        t=num(mets['sample_decode_time[%s]'%c]); s=t*f; u=num(mets['uncompressed_bytes[%s]'%c])
        print(f'| {c} | {t*1e3:.1f} | {s*1e3:.0f} | {s/tot*100:.0f}% | {t/sr*1e9:.1f} | {num(mets["compressed_bytes[%s]"%c])/1e6:.0f} | {u/1e6:.0f} | {u/1e6/s:.0f} |')
