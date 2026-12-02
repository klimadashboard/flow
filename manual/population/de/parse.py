import sys, openpyxl, collections, csv
out = csv.writer(open(sys.argv[1],'w'))
out.writerow(['file','ags','name','pop'])
for f in sys.argv[2:]:
    wb = openpyxl.load_workbook(f, read_only=True)
    ws = wb[wb.sheetnames[1]]
    rows = list(ws.iter_rows(values_only=True))
    title = rows[0][0]
    r4 = rows[3]
    layout = 'new' if r4[2]=='Land' else 'old'
    r5 = rows[4]
    if layout=='new': L,R,K,G,N,P = 2,3,4,6,7,9
    else: L,R,K,G,N,P = 1,2,3,4,5,10
    datehdr = [c for c in r5 if c]
    n=0; s=0; nopop=0; land=collections.Counter()
    for r in rows[5:]:
        if r and str(r[0]).strip()=='60':
            ags = f"{r[L]}{r[R]}{r[K]}{r[G]}"
            v = r[P]
            if isinstance(v,(int,float)):
                s+=v; land[r[L]]+=v
            else: nopop+=1
            n+=1
            out.writerow([f.split('/')[-1][:8], ags, r[N], v])
    print(f.split('/')[-1][:24], layout, '|', title[-60:].strip(), '|', datehdr, '| nGem', n, 'nopop', nopop, 'sum', int(s), 'agslen', len(ags))
