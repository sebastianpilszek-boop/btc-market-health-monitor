import csv, gzip, hashlib, io, os, re, sqlite3, tempfile, zipfile, time
from datetime import datetime, timezone, timedelta
from decimal import Decimal as D
from pathlib import Path
import requests

SHEET='1bMDCQFl3B2RloHjOzpFcDBq4Pc6AUdpADzl5zdj6prs'
HEADER=['Date UTC','Venue','Market','Pair','Buy BTC','Sell BTC','Delta BTC','Buy %','Normalized delta %','Trades','Quality','Source','SHA256','Checked UTC']
SOURCES=[(v,m) for v in ('Binance','Bybit') for m in ('SPOT','FUTURES')]
def now(): return datetime.now(timezone.utc).isoformat()
def require(ok,msg):
    if not ok: raise ValueError(msg)
def number(x):
    n=D(str(x)); require(n.is_finite(),'nonfinite'); return n
def seconds(x):
    n=number(x)
    while n>=D('100000000000'): n/=1000
    return n
def start(day): return int(datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp())
def url(v,m,d):
    if v=='Binance':
        p='spot' if m=='SPOT' else 'futures/um'
        return f'https://data.binance.vision/data/{p}/daily/klines/BTCUSDT/1d/BTCUSDT-1d-{d}.zip'
    return f'https://public.bybit.com/spot/BTCUSDT/BTCUSDT_{d}.csv.gz' if m=='SPOT' else f'https://public.bybit.com/trading/BTCUSDT/BTCUSDT{d}.csv.gz'
def download(u,p):
    h=hashlib.sha256(); size=0; deadline=time.monotonic()+300
    with requests.get(u,stream=True,timeout=(15,45)) as r:
        r.raise_for_status()
        with open(p,'wb') as f:
            for b in r.iter_content(1024*1024):
                size+=len(b); require(size<=2*1024**3 and time.monotonic()<deadline,'download limit'); h.update(b); f.write(b)
    return h.hexdigest()
def binance(p,d):
    with zipfile.ZipFile(p) as z:
        files=[x for x in z.infolist() if x.filename.endswith('.csv')]; require(len(files)==1 and files[0].file_size<100000,'unexpected ZIP')
        with z.open(files[0]) as f: rows=list(csv.reader(io.TextIOWrapper(f)))
    rows=[r for r in rows if r and r[0].isdigit()]; require(len(rows)==1,'expected one daily candle'); r=rows[0]
    require(seconds(r[0])==start(d) and start(d)+86399<=seconds(r[6])<start(d)+86400,'UTC boundary')
    total,buy=number(r[5]),number(r[9]); require(0<=buy<=total and total>0 and int(r[8])>0,'volume'); return buy,total-buy,int(r[8])
def bybit(p,d,market,db):
    buy=sell=D(0); count=0; hours=set(); base=start(d)
    with sqlite3.connect(db) as con:
        con.execute('CREATE TABLE ids (id TEXT PRIMARY KEY) WITHOUT ROWID')
        with gzip.open(p,'rt',encoding='utf-8-sig',newline='') as f:
            reader=csv.DictReader(f); fields=set(reader.fieldnames or [])
            def pick(*names):
                for n in names:
                    if n in fields:return n
                raise ValueError('missing column '+str(names))
            ts=pick('timestamp','time'); side=pick('side'); qty=pick(*(('volume','qty','size','quantity') if market=='SPOT' else ('size','qty','quantity'))); ident=pick('id','trdMatchID','trade_id','tradeId','execId'); price=pick('price'); sym=pick('symbol') if market=='FUTURES' or 'symbol' in fields else None; print('CSV schema:',market,reader.fieldnames,flush=True)
            for r in reader:
                t=seconds(r[ts]); q=number(r[qty]); s=r[side].lower(); i=r[ident]
                require(base<=t<base+86400 and q>0 and number(r[price])>0 and s in ('buy','sell') and bool(i) and (sym is None or r[sym]=='BTCUSDT'),'invalid trade')
                con.execute('INSERT INTO ids VALUES (?)',(i,)); hours.add(int((t-base)//3600)); count+=1
                if s=='buy':buy+=q
                else:sell+=q
                if count%100000==0:con.commit()
            require(len(hours)==24 and count>0,'missing hours')
    return buy,sell,count
def row(d,v,m,b,s,n,q,u,h):
    require(b>=0 and s>=0 and b+s>0,'invalid totals'); return [d,v,m,'BTCUSDT',float(b),float(s),float(b-s),float(100*b/(b+s)),float(100*(b-s)/(b+s)),n,q,u,h,now()]
def bybit_volume(m,d,b,s):
    try:
        a=start(d)*1000
        r=requests.get('https://api.bybit.com/v5/market/kline',params={'category':'spot' if m=='SPOT' else 'linear','symbol':'BTCUSDT','interval':'D','start':a,'end':a+86399999,'limit':1},timeout=(10,20));r.raise_for_status(); j=r.json()
        require(j['retCode']==0,'Bybit API error'); result=j['result']; require(result['symbol']=='BTCUSDT' and result['category']==('spot' if m=='SPOT' else 'linear'),'wrong market'); candles=result['list'];require(len(candles)==1 and int(candles[0][0])==a,'wrong candle date'); vol=number(candles[0][5]);require(vol>0,'zero candle volume')
        diff=abs(b+s-vol)/vol
        return ('CANDIDATE_VOLUME_MATCH' if diff<=D('0.005') else 'CANDIDATE_VOLUME_MISMATCH',f'kline BTC={vol}; relative difference={diff:.6f}')
    except Exception as e:return 'CANDIDATE_24H_LOCAL_HASH',f'volume check unavailable: {e}'[:500]
def eligible(r):return r[10] in ('SHA256_VERIFIED','CANDIDATE_VOLUME_MATCH','CANDIDATE_24H_LOCAL_HASH')
def select_days(dates,idx,v,m,limit,blocked):
    return [d for d in dates if (d,v,m) not in idx and (d,v,m) not in blocked][:limit]
def cooldown(audit):
    latest={}
    for r in audit:
        if len(r)>=6:latest[tuple(r[1:4])]=r
    blocked=set()
    for k,r in latest.items():
        if r[4]!='ERROR' or not str(r[5]).startswith('4.0.1:'):continue
        try:
            age=datetime.now(timezone.utc)-datetime.fromisoformat(r[0]); delay=24 if '404' in r[5] else 6
            if age<timedelta(hours=delay):blocked.add(k)
        except ValueError:pass
    return blocked
def collect(v,m,d):
    u=url(v,m,d)
    with tempfile.TemporaryDirectory() as tmp:
        p=Path(tmp)/'archive'; h=download(u,p)
        if v=='Binance':
            r=requests.get(u+'.CHECKSUM',timeout=30);r.raise_for_status(); expected=r.text.split()[0].lower();require(re.fullmatch('[a-f0-9]{64}',expected) and h==expected,'checksum mismatch'); b,s,n=binance(p,d); q='SHA256_VERIFIED'
        else:
            b,s,n=bybit(p,d,m,Path(tmp)/'ids.sqlite');q='CANDIDATE_24H_LOCAL_HASH'
        detail='OK'
        if v=='Bybit':q,detail=bybit_volume(m,d,b,s)
        return row(d,v,m,b,s,n,q,u,h),detail
def windows(rows,days):
    out=[]; idx={(r[0],r[1],r[2]):r for r in rows if eligible(r)}
    for r in rows:
        if not eligible(r):continue
        d,v,m=r[:3]; end=datetime.fromisoformat(d).date(); group=[idx.get(((end-timedelta(days=i)).isoformat(),v,m)) for i in range(days)]
        if any(x is None for x in group):continue
        b=sum(number(x[4]) for x in group);s=sum(number(x[5]) for x in group)
        out.append(row(d,v,m,b,s,sum(int(x[9]) for x in group),'WINDOW_'+('VERIFIED' if all(x[10]=='SHA256_VERIFIED' for x in group) else 'CANDIDATE'),f'{days} consecutive UTC days',''))
    return out

def main():
    import google.auth
    from googleapiclient.discovery import build
    creds,_=google.auth.default(scopes=['https://www.googleapis.com/auth/spreadsheets']); api=build('sheets','v4',credentials=creds,cache_discovery=False).spreadsheets()
    tabs={s['properties']['title'] for s in api.get(spreadsheetId=SHEET,fields='sheets.properties.title').execute()['sheets']}
    names=['PY_FLOW_1D','PY_FLOW_7D','PY_FLOW_30D','PY_FLOW_90D','PY_FLOW_AUDIT','PY_FLOW_QUALITY','PY_FLOW_CONSENSUS']
    for name in names:
        if name not in tabs:api.batchUpdate(spreadsheetId=SHEET,body={'requests':[{'addSheet':{'properties':{'title':name,'gridProperties':{'rowCount':2000,'columnCount':20}}}}]}).execute()
    def read(name):return api.values().get(spreadsheetId=SHEET,range=name+'!A1:T2000',valueRenderOption='UNFORMATTED_VALUE').execute().get('values',[])
    def write(name,header,rows):
        old=read(name); data=[header]+rows; width=len(header); data += [['']*width for _ in range(max(0,len(old)-len(data)))]; require(len(data)<=2000,'sheet capacity'); api.values().update(spreadsheetId=SHEET,range=name+'!A1',valueInputOption='RAW',body={'values':data}).execute()
    old=read('PY_FLOW_1D'); require(not old or old[0]==HEADER,'schema mismatch'); idx={(r[0],r[1],r[2]):r for r in old[1:] if len(r)==len(HEADER)}
    today=datetime.now(timezone.utc).date(); dates=[(today-timedelta(days=i)).isoformat() for i in range(1,91)]
    limit=int(os.getenv('DAYS_PER_SOURCE','2')); require(1<=limit<=30,'batch size'); audit=[]; successes=0; blocked=cooldown(read('PY_FLOW_AUDIT')[1:])
    for k,r in list(idx.items()):
        if k[0] in dates and r[1]=='Bybit' and r[10]=='CANDIDATE_24H_LOCAL_HASH':
            q,detail=bybit_volume(r[2],r[0],number(r[4]),number(r[5]));r[10]=q; print(k,q,detail,flush=True)
    for v,m in SOURCES:
        selected=select_days(dates,idx,v,m,limit,blocked)
        for d in selected:
            try:
                r,detail=collect(v,m,d);idx[d,v,m]=r;successes+=1;status=r[10]
            except Exception as e:status='ERROR';detail='4.0.1: '+str(e)[:480]
            audit.append([now(),d,v,m,status,detail]);print(d,v,m,status,detail,flush=True)
            write('PY_FLOW_1D',HEADER,sorted(idx.values()))
            write('PY_FLOW_AUDIT',['Checked UTC','Date UTC','Venue','Market','Status','Detail'],(read('PY_FLOW_AUDIT')[1:]+[audit[-1]])[-1000:])
    rows=sorted(r for r in idx.values() if r[0] in dates);write('PY_FLOW_1D',HEADER,sorted(idx.values()))
    for n in (7,30,90):write(f'PY_FLOW_{n}D',HEADER,windows(rows,n))
    quality=[]
    for v,m in SOURCES:
        rr=[r for r in rows if r[1:3]==[v,m]]; quality.append([now(),v,m,len(rr),max((r[0] for r in rr),default=''),sum(r[10]=='SHA256_VERIFIED' for r in rr),90-len(rr),sum(r[10]=='CANDIDATE_VOLUME_MATCH' for r in rr),sum(r[10]=='CANDIDATE_VOLUME_MISMATCH' for r in rr),sum(r[10]=='CANDIDATE_24H_LOCAL_HASH' for r in rr)])
    write('PY_FLOW_QUALITY',['Checked UTC','Venue','Market','Days','Last UTC','Verified days','Missing days','Volume matched days','Volume mismatch days','Unconfirmed volume days'],quality)
    consensus=[]
    for n in (1,7,30,90):
        rr=[r for r in rows if eligible(r)] if n==1 else windows(rows,n)
        for d in dates:
            for m in ('SPOT','FUTURES'):
                g=[r for r in rr if r[0]==d and r[2]==m];
                if {r[1] for r in g}!={'Binance','Bybit'}:continue
                b=sum(r[4] for r in g);s=sum(r[5] for r in g);consensus.append([d,n,m,'Binance, Bybit',b,s,b-s,100*(b-s)/(b+s),'AUXILIARY_FIXED_SCOPE'])
    write('PY_FLOW_CONSENSUS',['Date UTC','Days','Market','Venues','Buy BTC','Sell BTC','Delta BTC','Normalized delta %','Quality'],consensus)
    if audit and not successes:raise RuntimeError('No new source succeeded; see audit')
if __name__=='__main__':main()
