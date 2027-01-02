"""BalanceGuard Paper: multi-portfolio Spot risk monitor. Paper-only; no live orders."""
import os, json, time, math, sqlite3, threading, uuid, py_compile, tempfile
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

DB = os.environ.get("DB_PATH", "/data/paper_portfolio.db")
if not os.path.isdir(os.path.dirname(DB) or "."):
    DB = os.path.join(os.path.dirname(__file__), "paper_portfolio.db")
# Heuristic risk tuning; calibrate with walk-forward backtests.
FEE, SLIP, REFRESH = .001, .0005, 30
PRICE_REFRESH = 5
FAST_INTERVAL="5min"; FAST_LIMIT=120
EMERGENCY_15M_DROP=-1.8; EMERGENCY_60M_DROP=-3.5; EMERGENCY_REALIZED_VOL=1.25
MIN_TRADE_INTERVAL=120; MAX_EXPOSURE_STEP=.20; RECOVERY_CONFIRMATIONS=6; FAST_SIGNAL_CONFIRMATIONS=2
COINS = ["BTC","ETH","SOL","BNB","XRP","ADA","DOGE","LINK","AVAX","DOT","LTC","TRX","BCH","TON","SHIB"]
S = {"tickers":{}, "market":None, "drivers":{}, "drivers_updated":0, "updated":0, "error":None, "confidence":0, "price_updated":0, "fast_bars":{}, "fast_updated":0}
SYMBOL_RULES={"data":{},"updated":0,"error":None}
LOCK = threading.RLock()

def stamp(): return datetime.now(timezone.utc).isoformat(timespec="seconds")
@contextmanager
def conn():
    c=sqlite3.connect(DB,timeout=20); c.row_factory=sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL"); c.execute("PRAGMA foreign_keys=ON")
    try:
        yield c
        c.commit()
    except Exception:
        c.rollback()
        raise
    finally:
        c.close()
def init():
    os.makedirs(os.path.dirname(DB) or ".",exist_ok=True)
    with conn() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS portfolios(id TEXT PRIMARY KEY,name TEXT,initial_cash REAL,cash REAL,active INTEGER,created TEXT);
        CREATE TABLE IF NOT EXISTS assets(pid TEXT,symbol TEXT,qty REAL DEFAULT 0,avg REAL DEFAULT 0,last REAL DEFAULT 0,risk REAL,exposure REAL DEFAULT 0,state TEXT DEFAULT 'بانتظار البيانات',PRIMARY KEY(pid,symbol),FOREIGN KEY(pid) REFERENCES portfolios(id) ON DELETE CASCADE);
        CREATE TABLE IF NOT EXISTS trades(id INTEGER PRIMARY KEY AUTOINCREMENT,pid TEXT,symbol TEXT,side TEXT,qty REAL,price REAL,notional REAL,fee REAL,reason TEXT,created TEXT);
        CREATE INDEX IF NOT EXISTS trades_pid ON trades(pid,id DESC);
        CREATE TABLE IF NOT EXISTS risk_history(id INTEGER PRIMARY KEY AUTOINCREMENT,pid TEXT,symbol TEXT,score REAL,created TEXT);
        CREATE INDEX IF NOT EXISTS risk_history_lookup ON risk_history(pid,symbol,id DESC);
        CREATE TABLE IF NOT EXISTS market_risk_history(id INTEGER PRIMARY KEY AUTOINCREMENT,score REAL,created TEXT);
        CREATE TABLE IF NOT EXISTS state_cache(key TEXT PRIMARY KEY,value TEXT,updated REAL);
        """)
        cols={x[1] for x in c.execute("PRAGMA table_info(assets)").fetchall()}
        if "reason" not in cols:c.execute("ALTER TABLE assets ADD COLUMN reason TEXT DEFAULT ''")
        for key in ("market_snapshot","drivers_snapshot"):
            row=c.execute("SELECT value,updated FROM state_cache WHERE key=?",(key,)).fetchone()
            if row:
                try:
                    value=json.loads(row["value"])
                    if key=="market_snapshot":S["market"]=value;S["updated"]=float(row["updated"])
                    else:S["drivers"]=value;S["drivers_updated"]=float(row["updated"])
                except Exception:pass
def fetch(url,timeout=7,retries=2):
    last=None
    for attempt in range(retries+1):
        try:
            req=Request(url,headers={"User-Agent":"BalanceGuard-Paper/1.0","Accept":"application/json"})
            with urlopen(req,timeout=timeout) as r:return json.loads(r.read().decode())
        except Exception as e:
            last=e
            if attempt<retries:time.sleep(.25*(attempt+1))
    raise last
def tickers():
    x=fetch("https://api.bitget.com/api/v2/spot/market/tickers")
    if x.get("code")!="00000": raise RuntimeError("Bitget ticker API error")
    out={}
    for a in x.get("data",[]):
        sym=a.get("symbol","")
        if not sym.endswith("USDT"): continue
        try:
            p=float(a.get("lastPr") or 0)
            if p>0: out[sym[:-4]]={"price":p,"change":float(a.get("change24h") or 0)*100,"volume":float(a.get("usdtVolume") or 0)}
        except: pass
    if not out: raise RuntimeError("No usable Bitget spot tickers")
    return out
def candles(sym,granularity="1h",limit=220):
    interval_ms={"1h":3600000,"15min":900000,"5min":300000}.get(granularity,3600000)
    x=fetch("https://api.bitget.com/api/v2/spot/market/candles?symbol="+sym+"USDT&granularity="+granularity+"&limit="+str(limit))
    if x.get("code")!="00000": raise RuntimeError("Bitget candle API error: "+sym)
    out=[]; now=int(time.time()*1000)
    for r in x.get("data",[]):
        try:
            ts=int(r[0])
            if ts+interval_ms<=now: out.append([ts,float(r[1]),float(r[2]),float(r[3]),float(r[4]),float(r[5])])
        except: pass
    return sorted(out,key=lambda z:z[0])
def ema(v,n):
    if len(v)<n:return None
    a=2/(n+1); z=sum(v[:n])/n
    for q in v[n:]:z=a*q+(1-a)*z
    return z
def stats(b):
    if len(b)<55:return None
    c=[x[4] for x in b]; tr=[]
    for i,x in enumerate(b[-15:]):
        prev=b[-16+i][4]
        tr.append(max(x[2]-x[3],abs(x[2]-prev),abs(x[3]-prev)))
    return {"close":c[-1],"e20":ema(c,20),"e50":ema(c,50),"atr":sum(tr)/15/c[-1]*100}
def risk_label(s): return "طبيعي" if s<25 else "حذر" if s<40 else "خطر متوسط" if s<55 else "خطر مرتفع" if s<70 else "خطر شديد" if s<85 else "خطر حرج"
def exposure(s): return (1,"تعرض كامل") if s<25 else (.8,"احتفاظ موسع") if s<40 else (.6,"احتفاظ حذر") if s<55 else (.4,"تخفيف تدريجي") if s<70 else (.2,"دفاع مرتفع") if s<85 else (0,"خروج دفاعي")
def pct_change(values,periods):
    if len(values)<=periods or values[-periods-1]<=0:return None
    return (values[-1]/values[-periods-1]-1)*100
def fast_market_signals(t,bars):
    b=bars.get("BTC") or []; c=[x[4] for x in b]; signals=[]; score=0
    r5=pct_change(c,1); r15=pct_change(c,3); r60=pct_change(c,12)
    if r5 is not None and r5<=-.65:score+=12;signals.append({"name":"تسارع هبوط 5 دقائق","value":round(r5,2),"weight":12})
    if r15 is not None and r15<=-1.2:score+=18;signals.append({"name":"هبوط 15 دقيقة","value":round(r15,2),"weight":18})
    if r60 is not None and r60<=-2.2:score+=16;signals.append({"name":"هبوط ساعة","value":round(r60,2),"weight":16})
    vr=None
    if len(b)>=22:
        vv=sorted(x[5] for x in b[-21:-1]);med=vv[len(vv)//2] if vv else 0
        vr=b[-1][5]/med if med>0 else None
        if vr is not None and vr>=2 and (r5 or 0)<-.25:score+=16;signals.append({"name":"قفزة حجم مع هبوط","value":round(vr,2),"weight":16})
    rv=None
    if len(c)>=60:
        recent=[abs(c[i]/c[i-1]-1)*100 for i in range(len(c)-12,len(c))]
        prior=[abs(c[i]/c[i-1]-1)*100 for i in range(max(1,len(c)-60),len(c)-12)]
        base=sum(prior)/len(prior) if prior else 0;rv=sum(recent)/len(recent) if recent else 0
        if base>0 and rv/base>=2.2:score+=14;signals.append({"name":"قفزة التقلب المحقق","value":round(rv/base,2),"weight":14})
    book=None
    try:
        ob=fetch("https://api.bitget.com/api/v2/spot/market/orderbook?symbol=BTCUSDT&type=step0&limit=50",timeout=5,retries=1).get("data",{})
        mid=float(t.get("BTC",{}).get("price") or 0)
        bids=sum(float(x[0])*float(x[1]) for x in ob.get("bids",[]) if mid and float(x[0])>=mid*.995)
        asks=sum(float(x[0])*float(x[1]) for x in ob.get("asks",[]) if mid and float(x[0])<=mid*1.005)
        if bids+asks>0:
            book=bids/(bids+asks)
            if book<.42:score+=14;signals.append({"name":"انقلاب دفتر الأوامر للبيع","value":round(book*100,1),"weight":14})
    except Exception:pass
    above=[]
    for sym in COINS:
        cc=[x[4] for x in bars.get(sym,[])]
        e9=ema(cc,9);e21=ema(cc,21)
        if e9 is not None and e21 is not None:above.append(1 if cc[-1]>e9 and e9>e21 else 0)
    above_pct=sum(above)/len(above)*100 if above else None
    if above_pct is not None and above_pct<35:score+=10;signals.append({"name":"اتساع EMA القصير ضعيف","value":round(above_pct,1),"weight":10})
    emergency=(r15 is not None and r15<=EMERGENCY_15M_DROP) or (r60 is not None and r60<=EMERGENCY_60M_DROP) or (rv is not None and rv>=EMERGENCY_REALIZED_VOL)
    if emergency:signals.append({"name":"قاطع الطوارئ","value":round(r15 if r15 is not None and r15<=EMERGENCY_15M_DROP else r60 if r60 is not None else rv,2),"weight":100})
    return {"score":min(100,score),"signals":signals,"r5":r5,"r15":r15,"r60":r60,"volumeRatio":vr,"realizedVol":rv,"bookBidShare":book,"aboveShortEmaPct":above_pct,"emergency":emergency}
def corr_returns(a,b):
    n=min(len(a),len(b),60)
    if n<12:return .5
    ra=[a[i]/a[i-1]-1 for i in range(-n+1,0) if a[i-1]>0];rb=[b[i]/b[i-1]-1 for i in range(-n+1,0) if b[i-1]>0]
    n=min(len(ra),len(rb))
    if n<10:return .5
    ra=ra[-n:];rb=rb[-n:];ma=sum(ra)/n;mb=sum(rb)/n
    va=sum((x-ma)**2 for x in ra);vb=sum((x-mb)**2 for x in rb)
    return sum((ra[i]-ma)*(rb[i]-mb) for i in range(n))/math.sqrt(va*vb) if va>0 and vb>0 else .5
def market_score(t,b,fast=None):
    z=stats(b)
    if not z or "BTC" not in t: raise RuntimeError("BTC candles/ticker unavailable")
    s=0; why=[]; ch=t["BTC"]["change"]
    trend_points=(18 if z["close"]<z["e50"] else 0)+(10 if z["close"]<z["e20"] else 0)
    if z["close"]<z["e50"]:why.append("BTC أسفل EMA50")
    if z["close"]<z["e20"]:why.append("BTC أسفل EMA20")
    s+=trend_points
    if ch<=-4:btc_points=22;why.append("هبوط BTC اليومي تجاوز 4%")
    elif ch<=-2:btc_points=12;why.append("أداء BTC سلبي")
    elif ch<0:btc_points=5;why.append("BTC سلبي خلال 24 ساعة")
    else:btc_points=0
    s+=btc_points
    vals=[t[c]["change"] for c in COINS if c in t]
    breadth=sum(v<0 for v in vals)/max(1,len(vals))*100
    if breadth>=75:breadth_points=25;why.append("ضعف واسع في السوق")
    elif breadth>=60:breadth_points=16;why.append("أغلب العملات تحت ضغط")
    elif breadth>=50:breadth_points=8;why.append("اتساع السوق مختلط")
    else:breadth_points=0
    s+=breadth_points
    if z["atr"]>=3:atr_points=25;why.append("تقلب BTC مرتفع جدًا")
    elif z["atr"]>=2:atr_points=15;why.append("تقلب BTC مرتفع")
    elif z["atr"]>=1.2:atr_points=7;why.append("تقلب BTC ملحوظ")
    else:atr_points=0
    s+=atr_points
    s=min(100,s)
    breakdown=[
      {"name":"اتجاه BTC الفني","value":round(trend_points/28*100),"points":trend_points,"max":28,"detail":"مقارنة السعر بمتوسطي EMA20 وEMA50"},
      {"name":"ضغط BTC خلال 24 ساعة","value":round(btc_points/22*100),"points":btc_points,"max":22,"detail":"التغير اليومي لسعر BTC"},
      {"name":"اتساع السوق السلبي","value":round(breadth_points/25*100),"points":breadth_points,"max":25,"detail":f"{sum(v<0 for v in vals)} من {len(vals)} عملة متراجعة"},
      {"name":"تقلب BTC (ATR%)","value":round(atr_points/25*100),"points":atr_points,"max":25,"detail":f"ATR الحالي {z['atr']:.2f}%"}
    ]
    fast=fast or {}
    fs=fast.get("score",0);s=min(100,round(s+fs*.45))
    if fast.get("emergency"):s=max(s,85);why.append("قاطع طوارئ: إشارة سوق حرجة")
    why.extend(x["name"]+" ("+str(x["value"])+")" for x in fast.get("signals",[]))
    drivers=dict(S.get("drivers") or {})
    valid=[v for v in drivers.values() if isinstance(v,dict) and v.get("risk") is not None]
    weights={"NASDAQ":1.2,"SPX":1.2,"DXY":1.1,"USDT.D":1.2,"VIX":1.0,"US10Y":0.8,"BTC_BOOK":1.0,"BTC_FUNDING":0.8}
    now=time.time()
    usable=[]
    for v in valid:
        age=now-float(v.get("updated_ts") or now)
        stale_limit=72*3600 if datetime.now(timezone.utc).weekday()>=5 else 2*3600
        if v.get("source")=="Yahoo Finance" and (v.get("status")=="السوق مغلق" or age>7200):continue
        usable.append(v)
    if len(usable)>=3:
        wsum=sum(weights.get(v.get("id"),1.0) for v in usable)
        macro=sum(float(v["risk"])*weights.get(v.get("id"),1.0) for v in usable)/max(wsum,1e-9)
        base=s; s=round(base*.72+macro*.28)
        why.append("تم دمج محركات الأسواق العالمية المتاحة في درجة الخطر")
        confidence=round(40+60*min(1,len(usable)/6))
    else:
        macro=None; confidence=round(40+60*min(1,len(valid)/6))
        why.append("بيانات المحركات العالمية غير مكتملة؛ الدرجة تعتمد على بيانات Bitget المتاحة فقط")
    return {"score":s,"label":risk_label(s),"breadth":round(breadth,1),"btcChange":round(ch,2),"atr":round(z["atr"],2),"trend":"صاعد" if z["close"]>z["e50"] and z["e20"]>z["e50"] else "ضعيف / هابط","factors":why,"breakdown":breakdown,"drivers":drivers,"macroScore":round(macro) if macro is not None else None,"confidence":confidence,"fastSignals":fast.get("signals",[]),"fastMetrics":{k:fast.get(k) for k in ("r5","r15","r60","volumeRatio","realizedVol","bookBidShare","aboveShortEmaPct","emergency")},"sourceQuality":{"Bitget Spot":"طازج" if time.time()-S.get("price_updated",0)<30 else "متأخر","Yahoo Finance":"يُخفض وزنه عند التأخر/إغلاق السوق"}}
def asset_risk(sym,t,b,m,fastbars=None):
    z=stats(b)
    if not z:return None
    s=0; why=[]
    if z["close"]<z["e50"]:s+=25;why.append("أسفل EMA50")
    if z["close"]<z["e20"]:s+=15;why.append("أسفل EMA20")
    if t[sym]["change"]<=-5:s+=25;why.append("هبوط يومي قوي")
    elif t[sym]["change"]<=-2:s+=15;why.append("أداء يومي سلبي")
    elif t[sym]["change"]<0:s+=7;why.append("تراجع يومي")
    if z["atr"]>=3:s+=20;why.append("تقلب مرتفع")
    elif z["atr"]>=2:s+=10;why.append("تقلب ملحوظ")
    fastbars=fastbars or {};own=[x[4] for x in fastbars.get(sym,[])];btc=[x[4] for x in fastbars.get("BTC",[])]
    corr=corr_returns(own,btc) if sym!="BTC" else 1.0
    fast_ret=pct_change(own,3)
    if fast_ret is not None and fast_ret<=-1.2:s+=15;why.append("هبوط العملة خلال 15 دقيقة")
    if len(fastbars.get(sym,[]))>=22:
        vv=sorted(x[5] for x in fastbars[sym][-21:-1]);med=vv[len(vv)//2] if vv else 0
        vr=fastbars[sym][-1][5]/med if med>0 else 1
        if vr>=2 and (fast_ret or 0)<-.25:s+=12;why.append("حجم بيع مفاجئ")
    liquidity=float(t[sym].get("volume") or 0)
    if liquidity<250000:s+=10;why.append("سيولة Spot منخفضة")
    if z["atr"]>=3:s+=8;why.append("تقلب العملة مرتفع")
    systemic=m["score"]*(.25+.45*max(0,min(1,corr)))
    score=round(min(100,s+systemic));e,label=exposure(score)
    if m.get("fastSignals"):why.extend(["السوق العام: "+x["name"] for x in m["fastSignals"][:2]])
    return {"score":score,"exposure":e,"state":label,"reasons":why,"correlationBTC":round(corr,2),"liquidityUSDT":round(liquidity)}
def us_market_open():
    try:
        from zoneinfo import ZoneInfo
        now=datetime.now(ZoneInfo("America/New_York"))
        return now.weekday()<5 and (now.hour>9 or (now.hour==9 and now.minute>=30)) and now.hour<16
    except Exception:return False
def yahoo_driver(driver_id,symbol,name,kind):
    url="https://query1.finance.yahoo.com/v8/finance/chart/"+symbol+"?range=5d&interval=15m"
    j=fetch(url); result=(j.get("chart",{}).get("result") or [None])[0]
    if not result: raise RuntimeError("Yahoo Finance data unavailable: "+driver_id)
    q=result.get("indicators",{}).get("quote",[{}])[0].get("close",[])
    vals=[float(x) for x in q if x is not None and float(x)>0]
    if len(vals)<8: raise RuntimeError("Insufficient history: "+driver_id)
    last=vals[-1]; p1=vals[max(0,len(vals)-5)]; p24=vals[max(0,len(vals)-97)]
    c1=(last/p1-1)*100; c24=(last/p24-1)*100
    if kind=="inverse": risk=max(0,min(100,50-c24*35))
    elif kind=="positive": risk=max(0,min(100,50+c24*35))
    elif kind=="volatility": risk=max(0,min(100,50+c24*3))
    else: risk=max(0,min(100,50+c24*5))
    ts=float(result.get("meta",{}).get("regularMarketTime") or 0);age=max(0,time.time()-ts) if ts else 1e12
    opened=us_market_open()
    if not opened:return {"id":driver_id,"name":name,"value":round(last,4),"change1h":None,"change24h":None,"risk":None,"source":"Yahoo Finance","updated":stamp(),"updated_ts":ts,"ageSeconds":round(age),"quality":"السوق مغلق","status":"السوق مغلق"}
    if age>7200:raise RuntimeError("بيانات Yahoo متأخرة أكثر من ساعتين")
    return {"id":driver_id,"name":name,"value":round(last,4),"change1h":round(c1,3),"change24h":round(c24,3),"risk":round(risk,1),"source":"Yahoo Finance","updated":stamp(),"updated_ts":ts,"ageSeconds":round(age),"quality":"طازج" if age<1800 else "متأخر","status":"متصل" if age<7200 else "متأخر"}
def load_macro_drivers():
    specs=[("NASDAQ","%5ENDX","Nasdaq 100","inverse"),("SPX","%5EGSPC","S&P 500","inverse"),("DXY","DX-Y.NYB","مؤشر الدولار DXY","positive"),("VIX","%5EVIX","مؤشر التقلب VIX","volatility"),("US10Y","%5ETNX","عائد سندات 10 سنوات","positive")]
    out={}
    with ThreadPoolExecutor(max_workers=5) as pool:
        jobs=[pool.submit(yahoo_driver,*x) for x in specs]
        for spec,job in zip(specs,jobs):
            try:
                v=job.result(timeout=18); out[v["id"]]=v
            except Exception as e:
                out[spec[0]]={"id":spec[0],"name":spec[2],"status":"غير متاح","error":str(e)[:120],"risk":None,"source":"Yahoo Finance"}
    try:
        ob=fetch("https://api.bitget.com/api/v2/spot/market/orderbook?symbol=BTCUSDT&type=step0&limit=150").get("data",{})
        asks=ob.get("asks",[]); bids=ob.get("bids",[])
        mid=float(S.get("tickers",{}).get("BTC",{}).get("price") or 0)
        bid_depth=sum(float(x[0])*float(x[1]) for x in bids if mid and float(x[0])>=mid*.99)
        ask_depth=sum(float(x[0])*float(x[1]) for x in asks if mid and float(x[0])<=mid*1.01)
        total_depth=bid_depth+ask_depth
        if total_depth>0:
            bid_share=bid_depth/total_depth*100
            risk=max(0,min(100,50+(50-bid_share)*1.5))
            out["BTC_BOOK"]={"id":"BTC_BOOK","name":"اختلال عمق دفتر BTC الفوري","value":round(bid_share,2),"change1h":None,"change24h":None,"risk":round(risk,1),"source":"Bitget Spot Order Book ±1%","updated":stamp(),"status":"متصل","note":"قيمة المؤشر نسبة عمق الشراء إلى إجمالي عمق الشراء والبيع"}
        else:
            out["BTC_BOOK"]={"id":"BTC_BOOK","name":"دفتر أوامر BTC الفوري","status":"غير متاح","quality":"غير متاح","error":"عمق دفتر الأوامر أو السعر المرجعي غير كافٍ لحساب النسبة","risk":None,"source":"Bitget Spot"}
    except Exception as e:
        out["BTC_BOOK"]={"id":"BTC_BOOK","name":"دفتر أوامر BTC الفوري","status":"غير متاح","error":str(e)[:120],"risk":None,"source":"Bitget Spot"}
    try:
        funding_source="Binance Futures Public API"
        try:
            f=fetch("https://fapi.binance.com/fapi/v1/premiumIndex?symbol=BTCUSDT",timeout=5,retries=1)
            funding=float(f.get("lastFundingRate") or 0)*100
            oi=fetch("https://fapi.binance.com/fapi/v1/openInterest?symbol=BTCUSDT",timeout=5,retries=1)
            oi_value=float(oi.get("openInterest") or 0)
            hist=fetch("https://fapi.binance.com/futures/data/openInterestHist?symbol=BTCUSDT&period=5m&limit=2",timeout=5,retries=1)
            funding_hist=fetch("https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&limit=2",timeout=5,retries=1)
        except Exception as binance_error:
            try:
                funding_source="Bybit Public API"
                f=fetch("https://api.bybit.com/v5/market/funding/history?category=linear&symbol=BTCUSDT&limit=2",timeout=6,retries=1).get("result",{}).get("list",[])
                if not f:raise RuntimeError("Bybit returned no funding history")
                funding=float(f[0].get("fundingRate") or 0)*100
                oi_data=fetch("https://api.bybit.com/v5/market/open-interest?category=linear&symbol=BTCUSDT&intervalTime=5min&limit=2",timeout=6,retries=1).get("result",{}).get("list",[])
                oi_value=float(oi_data[0].get("openInterest") or 0) if oi_data else 0
                hist=[{"sumOpenInterestValue":x.get("openInterestValue") or x.get("openInterest"),"timestamp":x.get("timestamp")} for x in oi_data]
                funding_hist=[{"fundingRate":x.get("fundingRate"),"fundingTime":x.get("fundingRateTimestamp")} for x in f]
            except Exception as bybit_error:
                funding_source="OKX Public API"
                f=fetch("https://www.okx.com/api/v5/public/funding-rate?instId=BTC-USDT-SWAP",timeout=6,retries=1).get("data",[])
                if not f:raise RuntimeError("Binance: "+str(binance_error)[:70]+"; Bybit: "+str(bybit_error)[:70]+"; OKX: no funding data")
                funding=float(f[0].get("fundingRate") or 0)*100
                oi_data=fetch("https://www.okx.com/api/v5/public/open-interest?instType=SWAP&instId=BTC-USDT-SWAP",timeout=6,retries=1).get("data",[])
                oi_value=float((oi_data[0].get("oiUsd") or oi_data[0].get("oi") or 0)) if oi_data else 0
                hist=[]
                funding_hist=fetch("https://www.okx.com/api/v5/public/funding-rate-history?instId=BTC-USDT-SWAP&limit=2",timeout=6,retries=1).get("data",f)
        oi_change=None
        if len(hist)>=2:
            hist=sorted(hist,key=lambda x:int(x.get("timestamp",0)))
            first=float(hist[0].get("sumOpenInterestValue") or 0);last=float(hist[-1].get("sumOpenInterestValue") or 0)
            if first>0:oi_change=(last/first-1)*100
        funding_hist=sorted(funding_hist,key=lambda x:int(x.get("fundingTime") or 0))
        funding_change=(float(funding_hist[-1].get("fundingRate") or 0)-float(funding_hist[0].get("fundingRate") or 0))*100 if len(funding_hist)>=2 else None
        risk=max(0,min(100,50+abs(funding)*1000+max(0,oi_change or 0)*1.5))
        out["BTC_FUNDING"]={"id":"BTC_FUNDING","name":"ازدحام التمويل والفائدة المفتوحة BTC","value":round(funding,5),"openInterest":oi_value,"oiChange5m":round(oi_change,3) if oi_change is not None else None,"fundingChange":round(funding_change,5) if funding_change is not None else None,"change1h":None,"change24h":None,"risk":round(risk,1),"source":funding_source,"updated":stamp(),"updated_ts":time.time(),"status":"متصل","note":"مؤشر عقود عام فقط؛ لا توجد أوامر Futures"}
    except Exception as e:
        out["BTC_FUNDING"]={"id":"BTC_FUNDING","name":"معدل تمويل BTC","status":"غير متاح","error":str(e)[:180],"risk":None,"source":"Binance / Bybit / OKX Public APIs"}
    try:
        g=fetch("https://api.coingecko.com/api/v3/global").get("data",{})
        t=fetch("https://api.coingecko.com/api/v3/coins/tether?localization=false&tickers=false&market_data=true&community_data=false&developer_data=false&sparkline=false").get("market_data",{})
        total=float((g.get("total_market_cap") or {}).get("usd") or 0); cap=float((t.get("market_cap") or {}).get("usd") or 0)
        if total>0 and cap>0:
            ch=float(t.get("market_cap_change_percentage_24h") or 0)-float(g.get("market_cap_change_percentage_24h_usd") or 0)
            dom=cap/total*100; risk=max(0,min(100,50+ch*18))
            out["USDT.D"]={"id":"USDT.D","name":"هيمنة USDT (تقديري من القيمة السوقية)","value":round(dom,3),"change1h":None,"change24h":round(ch,3),"risk":round(risk,1),"source":"CoinGecko Global + Tether","updated":stamp(),"status":"متصل","note":"تغير نسبي تقريبي في الهيمنة، وليس سلسلة TradingView المباشرة"}
    except Exception as e:
        out["USDT.D"]={"id":"USDT.D","name":"هيمنة USDT","status":"غير متاح","error":str(e)[:120],"risk":None,"source":"CoinGecko"}
    for v in out.values():
        if v.get("status")=="متصل":v.setdefault("updated_ts",time.time());v.setdefault("quality","طازج")
        else:v["quality"]="غير متاح"
    with LOCK:S["drivers"]=out;S["drivers_updated"]=time.time()
    with conn() as c:c.execute("INSERT OR REPLACE INTO state_cache(key,value,updated) VALUES(?,?,?)",("drivers_snapshot",json.dumps(out,ensure_ascii=False),S["drivers_updated"]))
    print("MACRO_DRIVERS "+json.dumps({k:{"status":v.get("status"),"source":v.get("source"),"error":v.get("error")} for k,v in out.items()},ensure_ascii=False),flush=True)
def macro_engine():
    while True:
        try:load_macro_drivers()
        except Exception as e:print("MACRO_ENGINE_ERROR",str(e),flush=True)
        time.sleep(300)
def refresh_prices():
    t=tickers()
    with LOCK:
        S["tickers"]=t
        S["price_updated"]=time.time()
def price_engine():
    while True:
        try:
            refresh_prices()
            print("PRICE_REFRESH symbols="+str(len(S["tickers"])),flush=True)
        except Exception as e:
            print("PRICE_DATA_ERROR",str(e),flush=True)
        time.sleep(PRICE_REFRESH)
def refresh():
    t=tickers(); b=candles("BTC"); m=market_score(t,b)
    with LOCK:S.update(tickers=t,market=m,updated=time.time(),price_updated=time.time(),error=None,confidence=m.get("confidence",100))
    with conn() as c:
        c.execute("INSERT OR REPLACE INTO state_cache(key,value,updated) VALUES(?,?,?)",("market_snapshot",json.dumps(m,ensure_ascii=False),S["updated"]))
        c.execute("INSERT INTO market_risk_history(score,created) VALUES(?,?)",(m["score"],stamp()))
        c.execute("DELETE FROM market_risk_history WHERE id NOT IN (SELECT id FROM market_risk_history ORDER BY id DESC LIMIT 240)")
def portfolio(pid):
    with conn() as c:
        p=c.execute("SELECT * FROM portfolios WHERE id=?",(pid,)).fetchone()
        if not p:return None
        aa=c.execute("SELECT * FROM assets WHERE pid=? ORDER BY symbol",(pid,)).fetchall()
        tt=c.execute("SELECT * FROM trades WHERE pid=? ORDER BY id DESC LIMIT 15",(pid,)).fetchall()
        histories={a["symbol"]:[float(x[0]) for x in c.execute("SELECT score FROM risk_history WHERE pid=? AND symbol=? ORDER BY id DESC LIMIT 24",(pid,a["symbol"])).fetchall()][::-1] for a in aa}
        risk_times={a["symbol"]:c.execute("SELECT created FROM risk_history WHERE pid=? AND symbol=? ORDER BY id DESC LIMIT 1",(pid,a["symbol"])).fetchone() for a in aa}
    t=S["tickers"]; assets=[]; equity=float(p["cash"]); invested=0
    for a in aa:
        price=t.get(a["symbol"],{}).get("price") or a["last"]; value=a["qty"]*price
        equity+=value;invested+=value
        quote=t.get(a["symbol"],{})
        assets.append({"symbol":a["symbol"],"qty":a["qty"],"avg":a["avg"],"price":price,"change24h":quote.get("change"),"priceLive":bool(quote.get("price")),"value":value,"pnl":(price-a["avg"])*a["qty"],"risk":a["risk"],"exposure":a["exposure"],"state":a["state"],"reason":a["reason"] if "reason" in a.keys() else "","riskHistory":histories.get(a["symbol"],[]),"riskUpdated":risk_times[a["symbol"]][0] if risk_times[a["symbol"]] else None})
    risk_values=[(float(a["risk"]),float(a["qty"])*float(t.get(a["symbol"],{}).get("price") or a["last"] or 0)) for a in aa if a["risk"] is not None]
    risk_weight=sum(v for _,v in risk_values)
    portfolio_risk=sum(r*v for r,v in risk_values)/risk_weight if risk_weight>0 else None
    return {"id":p["id"],"name":p["name"],"cash":p["cash"],"initial":p["initial_cash"],"equity":equity,"invested":invested,"pnl":equity-p["initial_cash"],"pnlPct":(equity/p["initial_cash"]-1)*100,"riskScore":round(portfolio_risk,1) if portfolio_risk is not None else None,"dataWarning":"رأس المال لكل عملة أقل من الحد الأدنى الافتراضي 5 USDT؛ قد لا تُنفذ بعض عمليات الشراء التجريبية" if len(aa)>0 and (float(p["cash"])+invested)/len(aa)<7 else None,"riskLabel":risk_label(portfolio_risk) if portfolio_risk is not None else "بانتظار البيانات","active":bool(p["active"]),"assets":assets,"trades":[dict(x) for x in tt]}
def spot_symbol_rules(force=False):
    now=time.time()
    if not force and SYMBOL_RULES["data"] and now-SYMBOL_RULES["updated"]<3600:return SYMBOL_RULES["data"]
    try:
        x=fetch("https://api.bitget.com/api/v2/spot/public/symbols",timeout=8,retries=2)
        if x.get("code")!="00000":raise RuntimeError("Bitget symbol rules API error")
        out={}
        for z in x.get("data",[]):
            sym=str(z.get("symbol") or "")
            if not sym.endswith("USDT"):continue
            try:out[sym[:-4]]={"min_usdt":float(z.get("minTradeUSDT") or 0),"qty_precision":int(z.get("quantityPrecision") or 8),"status":z.get("status") or "unknown"}
            except (TypeError,ValueError):continue
        if not out:raise RuntimeError("Bitget returned no Spot symbol rules")
        SYMBOL_RULES.update(data=out,updated=now,error=None)
        print("SPOT_SYMBOL_RULES loaded="+str(len(out)),flush=True)
    except Exception as e:
        SYMBOL_RULES["error"]=str(e)[:160];print("SPOT_SYMBOL_RULES_ERROR "+str(e)[:160],flush=True)
    return SYMBOL_RULES["data"]

def paper_sell_plan(qty,price,target_value,min_usdt,precision,force_exit=False):
    if qty<=0 or price<=0 or min_usdt is None:return 0.0
    scale=10**max(0,min(12,int(precision)))
    raw=qty if force_exit else min(qty,max(0,(qty*price-target_value)/price))
    amount=qty if force_exit else math.floor(raw*scale+1e-10)/scale
    if amount<=0 or amount*price*(1-SLIP)+1e-10<float(min_usdt):return 0.0
    return min(qty,amount)

def liquidation_regression_test():
    # Integration regression: a 100 USDT paper portfolio with a 4 USDT BTC holding.
    global DB, asset_risk, stats, corr_returns
    old_db=DB;old_rules=dict(SYMBOL_RULES);old_risk=asset_risk;old_stats=stats;old_corr=corr_returns
    fd,path=tempfile.mkstemp(prefix="bg-liquidation-",suffix=".sqlite");os.close(fd)
    try:
        DB=path
        init()
        live_rules=spot_symbol_rules(force=True)
        btc_rule=live_rules.get("BTC") if live_rules else None
        rule_source="Bitget public pair metadata" if btc_rule and btc_rule.get("status")=="online" and 0<float(btc_rule.get("min_usdt") or 0)<4.0 else "isolated regression fixture"
        if rule_source=="isolated regression fixture":btc_rule={"min_usdt":1.0,"qty_precision":6,"status":"online"}
        minimum=float(btc_rule["min_usdt"]);precision=int(btc_rule["qty_precision"])
        position_value=minimum+0.5
        test_qty=round(position_value/2000,precision)
        position_value=test_qty*2000
        with conn() as c:
            c.execute("INSERT INTO portfolios(id,name,initial_cash,cash,active,created) VALUES(?,?,?,?,?,?)",("liquidation-test","Regression 100 USDT",100,100-position_value,1,stamp()))
            c.execute("INSERT INTO assets(pid,symbol,qty,avg,last,risk,exposure,state,reason) VALUES(?,?,?,?,?,?,?,?,?)",("liquidation-test","BTC",test_qty,2000,2000,60,.2,"holding",""))
            c.execute("INSERT INTO trades(pid,symbol,side,qty,price,notional,fee,reason,created) VALUES(?,?,?,?,?,?,?,?,?)",("liquidation-test","BTC","BUY",test_qty,2000,position_value,0,"recent trade cooldown seed",stamp()))
        SYMBOL_RULES.update(data={"BTC":btc_rule},updated=time.time(),error=None)
        asset_risk=lambda *args:{"score":90,"exposure":0.0,"state":"خروج دفاعي كامل","reasons":["اختبار تصفية"],"reason":"اختبار تصفية"}
        stats=lambda bars:{"atr":1.0}
        corr_returns=lambda a,b:0.5
        rebalance("liquidation-test",{"BTC":{"price":2000.0,"volume":1000000.0}},{"BTC":[[0,2000,2000,2000,2000,1]]},{"fastMetrics":{"emergency":False}})
        with conn() as c:
            trade=c.execute("SELECT side,qty,notional,reason FROM trades WHERE pid=? ORDER BY id DESC LIMIT 1",("liquidation-test",)).fetchone()
            asset=c.execute("SELECT qty,exposure FROM assets WHERE pid=? AND symbol='BTC'",("liquidation-test",)).fetchone()
            p=c.execute("SELECT cash FROM portfolios WHERE id='liquidation-test'").fetchone()
        assert trade and trade["side"]=="SELL" and abs(float(trade["qty"])-test_qty)<1e-12, "full SELL trade not recorded"
        assert float(trade["notional"])<5.0 and float(asset["qty"])<1e-12 and float(asset["exposure"])==0, "position was not fully liquidated below generic 5 USDT floor"
        assert float(p["cash"])>96.0, "sale proceeds were not returned to paper cash"
        print("LIQUIDATION_REGRESSION_OK capital=100 position="+str(round(position_value,4))+" minTradeUSDT="+str(minimum)+" ruleSource="+rule_source+" soldNotional="+str(round(float(trade["notional"]),4))+" remainingQty="+str(asset["qty"])+" paperCash="+str(round(float(p["cash"]),4))+" cooldown_seed=active",flush=True)
    finally:
        DB=old_db;SYMBOL_RULES.clear();SYMBOL_RULES.update(old_rules);asset_risk=old_risk;stats=old_stats;corr_returns=old_corr
        for suffix in ("","-wal","-shm"):
            try:os.remove(path+suffix)
            except OSError:pass

def rebalance(pid,t,b,m,fastbars=None):
    rules=spot_symbol_rules()
    with conn() as c:
        p=c.execute("SELECT * FROM portfolios WHERE id=?",(pid,)).fetchone()
        if not p or not p["active"]:return
        aa=c.execute("SELECT * FROM assets WHERE pid=?",(pid,)).fetchall()
        syms=[a["symbol"] for a in aa]
        if not syms:return
        equity=float(p["cash"])
        for a in aa:
            price=t.get(a["symbol"],{}).get("price") or a["last"] or 0
            equity+=float(a["qty"])*price
        raw_weights={}
        for a in aa:
            sym=a["symbol"];fb=fastbars.get(sym,[]) if fastbars else [];own=[x[4] for x in fb];btc=[x[4] for x in (fastbars or {}).get("BTC",[])]
            corr=corr_returns(own,btc) if sym!="BTC" else 1.0
            st=stats(b.get(sym,[]));vol=st["atr"] if st else 2.0
            liquidity=float(t.get(sym,{}).get("volume") or 0)
            corr_factor=1-.25*max(0,min(1,corr));vol_factor=1/(1+max(0,vol-1)/3);liq_factor=min(1,max(.35,math.sqrt(max(0,liquidity)/1000000)))
            raw_weights[sym]=max(.05,corr_factor*vol_factor*liq_factor)
        weight_total=sum(raw_weights.values()) or len(syms)
        cash=float(p["cash"])
        for a in aa:
            sym=a["symbol"];each=equity*raw_weights.get(sym,1)/weight_total
            if sym not in t:
                c.execute("UPDATE assets SET risk=NULL,exposure=0,state=?,reason=? WHERE pid=? AND symbol=?",("بيانات السعر غير متاحة","لم يصل سعر Spot صالح من Bitget",pid,sym))
                continue
            if sym not in b or not b[sym]:
                c.execute("UPDATE assets SET risk=NULL,exposure=0,state=?,reason=? WHERE pid=? AND symbol=?",("شموع العملة غير متاحة حاليًا","مصدر الشموع لم يُرجع بيانات صالحة",pid,sym))
                continue
            r=asset_risk(sym,t,b[sym],m,fastbars)
            if r is None:
                c.execute("UPDATE assets SET risk=NULL,exposure=0,state=?,reason=? WHERE pid=? AND symbol=?",("شموع غير كافية — نحتاج 55 شمعة مغلقة","البيانات التاريخية أقل من الحد المطلوب لحساب EMA50 وATR",pid,sym))
                continue
            price=t[sym]["price"]; qty=float(a["qty"]); avg=float(a["avg"])
            prior=c.execute("SELECT score FROM risk_history WHERE pid=? AND symbol=? ORDER BY id DESC LIMIT ?",(pid,sym,RECOVERY_CONFIRMATIONS)).fetchall()
            current=float(a["exposure"] or 0);desired=float(r["exposure"]);emergency=bool(m.get("fastMetrics",{}).get("emergency"))
            if desired>current:
                threshold=25 if desired>=1 else 40 if desired>=.8 else 55 if desired>=.6 else 70 if desired>=.4 else 85
                safe=len(prior)>=RECOVERY_CONFIRMATIONS and all(float(x[0])<threshold for x in prior[:RECOVERY_CONFIRMATIONS])
                if not safe:desired=current;r["state"]="انتظار تأكيد التعافي"
                else:desired=min(desired,current+.10);r["state"]="عودة تدريجية مؤكدة"
            elif desired<current:
                confirmed=emergency or r["score"]>=82 or (len(prior)>=FAST_SIGNAL_CONFIRMATIONS and float(prior[0][0])>=55 and float(prior[1][0])>=55)
                if not confirmed:desired=current;r["state"]="تأكيد إشارة الخطر"
                else:r["state"]="تخفيف سريع"
            r["exposure"]=desired
            r["reason"]="؛ ".join(r.get("reasons",[])) or r["state"]
            c.execute("INSERT INTO risk_history(pid,symbol,score,created) VALUES(?,?,?,?)",(pid,sym,r["score"],stamp()))
            c.execute("UPDATE assets SET reason=? WHERE pid=? AND symbol=?",(r.get("reason",""),pid,sym))
            c.execute("DELETE FROM risk_history WHERE pid=? AND symbol=? AND id NOT IN (SELECT id FROM risk_history WHERE pid=? AND symbol=? ORDER BY id DESC LIMIT 240)",(pid,sym,pid,sym))
            force_exit=bool(qty>0 and desired<=0)
            delta=each*r["exposure"]-qty*price
            last_trade=c.execute("SELECT created FROM trades WHERE pid=? AND symbol=? ORDER BY id DESC LIMIT 1",(pid,sym)).fetchone()
            elapsed=999999
            if last_trade:
                try:elapsed=(datetime.now(timezone.utc)-datetime.fromisoformat(last_trade[0])).total_seconds()
                except Exception:pass
            if elapsed<MIN_TRADE_INTERVAL and not emergency and not force_exit:delta=0;r["state"]="فترة تهدئة لمنع التداول المتكرر"
            if not force_exit:delta=max(-each*MAX_EXPOSURE_STEP,min(each*MAX_EXPOSURE_STEP,delta))
            if emergency and r["exposure"]>.20:r["exposure"]=.20;delta=each*.20-qty*price
            if force_exit:delta=-qty*price;r["state"]="خروج دفاعي كامل"
            if abs(delta)<max(5,each*.025) and not force_exit:
                c.execute("UPDATE assets SET last=?,risk=?,exposure=?,state=? WHERE pid=? AND symbol=?",(price,r["score"],r["exposure"],r["state"],pid,sym));continue
            if delta>0:
                spend=min(delta,cash/(1+FEE+SLIP))
                if spend>=5:
                    fill=price*(1+SLIP); bought=spend/(fill*(1+FEE)); newqty=qty+bought
                    avg=((qty*avg)+(bought*fill*(1+FEE)))/newqty
                    cash-=spend
                    c.execute("INSERT INTO trades(pid,symbol,side,qty,price,notional,fee,reason,created) VALUES(?,?,?,?,?,?,?,?,?)",(pid,sym,"BUY",bought,fill,spend,spend*FEE,("دخول أولي للمحفظة" if qty<=1e-12 else "إعادة دخول تدريجية بعد تأكيد استقرار الخطر")+" | درجة "+str(r["score"])+"/100",stamp()))
                    qty=newqty
            elif delta<0:
                rule=rules.get(sym)
                if not rule or rule.get("status")!="online" or rule.get("min_usdt") is None:
                    r["state"]="تعذر التحقق من الحد الأدنى لزوج Bitget";r["reason"]="لم تصل قواعد التداول العامة للزوج؛ لم تُسجل عملية بيع غير مؤكدة"
                else:
                    sell=paper_sell_plan(qty,price,each*r["exposure"],rule["min_usdt"],rule["qty_precision"],force_exit=force_exit)
                    if sell>0:
                        fill=price*(1-SLIP);notional=sell*fill;fee=notional*FEE;cash+=notional-fee;qty=max(0,qty-sell)
                        c.execute("INSERT INTO trades(pid,symbol,side,qty,price,notional,fee,reason,created) VALUES(?,?,?,?,?,?,?,?,?)",(pid,sym,"SELL",sell,fill,notional,fee,("تصفية كاملة دون حد 5 USDT" if force_exit else "تخفيف حماية")+" | الحد الأدنى للزوج "+str(rule["min_usdt"])+" USDT | درجة الخطر "+str(r["score"])+"/100 | تعرض مستهدف "+str(round(r["exposure"]*100))+"%",stamp()))
                        avg=avg if qty>1e-12 else 0
                    elif force_exit:
                        r["state"]="مركز أقل من الحد الأدنى للزوج";r["reason"]="قيمة المركز "+str(round(qty*price,4))+" USDT أقل من حد Bitget لهذا الزوج "+str(rule["min_usdt"])+" USDT"
            c.execute("UPDATE assets SET qty=?,avg=?,last=?,risk=?,exposure=?,state=?,reason=? WHERE pid=? AND symbol=?",(max(0,qty),avg,price,r["score"],r["exposure"],r["state"],r.get("reason",""),pid,sym))
        c.execute("UPDATE portfolios SET cash=? WHERE id=?",(cash,pid))

def engine():
    while True:
        try:
            with conn() as c:
                ids=[x[0] for x in c.execute("SELECT id FROM portfolios WHERE active=1")]
                syms=set(x[0] for x in c.execute("SELECT DISTINCT symbol FROM assets"))
            syms.add("BTC")
            def load_fast(sym):
                try:return sym,candles(sym,FAST_INTERVAL,FAST_LIMIT),None
                except Exception as e:return sym,None,str(e)
            fastbars={}
            with ThreadPoolExecutor(max_workers=8) as pool:
                for sym,fb,err in pool.map(load_fast,sorted(syms)):
                    if fb:fastbars[sym]=fb
                    else:print("FAST_CANDLE_UNAVAILABLE",sym,err or "empty",flush=True)
            t=dict(S.get("tickers") or {})
            if not t:t=tickers()
            btc_hour=candles("BTC","1h",220)
            fast=fast_market_signals(t,fastbars);m=market_score(t,btc_hour,fast)
            with LOCK:S.update(tickers=t,fast_bars=fastbars,fast_updated=time.time(),market=m,updated=time.time(),error=None,confidence=m.get("confidence",0))
            with conn() as c:
                c.execute("INSERT OR REPLACE INTO state_cache(key,value,updated) VALUES(?,?,?)",("market_snapshot",json.dumps(m,ensure_ascii=False),S["updated"]))
                c.execute("INSERT INTO market_risk_history(score,created) VALUES(?,?)",(m["score"],stamp()))
                c.execute("DELETE FROM market_risk_history WHERE id NOT IN (SELECT id FROM market_risk_history ORDER BY id DESC LIMIT 240)")
            bars={"BTC":btc_hour}
            def load_hour(sym):
                try:return sym,candles(sym,"1h",100),None
                except Exception as e:return sym,None,str(e)
            others=sorted(x for x in syms if x!="BTC")
            with ThreadPoolExecutor(max_workers=8) as pool:
                for sym,hb,err in pool.map(load_hour,others):
                    if hb:bars[sym]=hb
                    else:print("CANDLE_DATA_UNAVAILABLE",sym,err or "empty",flush=True)
            for pid in ids:
                try:rebalance(pid,t,bars,m,fastbars)
                except Exception as e:print("REBALANCE_ERROR",pid,str(e),flush=True)
            print("PAPER_REFRESH risk="+str(m["score"])+" fast="+str(fast["score"])+" portfolios="+str(len(ids)),flush=True)
        except Exception as e:
            with LOCK:S.update(error=str(e),confidence=0)
            print("MARKET_DATA_ERROR",str(e),flush=True)
        time.sleep(REFRESH)
def dashboard():
    with conn() as c: ids=[x[0] for x in c.execute("SELECT id FROM portfolios ORDER BY rowid DESC")]
    with conn() as c: market_history=[float(x[0]) for x in c.execute("SELECT score FROM market_risk_history ORDER BY id DESC LIMIT 60").fetchall()][::-1]
    return {"mode":"PAPER_ONLY","market":S["market"],"marketHistory":market_history,"drivers":S.get("drivers",{}),"driversUpdated":S.get("drivers_updated",0),"confidence":S["confidence"],"updated":S["updated"],"priceUpdated":S["price_updated"],"priceRefreshSeconds":PRICE_REFRESH,"marketStale":bool(S["updated"] and time.time()-S["updated"]>REFRESH*3),"error":S["error"],"portfolios":[portfolio(x) for x in ids]}
def send(h,code,obj):
    b=json.dumps(obj,ensure_ascii=False,default=str).encode();h.send_response(code);h.send_header("Content-Type","application/json; charset=utf-8");h.send_header("Cache-Control","no-store");h.send_header("Content-Length",str(len(b)));h.end_headers();h.wfile.write(b)
HTML=r'''<!doctype html><html lang="ar" dir="rtl"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>BalanceGuard Paper</title><style>
 :root{color-scheme:dark;--bg:#070f1d;--p:#101f38;--p2:#192d4b;--t:#f2f7ff;--m:#a9bad3;--l:#304968;--a:#65b5ff;--g:#35e0b2;--y:#ffd166;--r:#ff6685;--shadow:0 14px 34px rgba(0,0,0,.26)}*{box-sizing:border-box}.price-tape{position:sticky;top:0;z-index:30;display:flex;align-items:center;gap:12px;overflow:hidden;padding:8px 10px;margin:0 -1px 12px;background:color-mix(in srgb,var(--p) 94%,var(--a));border:1px solid var(--l);border-radius:13px;box-shadow:0 8px 22px #0003}.tape-status{display:flex;align-items:center;gap:6px;white-space:nowrap;font-size:10px;font-weight:800;color:var(--g);z-index:2;background:var(--p);padding:4px;border-radius:8px}.tape-status i{width:7px;height:7px;background:var(--g);border-radius:50%;box-shadow:0 0 9px var(--g)}.price-tape-track{display:flex;align-items:center;gap:24px;white-space:nowrap;min-width:max-content;animation:tapeMove 38s linear infinite}.price-tape:hover .price-tape-track{animation-play-state:paused}.tape-item{display:flex;align-items:center;gap:6px;font-size:11px}.tape-item strong{font-variant-numeric:tabular-nums}.tape-item small{font-size:10px}.tape-item.up strong{animation:priceUp .65s ease}.tape-item.down strong{animation:priceDown .65s ease}@keyframes tapeMove{from{transform:translateX(0)}to{transform:translateX(-50%)}}@keyframes priceUp{50%{color:var(--g);text-shadow:0 0 12px var(--g)}}@keyframes priceDown{50%{color:var(--r);text-shadow:0 0 12px var(--r)}}.risk-hero{display:flex;align-items:center;justify-content:center;gap:20px;padding:14px;margin:0 0 13px;border-radius:15px;background:linear-gradient(110deg,var(--p2),color-mix(in srgb,var(--p2) 78%,var(--a)));border:1px solid var(--l)}.risk-gauge{width:116px;height:116px;flex:0 0 116px;border-radius:50%;display:grid;place-items:center;background:conic-gradient(var(--risk-color) var(--risk-angle),color-mix(in srgb,var(--m) 17%,transparent) 0);position:relative}.risk-gauge:before{content:"";position:absolute;inset:9px;border-radius:50%;background:var(--p);border:1px solid var(--l)}.risk-gauge>div{position:relative;z-index:1;text-align:center}.risk-gauge b{font-size:35px;font-weight:950;font-variant-numeric:tabular-nums}.risk-gauge small{display:block;font-size:10px}.risk-hero-copy{display:flex;flex-direction:column;gap:8px;min-width:0}.risk-hero-copy strong{font-size:18px}.risk-hero-copy span{color:var(--a);font-weight:800}.risk-hero-copy small{font-size:10px}@media(max-width:600px){.risk-hero{justify-content:space-around;gap:12px}.risk-gauge{width:102px;height:102px;flex-basis:102px}.risk-gauge b{font-size:31px}.risk-hero-copy strong{font-size:15px}.price-tape{border-radius:0;margin:0 -2% 10px;padding:7px 9px}}@media(prefers-reduced-motion:reduce){.price-tape-track{animation:none}.tape-item.up strong,.tape-item.down strong{animation:none}*{scroll-behavior:auto!important;transition:none!important}}body{margin:0;background:radial-gradient(ellipse at 12% 0%,rgba(45,105,190,.13),transparent 34%),var(--bg);color:var(--t);font-family:system-ui,-apple-system,"Segoe UI",sans-serif;padding:16px 0;font-size:14px;letter-spacing:.05px}body.light{color-scheme:light;--bg:#f3f6fc;--p:#fff;--p2:#f2f6fc;--t:#18263c;--m:#6b7d96;--l:#dce5f1;--a:#3478e5;--g:#079b78;--y:#b7791f;--r:#dc4661;--shadow:0 10px 26px rgba(30,55,90,.07);background:radial-gradient(ellipse at 90% 0%,rgba(75,135,230,.10),transparent 34%),var(--bg)}.wrap{width:94%;max-width:960px;margin:0 auto;padding-bottom:76px}.top,.row{display:flex;align-items:center;justify-content:space-between;gap:10px}.top{margin:0 0 14px}.brand{display:flex;align-items:center;gap:10px}.logo{background:linear-gradient(135deg,#397df0,#22c6a0);padding:10px 12px;border-radius:12px;font-weight:900;box-shadow:0 6px 18px rgba(55,130,230,.24)}.card{background:linear-gradient(145deg,color-mix(in srgb,var(--p) 96%,#397df0),var(--p) 58%,color-mix(in srgb,var(--p) 90%,#16c7a3));border:1px solid color-mix(in srgb,var(--l) 82%,var(--a));border-radius:17px;padding:13px;margin:10px 0;box-shadow:var(--shadow),inset 0 1px 0 rgba(255,255,255,.035)}.muted,small{color:var(--m)}.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:10px}.metric b{display:block;font-size:24px;margin:6px 0}.btn,input{font:inherit}.btn{background:var(--p2);border:1px solid var(--l);border-radius:10px;color:var(--t);padding:8px 11px;transition:transform .15s,border-color .15s,filter .15s}.btn:active{transform:scale(.98)}.btn:hover{border-color:var(--a);filter:brightness(1.06)}.primary{background:linear-gradient(135deg,var(--a),#397de8);border-color:transparent;color:white;box-shadow:0 5px 14px rgba(55,125,230,.2)}.pill{border:1px solid var(--l);border-radius:20px;padding:4px 8px;font-size:12px}.good{color:var(--g)}.warn{color:var(--y)}.bad{color:var(--r)}.factors,.actions{display:flex;gap:7px;flex-wrap:wrap;margin-top:10px}.factor{border:1px solid var(--l);border-radius:9px;padding:6px;font-size:12px;color:var(--m)}h2{font-size:17px}.risk-overview{padding:17px;background:linear-gradient(135deg,var(--p),color-mix(in srgb,var(--p) 86%,var(--a)))}.risk-heading{display:flex;align-items:center;justify-content:space-between;gap:14px;margin-bottom:14px}.risk-heading h2{margin:5px 0;font-size:18px}.eyebrow{font-size:9px;letter-spacing:1.5px;color:var(--a);font-weight:800}.risk-total{text-align:center;min-width:82px;padding:9px 12px;border:1px solid var(--l);border-radius:13px;background:var(--p2)}.risk-total b{display:block;font-size:25px;line-height:1.2;font-variant-numeric:tabular-nums}.risk-total small{font-size:10px}.risk-filters{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.risk-filter{padding:11px 12px;border:1px solid var(--l);border-radius:12px;background:var(--p2);min-width:0}.risk-filter-top{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:8px}.risk-filter-name{font-size:12px;font-weight:750}.risk-filter-pct{font-size:13px;font-weight:800;font-variant-numeric:tabular-nums}.risk-track{height:8px;border-radius:20px;background:color-mix(in srgb,var(--m) 17%,transparent);overflow:hidden}.risk-track i{height:100%;display:block;border-radius:20px;transition:width .35s ease}.risk-filter-detail{display:flex;justify-content:space-between;gap:8px;margin-top:7px;color:var(--m);font-size:10px}.market-drivers-card{margin-top:12px;overflow:hidden}.market-drivers-card h2{margin:0 0 3px;font-size:15px}.market-drivers-list{display:flex;flex-direction:column;margin-top:9px;border-top:1px solid var(--l)}.market-driver-row{display:grid;box-sizing:border-box;width:100%;max-width:100%;grid-template-columns:minmax(0,45%) minmax(0,55%);direction:rtl;align-items:center;gap:6px;padding:9px 3px;border-bottom:1px solid var(--l);min-height:64px;overflow:hidden}.market-driver-identity{grid-column:1;display:flex;direction:rtl;align-items:center;gap:7px;min-width:0;text-align:right}.market-driver-logo{width:32px;height:32px;flex:0 0 32px;border-radius:11px;display:flex;align-items:center;justify-content:center;background:color-mix(in srgb,var(--driver-accent) 17%,var(--p2));border:1px solid color-mix(in srgb,var(--driver-accent) 55%,var(--l));color:var(--driver-accent);font-weight:900;font-size:10px}.market-driver-copy{display:flex;flex-direction:column;gap:2px;min-width:0}.market-driver-copy b{font-size:11px;line-height:1.25;color:var(--t);white-space:normal}.market-driver-copy small{font-size:8px;line-height:1.2;color:var(--m);white-space:normal;overflow-wrap:anywhere}.market-driver-copy .market-driver-source{font-size:7px}.market-driver-data{grid-column:2;direction:ltr;display:flex;flex-direction:column;align-items:stretch;justify-content:center;gap:4px;min-width:0;width:100%;max-width:100%;overflow:hidden;text-align:left;box-sizing:border-box}.market-driver-topline{display:flex;width:100%;max-width:100%;box-sizing:border-box;direction:rtl;align-items:center;justify-content:space-between;gap:5px;min-width:0;flex-wrap:nowrap}.market-driver-daily{display:inline-flex;box-sizing:border-box;align-items:center;justify-content:center;gap:5px;min-width:0;flex:1 1 108px;padding:7px 6px;border-radius:10px;font-size:14px;font-weight:950;line-height:1.1;letter-spacing:-.25px;font-variant-numeric:tabular-nums;border:1px solid currentColor;box-shadow:0 2px 10px color-mix(in srgb,currentColor 16%,transparent);white-space:nowrap}.market-driver-daily small{font-size:9px;font-weight:800;opacity:.9;letter-spacing:0}.market-driver-daily.positive{color:#20c997;background:linear-gradient(135deg,#20c99724,#20c9970c);border-color:#20c99775}.market-driver-daily.negative{color:#ff637d;background:linear-gradient(135deg,#ff637d26,#ff637d0c);border-color:#ff637d80}.market-driver-daily.neutral{color:#a8b4c8;background:#a8b4c818;border-color:#a8b4c855}.market-driver-risk{display:flex;box-sizing:border-box;align-items:center;gap:5px;direction:ltr;padding:4px 6px;border-radius:9px;background:color-mix(in srgb,var(--a) 12%,var(--p2));border:1px solid color-mix(in srgb,var(--a) 28%,var(--l));min-width:0;flex:0 1 88px;justify-content:space-between}.market-driver-risk small{font-size:10px;color:var(--m);font-weight:700;white-space:nowrap;direction:rtl}.market-driver-hour span{font-size:8px;color:var(--m);white-space:nowrap}.market-driver-risk b{font-size:19px;font-weight:950;line-height:1.1;letter-spacing:-.4px;font-variant-numeric:tabular-nums;unicode-bidi:isolate;text-shadow:0 1px 8px color-mix(in srgb,currentColor 20%,transparent)}.market-driver-hour{display:flex;align-items:center;justify-content:flex-start;gap:6px;direction:rtl}.market-driver-hour b{font-size:9px;font-weight:800;unicode-bidi:isolate;font-variant-numeric:tabular-nums}.market-driver-hour b.positive{color:#16a36a}.market-driver-hour b.negative{color:#f05b70}.market-driver-hour b.neutral{color:var(--m)}@media(max-width:600px){.market-driver-row{grid-template-columns:minmax(0,45%) minmax(0,55%);gap:5px;padding:8px 2px;min-height:60px}.market-driver-logo{width:29px;height:29px;flex-basis:29px;border-radius:9px;font-size:9px}.market-driver-identity{gap:6px}.market-driver-copy b{font-size:10px}.market-driver-copy small{font-size:7px}.market-driver-copy .market-driver-source{font-size:6px}.market-driver-daily{min-width:0;flex-basis:102px;font-size:13px;padding:6px 5px;gap:4px}.market-driver-daily small{font-size:8px}.market-driver-risk{min-width:0;flex-basis:82px;padding:4px 5px}.market-driver-risk small{font-size:9px}.market-driver-risk b{font-size:17px}.market-driver-hour span{font-size:7px}.market-driver-hour b{font-size:8px}}.risk-legend{display:flex;gap:12px;flex-wrap:wrap;margin-top:13px;color:var(--m);font-size:10px}.risk-legend span{display:flex;align-items:center;gap:5px}.legend-dot{width:7px;height:7px;border-radius:50%;display:inline-block}.legend-dot.low{background:var(--g)}.legend-dot.mid{background:var(--y)}.legend-dot.high{background:var(--r)}.risk-empty{grid-column:1/-1;text-align:center;color:var(--m);padding:15px}@media(max-width:600px){.coin-compact-row{grid-template-columns:34px minmax(0,.8fr) minmax(0,1.1fr) minmax(0,1fr);gap:5px;padding:7px 6px}.coin-logo-wrap{width:29px;height:29px}.coin-logo{width:24px;height:24px}.coin-compact-metric b{font-size:10px}.coin-compact-metric small{font-size:8px}.risk-overview{padding:13px}.risk-filters{grid-template-columns:1fr;gap:7px}.risk-filter{padding:9px 10px}.risk-heading h2{font-size:16px}.risk-total b{font-size:22px}}.stats{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;margin:12px 0}.riskbar{height:7px;background:var(--p2);border-radius:9px;overflow:hidden;min-width:65px}.riskbar i{display:block;height:100%;background:var(--g)}.riskchart{width:112px;height:34px;display:block}.marketchart{width:100%;height:92px;display:block;margin-top:8px}.danger{color:var(--r);border-color:var(--r)}.stats div{background:var(--p2);border:1px solid var(--l);border-radius:11px;padding:10px;min-width:0}.stats b{display:block;margin-top:5px;font-size:15px;font-variant-numeric:tabular-nums}table{width:100%;border-collapse:collapse;white-space:nowrap;font-size:13px}td,th{text-align:right;padding:10px 11px;border-bottom:1px solid var(--l)}th{color:var(--m);font-weight:700;background:var(--p2)}.scroll{width:100%;max-width:100%;overflow-x:auto;overflow-y:hidden;overscroll-behavior-x:contain;-webkit-overflow-scrolling:touch;scrollbar-width:thin;scrollbar-color:var(--a) var(--p2);border:1px solid var(--l);border-radius:12px}.scroll::-webkit-scrollbar{height:7px}.scroll::-webkit-scrollbar-track{background:var(--p2);border-radius:8px}.scroll::-webkit-scrollbar-thumb{background:var(--a);border-radius:8px}.holdings-heading{display:flex;align-items:center;justify-content:space-between;gap:8px;color:var(--m);font-size:11px;padding:7px 3px}.holdings-heading strong{color:var(--a);font-size:13px}.holdings-grid{display:flex;flex-direction:column;gap:0;border-top:1px solid var(--l)}.coin-risk-detail{display:flex;align-items:center;gap:8px;flex-wrap:wrap;padding:0 5px 8px;font-size:10px;color:var(--m)}.coin-risk-detail b{font-size:11px}.coin-risk-detail small{flex-basis:100%;line-height:1.5;overflow-wrap:anywhere}.coin-compact-row{display:flex;flex-direction:row;direction:rtl;align-items:center;justify-content:space-between;gap:12px;min-width:0;padding:11px 5px;border-bottom:1px solid var(--l);background:transparent;border-radius:0}.coin-compact-identity{display:flex;flex-direction:row;align-items:center;justify-content:flex-start;gap:8px;min-width:100px;flex:0 0 auto;direction:rtl}.coin-compact-identity>b{font-size:12px;font-weight:850;color:var(--t);line-height:1.1;white-space:nowrap}.coin-logo-wrap{width:38px;height:38px;flex:0 0 38px;border-radius:50%;background:var(--p2);border:1px solid var(--l);display:flex;align-items:center;justify-content:center;overflow:hidden}.coin-logo{width:32px;height:32px;object-fit:contain}.coin-compact-details{display:flex;flex:1;min-width:0;align-items:center;justify-content:flex-start;gap:clamp(16px,6vw,42px);direction:ltr}.coin-compact-metric{min-width:0;text-align:left;direction:rtl}.coin-compact-metric small{display:block;color:var(--m);font-size:10px;white-space:nowrap;margin-bottom:4px}.coin-compact-metric b{display:block;font-size:13px;font-variant-numeric:tabular-nums;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.coin-compact-metric .sub-cell{display:block;color:var(--m);font-size:9px;margin-top:2px}.coin-compact-value{text-align:left}.market-driver-row{direction:rtl}.market-driver-identity{direction:rtl}.market-driver-values{direction:ltr;align-items:flex-start;text-align:left}.market-driver-values>small{direction:rtl}.state-pill{display:inline-flex;align-items:center;gap:5px;border:1px solid var(--l);border-radius:20px;padding:5px 9px;font-size:11px;font-weight:700;background:var(--p2)}.state-pill.hold{color:var(--g);border-color:color-mix(in srgb,var(--g) 45%,var(--l))}.state-pill.trim{color:var(--y);border-color:color-mix(in srgb,var(--y) 45%,var(--l))}.state-pill.exit{color:var(--r);border-color:color-mix(in srgb,var(--r) 45%,var(--l))}.value-cell{font-weight:750;font-variant-numeric:tabular-nums}.sub-cell{display:block;color:var(--m);font-size:11px;margin-top:3px}.field{margin:10px 0}.field input,.field textarea{width:100%;padding:10px 12px;background:var(--p2);border:1px solid var(--l);border-radius:10px;color:var(--t);font:inherit;outline:none;transition:border-color .15s,box-shadow .15s}.field input:focus,.field textarea:focus{border-color:var(--a);box-shadow:0 0 0 3px color-mix(in srgb,var(--a) 18%,transparent)}.field textarea{min-height:92px;resize:vertical}.suggest-wrap{position:relative}.suggestions{position:absolute;z-index:20;top:100%;right:0;left:0;background:var(--p);border:1px solid var(--l);border-radius:12px;max-height:230px;overflow:auto;box-shadow:0 10px 28px #0003}.suggestion{display:flex;justify-content:space-between;align-items:center;width:100%;padding:10px 12px;border:0;border-bottom:1px solid var(--l);background:transparent;color:var(--t);text-align:right;font:inherit}.suggestion:last-child{border-bottom:0}.suggestion:active{background:var(--p2)}.selected-coins{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px}.coin-chip{border:1px solid var(--a);border-radius:18px;padding:5px 9px;font-size:12px;background:var(--p2)}.coin-chip button{border:0;background:transparent;color:var(--r);font-weight:bold;margin-right:5px}.coins{display:grid;grid-template-columns:repeat(3,1fr);gap:7px}.coins label{background:var(--p2);padding:8px;border-radius:9px;font-size:13px}.notice{padding:10px;border:1px solid #d69b3d66;color:var(--y);border-radius:12px;font-size:12px;line-height:1.6}.hide{display:none}.bottom{position:fixed;bottom:0;left:0;right:0;background:var(--bg);border-top:1px solid var(--l);text-align:center;padding:10px;color:var(--m);font-size:11px}@media(max-width:700px){.wrap{width:96%;max-width:620px}.grid{grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}.stats{grid-template-columns:repeat(2,minmax(0,1fr))}.stats b{font-size:13px}.assets-table{min-width:1040px}.holdings-hint{font-size:10px}.assets-table td,.assets-table th{padding:9px 10px}.coins{grid-template-columns:repeat(2,minmax(0,1fr));gap:6px}body{padding:12px 0;font-size:13px}.card{padding:11px;border-radius:14px;margin:9px 0}.metric b{font-size:21px}.stats{gap:6px}.stats div{padding:8px}.stats b{font-size:13px}.btn{padding:7px 9px;font-size:12px}.coins label{padding:7px;font-size:12px}.field{margin:9px 0}h2{font-size:16px}.notice{font-size:11px}.bottom{padding:9px 6px}}
.coin-card{display:flex;flex-direction:column;gap:9px;padding:11px 9px;border-bottom:1px solid var(--l);min-width:0;overflow:hidden}.coin-card-top{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);align-items:center;gap:8px;min-width:0}.coin-card-identity{display:flex;align-items:center;gap:8px;min-width:0}.coin-card-identity b{font-size:14px;font-weight:900;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.coin-card-price{text-align:left;min-width:0;display:flex;flex-direction:column;gap:2px}.coin-card-price small,.coin-card-balances small{font-size:9px;color:var(--m)}.coin-card-price b{font-size:14px;font-variant-numeric:tabular-nums;white-space:nowrap}.coin-card-price em,.coin-card-balances em{font-style:normal;font-size:9px;color:var(--m)}.coin-card-price span{font-size:12px;font-weight:850;direction:ltr;text-align:left}.coin-card-balances{display:grid;grid-template-columns:1fr 1fr;gap:8px;padding:8px 9px;border-radius:10px;background:var(--p2);min-width:0}.coin-card-balances>div{display:flex;flex-direction:column;gap:3px;min-width:0}.coin-card-balances>div:last-child{text-align:left}.coin-card-balances b{font-size:13px;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}.coin-card-risk{display:flex;align-items:center;justify-content:space-between;gap:8px;min-width:0}.coin-card-risk b{font-size:12px;font-weight:900;white-space:nowrap}.coin-card-risk span{font-size:10px;color:var(--m);text-align:left;overflow-wrap:anywhere}.coin-card-reason{font-size:10px;line-height:1.5;color:var(--m);overflow-wrap:anywhere;padding:0 2px}@media(max-width:380px){.coin-card{padding:10px 7px;gap:8px}.coin-card-top{grid-template-columns:minmax(0,.85fr) minmax(0,1.15fr);gap:5px}.coin-card-identity{gap:6px}.coin-logo-wrap{width:30px;height:30px;flex-basis:30px}.coin-logo{width:25px;height:25px}.coin-card-identity b{font-size:12px}.coin-card-price b{font-size:12px}.coin-card-price span{font-size:11px}.coin-card-balances{padding:7px;gap:5px}.coin-card-balances b{font-size:12px}.coin-card-risk b{font-size:11px}.coin-card-risk span,.coin-card-reason{font-size:9px}}.market-driver-closed{font-size:9px!important;color:var(--m)!important;font-weight:650!important;background:color-mix(in srgb,var(--m) 10%,var(--p2));border:1px solid var(--l);border-radius:7px;padding:3px 6px;white-space:nowrap}</style><body><main class="wrap"><header class="top"><div class="brand"><div class="logo">BG</div><div><b>BalanceGuard</b><br><small>إدارة المخاطر وإعادة التوازن</small></div></div><button class="btn" id="theme">فاتح / غامق</button></header>
<div id="priceTape" class="price-tape"><span class="tape-status"><i></i> جارٍ الاتصال بالأسعار</span><div id="priceTapeItems" class="price-tape-track"></div></div>
<div class="notice">وضع تجريبي معزول — Paper Trading فقط. لا مفاتيح Bitget ولا أوامر حقيقية ولا رافعة ولا Short.</div>
<div class="card risk-overview"><div class="risk-heading"><div><span class="eyebrow">BALANCEGUARD • EARLY WARNING</span><h2>مراقبة انقلاب السوق</h2><small id="riskReason">جارٍ تحميل آخر قراءة موثوقة...</small></div><div class="risk-total"><b id="riskTotal">--%</b><small>الخطر العام</small></div></div><div class="risk-hero"><div class="risk-gauge" id="riskGauge"><div><b id="riskGaugeValue">--</b><small>/ 100</small></div></div><div class="risk-hero-copy"><strong id="riskExposure">بانتظار البيانات</strong><span id="riskConfidence">جودة البيانات --</span><small id="riskUpdated">آخر تحديث --</small></div></div><div class="risk-filters" id="riskFilters"><div class="risk-empty">جارٍ تحميل مؤشرات المخاطر...</div></div><div id="earlySignals" class="factors"><span class="factor">جارٍ تحليل إشارات الإنذار المبكر...</span></div><div class="risk-legend"><span><i class="legend-dot low"></i> منخفض 0–29%</span><span><i class="legend-dot mid"></i> حذر 30–69%</span><span><i class="legend-dot high"></i> مرتفع 70–100%</span></div></div>
<div class="card market-drivers-card"><div class="row"><div><h2>محركات السوق العالمية</h2><small>قسم مستقل • المؤشرات المؤثرة على سوق العملات</small></div><span class="pill">8 محركات</span></div><div id="marketDrivers" class="market-drivers-list"><div class="risk-empty">جارٍ تحميل محركات السوق...</div></div></div>

<div class="row"><div><h2>محافظ المحاكاة</h2><small id="updated">جارٍ تحديث بيانات المحافظ...</small></div><button class="btn primary" id="open">＋ إنشاء محفظة</button></div>
<div class="card hide" id="form"><div class="row"><b>محفظة جديدة</b><button class="btn" id="close">إغلاق</button></div><div class="field"><label>اسم المحفظة</label><input id="name" value="محفظتي التجريبية"></div><div class="field"><label>رأس المال الافتراضي USDT</label><input id="capital" type="number" value="1000" min="10"></div><p><small>اختر أي عدد من العملات من القائمة أو أضف عدة رموز دفعة واحدة. لا يوجد حد ثابت لعدد العملات.</small></p><div class="coins" id="coins"></div><div class="field"><label>ابحث عن عملة لإضافتها</label><div class="suggest-wrap"><input id="coinSearch" autocomplete="off" placeholder="اكتب اسم العملة أو الرمز مثل SU أو SUI"><div id="coinSuggestions" class="suggestions hide"></div></div><div id="selectedCoins" class="selected-coins"></div><small>الاقتراحات تُسحب من أزواج Bitget Spot/USDT المتاحة حاليًا فقط. اضغط على العملة لإضافتها.</small></div><div class="field"><label>إضافة عدة عملات دفعة واحدة</label><textarea id="bulkSymbols" placeholder="LINK, BTC, SOL, XRP, ADA, ETH, QNT, ENA, NEAR, TIA, WLD"></textarea><small>افصل بين الرموز بفاصلة أو مسافة أو سطر جديد. يقبل أيضًا LINK/USDT.</small></div><p><button class="btn primary" id="create">إنشاء</button> <small id="msg"></small></p></div>
<div id="portfolios"><div class="card">لم تنشئ محافظ بعد.</div></div><h2>آخر عمليات المحاكاة</h2><div class="card scroll"><table><thead><tr><th>الوقت</th><th>العملة</th><th>العملية</th><th>القيمة USDT</th><th>سبب الإجراء</th></tr></thead><tbody id="trades"><tr><td colspan="4">لا توجد عمليات</td></tr></tbody></table></div></main><footer class="bottom">BalanceGuard Paper • Spot فقط • لا أوامر حقيقية</footer>
<script>
var C=['BTC','ETH','SOL','BNB','XRP','ADA','DOGE','LINK','AVAX','DOT','LTC','TRX','BCH','TON','SHIB'],D=null,manualCoins=[],lastPrices={};
function el(x){return document.getElementById(x)}function f(x){return Number(x||0).toLocaleString('en-US',{maximumFractionDigits:2})}function qty(x){return Number(x||0).toLocaleString('en-US',{maximumFractionDigits:8})}function esc(x){return String(x==null?'':x).replace(/[&<>"]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
function api(path,opts){var key=localStorage.getItem('bg-key')||'';opts=opts||{};opts.headers=Object.assign({'Content-Type':'application/json','X-Dashboard-Key':key},opts.headers||{});return fetch(path,opts).then(function(r){if(r.status===401){key=prompt('أدخل رمز الدخول للوحة التحكم');if(!key)throw Error('يلزم رمز الدخول');localStorage.setItem('bg-key',key);opts.headers['X-Dashboard-Key']=key;return fetch(path,opts)}return r}).then(function(r){return r.json().then(function(j){if(!r.ok)throw Error(j.error||'تعذر تنفيذ الطلب');return j})})}
function lineChart(canvas,values){if(!canvas)return;var w=Math.max(80,canvas.clientWidth||112),h=canvas.clientHeight||34,ratio=window.devicePixelRatio||1;canvas.width=w*ratio;canvas.height=h*ratio;var c=canvas.getContext('2d');c.scale(ratio,ratio);c.clearRect(0,0,w,h);c.strokeStyle=getComputedStyle(document.body).getPropertyValue('--l');c.lineWidth=1;[0.25,0.5,0.75].forEach(function(y){c.beginPath();c.moveTo(0,h*y);c.lineTo(w,h*y);c.stroke()});if(!values||!values.length)return;var a=values.slice(-60);c.strokeStyle=getComputedStyle(document.body).getPropertyValue('--a');c.lineWidth=2;c.beginPath();a.forEach(function(v,i){var x=4+i*(w-8)/Math.max(1,a.length-1),y=h-4-(Math.max(0,Math.min(100,v))/100)*(h-8);if(i)c.lineTo(x,y);else c.moveTo(x,y)});c.stroke()}
function render(){if(!D)return;var m=D.market;if(m){el('riskTotal').textContent=m.score+'%';var riskCol=m.score<25?'#35e0b2':m.score<55?'#ffd166':m.score<85?'#ff9d52':'#ff6685';el('riskGauge').style.setProperty('--risk-angle',(Math.max(0,Math.min(100,m.score))*3.6)+'deg');el('riskGauge').style.setProperty('--risk-color',riskCol);el('riskGaugeValue').textContent=m.score;el('riskExposure').textContent=(m.score<25?'تعرض كامل':m.score<40?'احتفاظ موسع':m.score<55?'احتفاظ حذر':m.score<70?'تخفيف تدريجي':m.score<85?'دفاع مرتفع':'خروج دفاعي');el('riskConfidence').textContent='ثقة البيانات '+(m.confidence==null?'--':m.confidence+'%');el('riskUpdated').textContent=(D.marketStale?'قراءة محفوظة قديمة • ':'آخر تحديث ')+(D.updated?new Date(D.updated*1000).toLocaleTimeString('ar-EG'):'--');el('riskReason').textContent=(m.factors||[]).slice(0,2).join(' • ')||'لا توجد إشارة حاسمة';var bars=(m.breakdown||[]).map(function(x){var v=Math.max(0,Math.min(100,Number(x.value)||0)),col=v<30?'var(--g)':v<70?'var(--y)':'var(--r)';return '<div class="risk-filter"><div class="risk-filter-top"><span class="risk-filter-name">'+esc(x.name)+'</span><b class="risk-filter-pct" style="color:'+col+'">'+v+'%</b></div><div class="risk-track"><i style="width:'+v+'%;background:'+col+'"></i></div><div class="risk-filter-detail"><span>'+esc(x.detail)+'</span><span>'+x.points+'/'+x.max+' نقطة</span></div></div>'}).join('');var driverMeta={NASDAQ:['N','ناسداك 100','شركات التكنولوجيا'],SPX:['500','S&P 500','الأسهم الأمريكية'],DXY:['$','DXY','قوة الدولار'],VIX:['VIX','VIX','التقلب والخوف'],US10Y:['10Y','US10Y','عائد السندات'], 'USDT.D':['₮','USDT Dominance','هيمنة التيثر'],BTC_BOOK:['₿','BTC Spot Book','دفتر أوامر BTC الفوري'],BTC_FUNDING:['ƒ','BTC Funding','معدل التمويل']};var driverKeys=['NASDAQ','SPX','DXY','VIX','US10Y','USDT.D','BTC_BOOK','BTC_FUNDING'];var drivers=D.drivers||m.drivers||{};var macroRows=driverKeys.map(function(k,i){var d=drivers[k]||{},meta=driverMeta[k],oldData=d.updated_ts&&Date.now()/1000-Number(d.updated_ts)>900,v=d.risk==null?null:Math.max(0,Math.min(100,Number(d.risk)||0)),col=v==null?'var(--m)':v<30?'var(--g)':v<70?'var(--y)':'var(--r)',n24=(k==='BTC_FUNDING'?d.oiChange5m:k==='BTC_BOOK'?d.value:d.change24h)==null?null:Number(k==='BTC_FUNDING'?d.oiChange5m:k==='BTC_BOOK'?d.value:d.change24h),n1=k==='BTC_FUNDING'?(d.value==null?null:Number(d.value)):d.change1h==null?(d.fundingChange==null?null:Number(d.fundingChange)):Number(d.change1h),dailyLabel=k==='BTC_FUNDING'?'OI 5د':k==='BTC_BOOK'?'عمق شراء':'24س',c24=d.status==='السوق مغلق'?'السوق مغلق':n24==null?'—':(n24>0?'+':'')+n24.toFixed(2)+'%',c1=d.status==='السوق مغلق'?'السوق مغلق':n1==null?'—':(n1>0?'+':'')+n1.toFixed(2)+'%',dailyClass=n24==null?'neutral':k==='BTC_BOOK'?(n24>=50?'positive':'negative'):n24>0?'positive':n24<0?'negative':'neutral',pal=['#f59e0b','#64748b','#22c55e','#a78bfa','#38bdf8','#14b8a6','#f97316','#c084fc'];return '<div class="market-driver-row"><div class="market-driver-identity"><div class="market-driver-logo" style="--driver-accent:'+pal[i]+'">'+meta[0]+'</div><div class="market-driver-copy"><b>'+meta[1]+'</b><small>'+meta[2]+'</small><small class="market-driver-source">'+esc(d.source||'مصدر البيانات')+' · '+(d.status==='السوق مغلق'?'السوق مغلق':oldData?'قراءة محفوظة قديمة':(d.quality||d.status||'غير متاح'))+'</small></div></div><div class="market-driver-data"><div class="market-driver-topline">'+(d.status==='السوق مغلق'?'<span class="market-driver-closed">السوق مغلق</span>':'<span class="market-driver-daily '+dailyClass+'"><small>'+dailyLabel+'</small><b dir="ltr">'+c24+'</b></span>')+(d.status==='السوق مغلق'?'':'<span class="market-driver-risk"><small>الخطر</small><b style="color:'+col+'" dir="ltr">'+(v==null?'—':v.toFixed(0)+'%')+'</b></span>')+'</div>'+(d.status==='السوق مغلق'?'':'<div class="market-driver-hour"><span>'+(k==='BTC_FUNDING'?'معدل التمويل':'تغير الساعة')+'</span><b class="'+(n1==null?'neutral':n1>0?'positive':n1<0?'negative':'neutral')+'" dir="ltr">'+c1+'</b></div>')+'</div></div>'}).join('');el('marketDrivers').innerHTML=macroRows;el('riskFilters').innerHTML=bars||'<div class="risk-empty">لا توجد بيانات كافية لتقييم الفلاتر</div>';var fs=m.fastSignals||[];el('earlySignals').innerHTML=fs.length?fs.map(function(x){return '<span class="factor bad">'+esc(x.name)+' · '+esc(x.value)+' · وزن '+esc(x.weight)+'</span>'}).join(''):'<span class="factor good">لا توجد إشارة إنذار مبكر مؤكدة حاليًا</span>';}el('updated').textContent=D.priceUpdated?'آخر تحديث للأسعار '+new Date(D.priceUpdated*1000).toLocaleTimeString('ar-EG'):'بانتظار تحديث الأسعار';el('updated').textContent=D.updated?new Date(D.updated*1000).toLocaleString('ar-EG'):(D.error||'بانتظار البيانات');
var ps=D.portfolios||[];var tape=[];ps.forEach(function(p){(p.assets||[]).forEach(function(a){if(a.priceLive&&a.price>0)tape.push(a)})});var tapeHtml=tape.map(function(a){var prev=lastPrices[a.symbol],move=prev==null?0:a.price>prev?1:a.price<prev?-1:0;lastPrices[a.symbol]=a.price;return '<span class="tape-item '+(move>0?'up':move<0?'down':'')+'"><b>'+esc(a.symbol)+'</b><strong>'+f(a.price)+'</strong><small class="'+(a.change24h>0?'good':a.change24h<0?'bad':'muted')+'">'+(a.change24h>0?'+':'')+f(a.change24h)+'%</small></span>'}).join('');el('priceTapeItems').innerHTML=tapeHtml+tapeHtml;el('priceTape').querySelector('.tape-status').innerHTML='<i></i> مباشر · Bitget Spot · كل 5ث · '+(D.priceUpdated?new Date(D.priceUpdated*1000).toLocaleTimeString('ar-EG'):'--');el('portfolios').innerHTML=ps.length?ps.map(function(p){var h='<article class="card"><div class="row"><div><b>'+esc(p.name)+'</b><br><span class="pill '+(p.active?'good':'warn')+'">'+(p.active?'مفعلة':'متوقفة')+'</span></div><div class="actions"><button class="btn" data-toggle="'+p.id+'">'+(p.active?'إيقاف':'تشغيل')+'</button><button class="btn" data-rebalance="'+p.id+'">إعادة توازن</button><button class="btn" data-finish="'+p.id+'">إنهاء</button><button class="btn danger" data-delete="'+p.id+'">حذف المحفظة</button></div></div><div class="stats"><div><small>إجمالي المحفظة</small><b>'+f(p.equity)+' USDT</b></div><div><small>قيمة العملات المملوكة</small><b>'+f(p.invested)+' USDT</b></div><div><small>الرصيد النقدي المتاح</small><b>'+f(p.cash)+' USDT</b></div><div><small>خطر المحفظة</small><b class="'+(p.riskScore==null?'muted':p.riskScore<40?'good':p.riskScore<70?'warn':'bad')+'">'+(p.riskScore==null?'بانتظار البيانات':f(p.riskScore)+'/100')+'</b><small>'+esc(p.riskLabel||'')+'</small></div><div><small>الربح / الخسارة</small><b class="'+(p.pnl>=0?'good':'bad')+'">'+(p.pnl>=0?'+':'')+f(p.pnl)+' ('+f(p.pnlPct)+'%)</b></div></div><div class="holdings-heading"><strong>تفاصيل العملات والأرصدة</strong><span>'+esc(p.dataWarning||'')+'</span></div><div class="holdings-grid">';p.assets.forEach(function(a){var ch=a.change24h,chg=ch==null?'--':(ch>0?'+':'')+Number(ch).toFixed(2)+'%';h+='<div class="coin-card"><div class="coin-card-top"><div class="coin-card-identity"><div class="coin-logo-wrap"><img class="coin-logo" src="https://assets.coincap.io/assets/icons/'+encodeURIComponent(a.symbol.toLowerCase())+'@2x.png" alt="" loading="lazy" onerror="this.style.display=\'none\'"></div><b>'+esc(a.symbol)+'</b></div><div class="coin-card-price"><small>السعر الحالي</small><b>'+f(a.price)+' <em>USDT</em></b><span class="'+(ch==null?'muted':ch>0?'good':ch<0?'bad':'muted')+'">'+chg+' <small>24س</small></span></div></div><div class="coin-card-balances"><div><small>الكمية المملوكة</small><b>'+qty(a.qty)+'</b></div><div><small>القيمة الحالية</small><b>'+f(a.value)+' <em>USDT</em></b></div></div><div class="coin-card-risk"><b class="'+(a.risk==null?'muted':a.risk<30?'good':a.risk<60?'warn':'bad')+'">الخطر '+(a.risk==null?'—':f(a.risk)+'/100')+'</b><span>'+esc(a.state||'بانتظار التقييم')+'</span></div><div class="coin-card-reason">'+esc(a.reason||'لا توجد أسباب مسجلة بعد')+'</div></div>'});return h+'</div></article>'}).join(''):'<div class="card">لا توجد محافظ بعد. أنشئ أول محفظة تجريبية.</div>';
document.querySelectorAll('[data-toggle]').forEach(function(b){b.onclick=function(){toggleP(b.getAttribute('data-toggle'))}});document.querySelectorAll('[data-rebalance]').forEach(function(b){b.onclick=function(){rebalanceP(b.getAttribute('data-rebalance'))}});document.querySelectorAll('[data-finish]').forEach(function(b){b.onclick=function(){finishP(b.getAttribute('data-finish'))}});document.querySelectorAll('[data-delete]').forEach(function(b){b.onclick=function(){deleteP(b.getAttribute('data-delete'))}});ps.forEach(function(p){p.assets.forEach(function(a){lineChart(el('chart-'+a.symbol),a.riskHistory)})});var ts=[];ps.forEach(function(p){(p.trades||[]).forEach(function(t){ts.push(t)})});ts.sort(function(a,b){return b.id-a.id});el('trades').innerHTML=ts.length?ts.slice(0,15).map(function(t){return '<tr><td>'+new Date(t.created).toLocaleTimeString('ar-EG')+'</td><td>'+t.symbol+'</td><td class="'+(t.side==='BUY'?'good':'bad')+'">'+(t.side==='BUY'?'شراء افتراضي':'بيع افتراضي')+'</td><td>'+f(t.notional)+'</td><td>'+esc(t.reason||'إعادة توازن')+'</td></tr>'}).join(''):'<tr><td colspan="5">لا توجد عمليات</td></tr>'}
function load(){api('/api/dashboard').then(function(x){D=x;render()}).catch(function(e){el('status').textContent=e.message})}
el('theme').onclick=function(){document.body.classList.toggle('light');localStorage.setItem('bg-theme',document.body.classList.contains('light')?'light':'dark')};if(localStorage.getItem('bg-theme')==='light')document.body.classList.add('light');
el('coins').innerHTML=C.map(function(c,i){return '<label><input type="checkbox" value="'+c+'" '+(i<5?'checked':'')+'> '+c+'/USDT</label>'}).join('');
el('open').onclick=function(){el('form').classList.remove('hide')};el('close').onclick=function(){el('form').classList.add('hide')};
function drawSelectedCoins(){el('selectedCoins').innerHTML=manualCoins.map(function(s){return '<span class="coin-chip">'+esc(s)+'<button type="button" data-remove-coin="'+esc(s)+'" aria-label="حذف '+esc(s)+'">×</button></span>'}).join('');el('selectedCoins').querySelectorAll('[data-remove-coin]').forEach(function(b){b.onclick=function(){manualCoins=manualCoins.filter(function(x){return x!==b.getAttribute('data-remove-coin')});drawSelectedCoins()}})}
el('coinSearch').oninput=function(){var q=el('coinSearch').value.trim();if(!q){el('coinSuggestions').classList.add('hide');return}api('/api/symbols?q='+encodeURIComponent(q)).then(function(r){var list=(r.symbols||[]).filter(function(x){return manualCoins.indexOf(x.symbol)<0});el('coinSuggestions').innerHTML=list.length?list.map(function(x){return '<button type="button" class="suggestion" data-symbol="'+esc(x.symbol)+'"><b>'+esc(x.symbol)+'/USDT</b><small>'+f(x.price)+' USDT</small></button>'}).join(''):'<div class="suggestion">لا توجد عملات مطابقة مدرجة حاليًا</div>';el('coinSuggestions').classList.remove('hide');el('coinSuggestions').querySelectorAll('[data-symbol]').forEach(function(b){b.onclick=function(){var sym=b.getAttribute('data-symbol');if(manualCoins.indexOf(sym)<0)manualCoins.push(sym);el('coinSearch').value='';el('coinSuggestions').classList.add('hide');drawSelectedCoins()}})}).catch(function(e){el('coinSuggestions').innerHTML='<div class="suggestion">تعذر تحميل اقتراحات Bitget: '+esc(e.message)+'</div>';el('coinSuggestions').classList.remove('hide')})};
document.addEventListener('click',function(e){if(!e.target.closest('.suggest-wrap'))el('coinSuggestions').classList.add('hide')});
el('create').onclick=function(){var sy=Array.from(document.querySelectorAll('#coins input:checked')).map(function(x){return x.value});var bulk=el('bulkSymbols').value.split(/[\s,;]+/).map(function(x){return x.trim().toUpperCase().replace(/\/USDT$/i,'')}).filter(Boolean);sy=Array.from(new Set(sy.concat(manualCoins,bulk)));if(!sy.length){el('msg').textContent='اختر عملة واحدة على الأقل أو أدخل رموز العملات';return}api('/api/portfolios',{method:'POST',body:JSON.stringify({name:el('name').value,capital:Number(el('capital').value),symbols:sy})}).then(function(){el('form').classList.add('hide');load()}).catch(function(e){el('msg').textContent=e.message})};
window.toggleP=function(id){api('/api/portfolios/'+id+'/toggle',{method:'POST'}).then(load).catch(function(e){alert(e.message)})};window.rebalanceP=function(id){api('/api/portfolios/'+id+'/rebalance',{method:'POST'}).then(load).catch(function(e){alert(e.message)})};window.finishP=function(id){if(!confirm('إنهاء هذه المحفظة؟ سيتم إيقاف التحديث وإعادة التوازن مع الاحتفاظ بالسجل.'))return;api('/api/portfolios/'+id+'/finish',{method:'POST'}).then(load).catch(function(e){alert(e.message)})};window.deleteP=function(id){if(!confirm('حذف المحفظة نهائيًا مع جميع أصولها وسجل عملياتها؟ لا يمكن التراجع.'))return;api('/api/portfolios/'+id+'/delete',{method:'POST'}).then(load).catch(function(e){alert(e.message)})};
window.addEventListener('resize',function(){if(D)render()});load();setInterval(load,5000);
</script></body></html>'''
class H(BaseHTTPRequestHandler):
    def log_message(self,*a):pass
    def auth(self):
        p=os.environ.get("DASHBOARD_PASSWORD","")
        if not p or self.headers.get("X-Dashboard-Key","")==p:return True
        send(self,401,{"error":"رمز الدخول غير صحيح"});return False
    def body(self):
        n=int(self.headers.get("Content-Length","0"));return json.loads(self.rfile.read(min(n,100000)).decode() or "{}")
    def do_GET(self):
        if self.path=="/":
            b=HTML.encode();self.send_response(200);self.send_header("Content-Type","text/html; charset=utf-8");self.send_header("Content-Length",str(len(b)));self.end_headers();self.wfile.write(b);return
        if self.path=="/health":return send(self,200,{"ok":True,"mode":"PAPER_ONLY"})
        if self.path.startswith("/api/") and not self.auth():return
        if self.path.startswith("/api/symbols"):
            from urllib.parse import urlparse,parse_qs
            q=parse_qs(urlparse(self.path).query).get("q",[""])[0].strip().upper()
            if not q:return send(self,200,{"symbols":[]})
            try:
                with LOCK: available=dict(S["tickers"])
                if not available: available=tickers()
                matches=[{"symbol":s,"price":v["price"]} for s,v in available.items() if q in s]
                matches.sort(key=lambda x:(not x["symbol"].startswith(q),x["symbol"]))
                return send(self,200,{"symbols":matches[:12],"source":"Bitget Spot USDT"})
            except Exception as e:return send(self,503,{"error":"تعذر جلب قائمة أزواج Bitget Spot: "+str(e)[:100]})
        if self.path=="/api/dashboard":return send(self,200,dashboard())
        if self.path.startswith("/api/portfolios/"):
            p=portfolio(self.path.split("/")[3]);return send(self,200,p) if p else send(self,404,{"error":"المحفظة غير موجودة"})
        return send(self,404,{"error":"Not found"})
    def do_POST(self):
        if not self.auth():return
        try:
            if self.path=="/api/portfolios":
                x=self.body();cash=float(x.get("capital",0));sy=list(dict.fromkeys(str(s).strip().upper().replace("/USDT","") for s in x.get("symbols",[])))
                if not 10<=cash<=100000000:return send(self,400,{"error":"رأس المال يجب أن يكون بين 10 و100,000,000 USDT"})
                if not sy or any(not s or not s.isalnum() or len(s)>20 for s in sy):return send(self,400,{"error":"أدخل رموز عملات صحيحة، كل رمز بحروف وأرقام فقط"})
                available=set(S["tickers"])
                if not available:
                    try: available=set(tickers())
                    except Exception as e:return send(self,503,{"error":"تعذر التحقق من أزواج Bitget Spot الآن: "+str(e)[:100]})
                missing=[s for s in sy if s not in available]
                if missing:return send(self,400,{"error":"لا يوجد زوج Spot مقابل USDT لهذه العملات على Bitget أو الرمز غير صحيح: "+", ".join(missing)})
                pid=str(uuid.uuid4())
                with conn() as c:
                    c.execute("INSERT INTO portfolios VALUES(?,?,?,?,?,?)",(pid,str(x.get("name") or "محفظة تجريبية")[:32],cash,cash,1,stamp()))
                    for s in sy:c.execute("INSERT INTO assets(pid,symbol) VALUES(?,?)",(pid,s))
                return send(self,201,{"id":pid,"mode":"PAPER_ONLY"})
            q=self.path.strip("/").split("/")
            if len(q)==4 and q[:2]==["api","portfolios"]:
                pid,action=q[2],q[3]
                with conn() as c:
                    p=c.execute("SELECT * FROM portfolios WHERE id=?",(pid,)).fetchone()
                    if not p:return send(self,404,{"error":"المحفظة غير موجودة"})
                    if action=="toggle":c.execute("UPDATE portfolios SET active=? WHERE id=?",(0 if p["active"] else 1,pid))
                    elif action=="finish":c.execute("UPDATE portfolios SET active=0 WHERE id=?",(pid,))
                    elif action=="delete":
                        c.execute("DELETE FROM trades WHERE pid=?",(pid,))
                        c.execute("DELETE FROM risk_history WHERE pid=?",(pid,))
                        c.execute("DELETE FROM assets WHERE pid=?",(pid,))
                        c.execute("DELETE FROM portfolios WHERE id=?",(pid,))
                if action=="rebalance":
                    with LOCK:t=dict(S["tickers"]);m=S["market"]
                    if not m:return send(self,503,{"error":"بيانات السوق غير جاهزة"})
                    with conn() as c:sy=[x[0] for x in c.execute("SELECT symbol FROM assets WHERE pid=?",(pid,))]
                    b={}
                    for s in sy:
                        try:b[s]=candles(s)
                        except:pass
                    if len(b)!=len(sy):return send(self,503,{"error":"بيانات بعض العملات غير متاحة"})
                    rebalance(pid,t,b,m)
                elif action not in ("toggle","finish","delete"):return send(self,404,{"error":"إجراء غير معروف"})
                return send(self,200,{"ok":True,"deleted":action=="delete","portfolio":portfolio(pid) if action!="delete" else None})
            return send(self,404,{"error":"Not found"})
        except Exception as e:print("API_ERROR",str(e),flush=True);return send(self,400,{"error":str(e)[:200]})
def main():
    py_compile.compile(__file__,doraise=True);print("PY_COMPILE_OK",flush=True)
    init();liquidation_regression_test();threading.Thread(target=macro_engine,daemon=True).start();threading.Thread(target=engine,daemon=True).start();threading.Thread(target=price_engine,daemon=True).start()
    port=int(os.environ.get("PORT","8080"));print("BalanceGuard Paper listening; PAPER_ONLY; database="+DB,flush=True)
    ThreadingHTTPServer(("0.0.0.0",port),H).serve_forever()
if __name__=="__main__":main()
