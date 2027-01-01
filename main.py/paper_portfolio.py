"""BalanceGuard Paper: multi-portfolio Spot risk monitor. Paper-only; no live orders."""
import os, json, time, math, sqlite3, threading, uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

DB = os.environ.get("DB_PATH", "/data/paper_portfolio.db")
if not os.path.isdir(os.path.dirname(DB) or "."):
    DB = os.path.join(os.path.dirname(__file__), "paper_portfolio.db")
FEE, SLIP, REFRESH = .001, .0005, 60
PRICE_REFRESH = 10
COINS = ["BTC","ETH","SOL","BNB","XRP","ADA","DOGE","LINK","AVAX","DOT","LTC","TRX","BCH","TON","SHIB"]
S = {"tickers":{}, "market":None, "drivers":{}, "drivers_updated":0, "updated":0, "error":None, "confidence":0, "price_updated":0}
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
        """)
def fetch(url):
    req=Request(url,headers={"User-Agent":"BalanceGuard-Paper/1.0","Accept":"application/json"})
    with urlopen(req,timeout=12) as r: return json.loads(r.read().decode())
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
def candles(sym):
    x=fetch("https://api.bitget.com/api/v2/spot/market/candles?symbol="+sym+"USDT&granularity=1h&limit=220")
    if x.get("code")!="00000": raise RuntimeError("Bitget candle API error: "+sym)
    out=[]; now=int(time.time()*1000)
    for r in x.get("data",[]):
        try:
            ts=int(r[0])
            if ts+3600000<=now: out.append([ts,float(r[1]),float(r[2]),float(r[3]),float(r[4]),float(r[5])])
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
def market_score(t,b):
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
    drivers=dict(S.get("drivers") or {})
    valid=[v for v in drivers.values() if isinstance(v,dict) and v.get("risk") is not None]
    weights={"NASDAQ":1.2,"SPX":1.2,"DXY":1.1,"USDT.D":1.2,"VIX":1.0,"US10Y":0.8,"BTC_BOOK":1.0,"BTC_FUNDING":0.8}
    if len(valid)>=3:
        wsum=sum(weights.get(v.get("id"),1.0) for v in valid)
        macro=sum(float(v["risk"])*weights.get(v.get("id"),1.0) for v in valid)/max(wsum,1e-9)
        base=s; s=round(base*.60+macro*.40)
        why.append("تم دمج محركات الأسواق العالمية المتاحة في درجة الخطر")
        confidence=round(40+60*min(1,len(valid)/6))
    else:
        macro=None; confidence=round(40+60*min(1,len(valid)/6))
        why.append("بيانات المحركات العالمية غير مكتملة؛ الدرجة تعتمد على بيانات Bitget المتاحة فقط")
    return {"score":s,"label":risk_label(s),"breadth":round(breadth,1),"btcChange":round(ch,2),"atr":round(z["atr"],2),"trend":"صاعد" if z["close"]>z["e50"] and z["e20"]>z["e50"] else "ضعيف / هابط","factors":why,"breakdown":breakdown,"drivers":drivers,"macroScore":round(macro) if macro is not None else None,"confidence":confidence}
def asset_risk(sym,t,b,m):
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
    score=max(s,m["score"]); e,label=exposure(score)
    return {"score":score,"exposure":e,"state":label,"reasons":why}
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
    return {"id":driver_id,"name":name,"value":round(last,4),"change1h":round(c1,3),"change24h":round(c24,3),"risk":round(risk,1),"source":"Yahoo Finance","updated":stamp(),"status":"متصل"}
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
    except Exception as e:
        out["BTC_BOOK"]={"id":"BTC_BOOK","name":"دفتر أوامر BTC الفوري","status":"غير متاح","error":str(e)[:120],"risk":None,"source":"Bitget Spot"}
    try:
        f=fetch("https://fapi.binance.com/fapi/v1/premiumIndex?symbol=BTCUSDT")
        funding=float(f.get("lastFundingRate") or 0)*100
        risk=max(0,min(100,50+abs(funding)*1000))
        out["BTC_FUNDING"]={"id":"BTC_FUNDING","name":"ازدحام التمويل في عقود BTC","value":round(funding,5),"change1h":None,"change24h":None,"risk":round(risk,1),"source":"Binance Futures Public API","updated":stamp(),"status":"متصل","note":"مقياس ازدحام/رافعة للمراقبة فقط، لا توجد أوامر Futures"}
    except Exception as e:
        out["BTC_FUNDING"]={"id":"BTC_FUNDING","name":"معدل تمويل BTC","status":"غير متاح","error":str(e)[:120],"risk":None,"source":"Binance Public API"}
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
    with LOCK:S["drivers"]=out;S["drivers_updated"]=time.time()
    print("MACRO_DRIVERS "+json.dumps({k:v.get("status") for k,v in out.items()},ensure_ascii=False),flush=True)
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
        assets.append({"symbol":a["symbol"],"qty":a["qty"],"avg":a["avg"],"price":price,"change24h":quote.get("change"),"priceLive":bool(quote.get("price")),"value":value,"pnl":(price-a["avg"])*a["qty"],"risk":a["risk"],"exposure":a["exposure"],"state":a["state"],"riskHistory":histories.get(a["symbol"],[]),"riskUpdated":risk_times[a["symbol"]][0] if risk_times[a["symbol"]] else None})
    risk_values=[(float(a["risk"]),float(a["qty"])*float(t.get(a["symbol"],{}).get("price") or a["last"] or 0)) for a in aa if a["risk"] is not None]
    risk_weight=sum(v for _,v in risk_values)
    portfolio_risk=sum(r*v for r,v in risk_values)/risk_weight if risk_weight>0 else None
    return {"id":p["id"],"name":p["name"],"cash":p["cash"],"initial":p["initial_cash"],"equity":equity,"invested":invested,"pnl":equity-p["initial_cash"],"pnlPct":(equity/p["initial_cash"]-1)*100,"riskScore":round(portfolio_risk,1) if portfolio_risk is not None else None,"riskLabel":risk_label(portfolio_risk) if portfolio_risk is not None else "بانتظار البيانات","active":bool(p["active"]),"assets":assets,"trades":[dict(x) for x in tt]}
def rebalance(pid,t,b,m):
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
        each=equity/len(syms); cash=float(p["cash"])
        for a in aa:
            sym=a["symbol"]
            if sym not in t:
                c.execute("UPDATE assets SET risk=NULL,exposure=0,state=? WHERE pid=? AND symbol=?",("بيانات السعر غير متاحة",pid,sym))
                continue
            if sym not in b or not b[sym]:
                c.execute("UPDATE assets SET risk=NULL,exposure=0,state=? WHERE pid=? AND symbol=?",("شموع العملة غير متاحة حاليًا",pid,sym))
                continue
            r=asset_risk(sym,t,b[sym],m)
            if r is None:
                c.execute("UPDATE assets SET risk=NULL,exposure=0,state=? WHERE pid=? AND symbol=?",("شموع غير كافية — نحتاج 55 شمعة مغلقة",pid,sym))
                continue
            price=t[sym]["price"]; qty=float(a["qty"]); avg=float(a["avg"])
            prior=c.execute("SELECT score FROM risk_history WHERE pid=? AND symbol=? ORDER BY id DESC LIMIT 2",(pid,sym)).fetchall()
            if r["exposure"]>float(a["exposure"] or 0) and (len(prior)<2 or any(float(x[0])>r["score"]+2 for x in prior)):
                r["exposure"]=float(a["exposure"] or 0); r["state"]="انتظار تأكيد التعافي"
            c.execute("INSERT INTO risk_history(pid,symbol,score,created) VALUES(?,?,?,?)",(pid,sym,r["score"],stamp()))
            c.execute("DELETE FROM risk_history WHERE pid=? AND symbol=? AND id NOT IN (SELECT id FROM risk_history WHERE pid=? AND symbol=? ORDER BY id DESC LIMIT 240)",(pid,sym,pid,sym))
            delta=each*r["exposure"]-qty*price
            if abs(delta)<max(5,each*.025):
                c.execute("UPDATE assets SET last=?,risk=?,exposure=?,state=? WHERE pid=? AND symbol=?",(price,r["score"],r["exposure"],r["state"],pid,sym));continue
            if delta>0:
                spend=min(delta,cash/(1+FEE+SLIP))
                if spend>=5:
                    fill=price*(1+SLIP); bought=spend/(fill*(1+FEE)); newqty=qty+bought
                    avg=((qty*avg)+(bought*fill*(1+FEE)))/newqty
                    cash-=spend
                    c.execute("INSERT INTO trades(pid,symbol,side,qty,price,notional,fee,reason,created) VALUES(?,?,?,?,?,?,?,?,?)",(pid,sym,"BUY",bought,fill,spend,spend*FEE,"إعادة دخول تدريجية بعد تأكيد استقرار الخطر | درجة "+str(r["score"])+"/100",stamp()))
                    qty=newqty
            else:
                sell=min(qty,(-delta)/price)
                if sell*price>=5:
                    fill=price*(1-SLIP); notional=sell*fill; fee=notional*FEE;cash+=notional-fee;qty-=sell
                    c.execute("INSERT INTO trades(pid,symbol,side,qty,price,notional,fee,reason,created) VALUES(?,?,?,?,?,?,?,?,?)",(pid,sym,"SELL",sell,fill,notional,fee,"حماية تلقائية | درجة الخطر "+str(r["score"])+"/100 | تعرض مستهدف "+str(round(r["exposure"]*100))+"%",stamp()))
                    avg=avg if qty>1e-12 else 0
            c.execute("UPDATE assets SET qty=?,avg=?,last=?,risk=?,exposure=?,state=? WHERE pid=? AND symbol=?",(max(0,qty),avg,price,r["score"],r["exposure"],r["state"],pid,sym))
        c.execute("UPDATE portfolios SET cash=? WHERE id=?",(cash,pid))

def engine():
    while True:
        try:
            refresh()
            with conn() as c:
                ids=[x[0] for x in c.execute("SELECT id FROM portfolios WHERE active=1")]
                syms=set(x[0] for x in c.execute("SELECT DISTINCT symbol FROM assets"))
            bars={"BTC":candles("BTC")}; syms.discard("BTC")
            def load(s):
                try:return s,candles(s),None
                except Exception as e:return s,None,str(e)
            with ThreadPoolExecutor(max_workers=8) as pool:
                for s,b,err in pool.map(load,sorted(syms)):
                    if b:bars[s]=b
                    else:print("CANDLE_DATA_UNAVAILABLE",s,err or "empty response",flush=True)
            for pid in ids:
                try:rebalance(pid,S["tickers"],bars,S["market"])
                except Exception as e:print("REBALANCE_ERROR",pid,str(e),flush=True)
            print("PAPER_REFRESH risk="+str(S["market"]["score"])+" portfolios="+str(len(ids)),flush=True)
        except Exception as e:
            with LOCK:S.update(error=str(e),confidence=0)
            print("MARKET_DATA_ERROR",str(e),flush=True)
        time.sleep(REFRESH)
def dashboard():
    with conn() as c: ids=[x[0] for x in c.execute("SELECT id FROM portfolios ORDER BY rowid DESC")]
    with conn() as c: market_history=[float(x[0]) for x in c.execute("SELECT score FROM market_risk_history ORDER BY id DESC LIMIT 60").fetchall()][::-1]
    return {"mode":"PAPER_ONLY","market":S["market"],"marketHistory":market_history,"drivers":S.get("drivers",{}),"driversUpdated":S.get("drivers_updated",0),"confidence":S["confidence"],"updated":S["updated"],"priceUpdated":S["price_updated"],"priceRefreshSeconds":PRICE_REFRESH,"error":S["error"],"portfolios":[portfolio(x) for x in ids]}
def send(h,code,obj):
    b=json.dumps(obj,ensure_ascii=False,default=str).encode();h.send_response(code);h.send_header("Content-Type","application/json; charset=utf-8");h.send_header("Cache-Control","no-store");h.send_header("Content-Length",str(len(b)));h.end_headers();h.wfile.write(b)
HTML=r'''<!doctype html><html lang="ar" dir="rtl"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>BalanceGuard Paper</title><style>
:root{color-scheme:dark;--bg:#08111f;--p:#101d31;--p2:#172840;--t:#edf4ff;--m:#9aacc5;--l:#293d59;--a:#62a5ff;--g:#35d6ad;--y:#f5c66b;--r:#ff718b;--shadow:0 12px 30px rgba(0,0,0,.18)}*{box-sizing:border-box}body{margin:0;background:radial-gradient(ellipse at 12% 0%,rgba(45,105,190,.13),transparent 34%),var(--bg);color:var(--t);font-family:system-ui,-apple-system,"Segoe UI",sans-serif;padding:16px 0;font-size:14px;letter-spacing:.05px}body.light{color-scheme:light;--bg:#f3f6fc;--p:#fff;--p2:#f2f6fc;--t:#18263c;--m:#6b7d96;--l:#dce5f1;--a:#3478e5;--g:#079b78;--y:#b7791f;--r:#dc4661;--shadow:0 10px 26px rgba(30,55,90,.07);background:radial-gradient(ellipse at 90% 0%,rgba(75,135,230,.10),transparent 34%),var(--bg)}.wrap{width:94%;max-width:960px;margin:0 auto;padding-bottom:76px}.top,.row{display:flex;align-items:center;justify-content:space-between;gap:10px}.top{margin:0 0 14px}.brand{display:flex;align-items:center;gap:10px}.logo{background:linear-gradient(135deg,#397df0,#22c6a0);padding:10px 12px;border-radius:12px;font-weight:900;box-shadow:0 6px 18px rgba(55,130,230,.24)}.card{background:linear-gradient(145deg,var(--p),color-mix(in srgb,var(--p) 92%,var(--a)));border:1px solid var(--l);border-radius:16px;padding:13px;margin:10px 0;box-shadow:var(--shadow)}.muted,small{color:var(--m)}.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:10px}.metric b{display:block;font-size:24px;margin:6px 0}.btn,input{font:inherit}.btn{background:var(--p2);border:1px solid var(--l);border-radius:10px;color:var(--t);padding:8px 11px;transition:transform .15s,border-color .15s,filter .15s}.btn:active{transform:scale(.98)}.btn:hover{border-color:var(--a);filter:brightness(1.06)}.primary{background:linear-gradient(135deg,var(--a),#397de8);border-color:transparent;color:white;box-shadow:0 5px 14px rgba(55,125,230,.2)}.pill{border:1px solid var(--l);border-radius:20px;padding:4px 8px;font-size:12px}.good{color:var(--g)}.warn{color:var(--y)}.bad{color:var(--r)}.factors,.actions{display:flex;gap:7px;flex-wrap:wrap;margin-top:10px}.factor{border:1px solid var(--l);border-radius:9px;padding:6px;font-size:12px;color:var(--m)}h2{font-size:17px}.risk-overview{padding:17px;background:linear-gradient(135deg,var(--p),color-mix(in srgb,var(--p) 86%,var(--a)))}.risk-heading{display:flex;align-items:center;justify-content:space-between;gap:14px;margin-bottom:14px}.risk-heading h2{margin:5px 0;font-size:18px}.eyebrow{font-size:9px;letter-spacing:1.5px;color:var(--a);font-weight:800}.risk-total{text-align:center;min-width:82px;padding:9px 12px;border:1px solid var(--l);border-radius:13px;background:var(--p2)}.risk-total b{display:block;font-size:25px;line-height:1.2;font-variant-numeric:tabular-nums}.risk-total small{font-size:10px}.risk-filters{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px}.risk-filter{padding:11px 12px;border:1px solid var(--l);border-radius:12px;background:var(--p2);min-width:0}.risk-filter-top{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:8px}.risk-filter-name{font-size:12px;font-weight:750}.risk-filter-pct{font-size:13px;font-weight:800;font-variant-numeric:tabular-nums}.risk-track{height:8px;border-radius:20px;background:color-mix(in srgb,var(--m) 17%,transparent);overflow:hidden}.risk-track i{height:100%;display:block;border-radius:20px;transition:width .35s ease}.risk-filter-detail{display:flex;justify-content:space-between;gap:8px;margin-top:7px;color:var(--m);font-size:10px}.driver-tile{display:flex;flex-direction:column;align-items:center;text-align:center;justify-content:flex-start;gap:6px;min-width:0;min-height:132px;padding:10px 6px;border:1px solid var(--l);border-radius:15px;background:var(--p2);box-shadow:0 4px 14px #0000000a;position:relative;overflow:hidden}.driver-tile:before{content:"";position:absolute;inset:0 0 auto;height:3px;background:linear-gradient(90deg,var(--a),color-mix(in srgb,var(--a) 12%,transparent))}.driver-logo{width:36px;height:36px;display:flex;align-items:center;justify-content:center;border-radius:12px;background:color-mix(in srgb,var(--a) 13%,var(--p));border:1px solid color-mix(in srgb,var(--a) 28%,var(--l));color:var(--a);font-size:12px;font-weight:900;letter-spacing:-.5px}.driver-name{font-size:10px;line-height:1.3;min-height:26px;display:flex;align-items:center;justify-content:center;overflow-wrap:anywhere;color:var(--t)}.driver-risk{font-size:11px;font-weight:850;font-variant-numeric:tabular-nums;padding:3px 8px;border-radius:20px;background:color-mix(in srgb,var(--m) 9%,transparent)}.driver-changes{display:flex;justify-content:center;flex-wrap:wrap;gap:8px;color:var(--m);font-size:9px;white-space:nowrap}.driver-changes b{color:var(--t);font-weight:750}.driver-source{font-size:8px;color:var(--m);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:100%}.risk-legend{display:flex;gap:12px;flex-wrap:wrap;margin-top:13px;color:var(--m);font-size:10px}.risk-legend span{display:flex;align-items:center;gap:5px}.legend-dot{width:7px;height:7px;border-radius:50%;display:inline-block}.legend-dot.low{background:var(--g)}.legend-dot.mid{background:var(--y)}.legend-dot.high{background:var(--r)}.risk-empty{grid-column:1/-1;text-align:center;color:var(--m);padding:15px}@media(max-width:600px){.coin-compact-row{grid-template-columns:34px minmax(0,.8fr) minmax(0,1.1fr) minmax(0,1fr);gap:5px;padding:7px 6px}.coin-logo-wrap{width:29px;height:29px}.coin-logo{width:24px;height:24px}.coin-compact-metric b{font-size:10px}.coin-compact-metric small{font-size:8px}.risk-overview{padding:13px}.risk-filters{grid-template-columns:repeat(2,minmax(0,1fr));gap:7px}.risk-filter{padding:9px 10px}.risk-heading h2{font-size:16px}.risk-total b{font-size:22px}}.stats{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;margin:12px 0}.riskbar{height:7px;background:var(--p2);border-radius:9px;overflow:hidden;min-width:65px}.riskbar i{display:block;height:100%;background:var(--g)}.riskchart{width:112px;height:34px;display:block}.marketchart{width:100%;height:92px;display:block;margin-top:8px}.danger{color:var(--r);border-color:var(--r)}.stats div{background:var(--p2);border:1px solid var(--l);border-radius:11px;padding:10px;min-width:0}.stats b{display:block;margin-top:5px;font-size:15px;font-variant-numeric:tabular-nums}table{width:100%;border-collapse:collapse;white-space:nowrap;font-size:13px}td,th{text-align:right;padding:10px 11px;border-bottom:1px solid var(--l)}th{color:var(--m);font-weight:700;background:var(--p2)}.scroll{width:100%;max-width:100%;overflow-x:auto;overflow-y:hidden;overscroll-behavior-x:contain;-webkit-overflow-scrolling:touch;scrollbar-width:thin;scrollbar-color:var(--a) var(--p2);border:1px solid var(--l);border-radius:12px}.scroll::-webkit-scrollbar{height:7px}.scroll::-webkit-scrollbar-track{background:var(--p2);border-radius:8px}.scroll::-webkit-scrollbar-thumb{background:var(--a);border-radius:8px}.holdings-heading{display:flex;align-items:center;justify-content:space-between;gap:8px;color:var(--m);font-size:11px;padding:7px 3px}.holdings-heading strong{color:var(--a);font-size:13px}.holdings-grid{display:grid;grid-template-columns:1fr;gap:0;border-top:1px solid var(--l)}.coin-compact-row{display:grid;grid-template-columns:42px minmax(0,1fr) minmax(0,1.2fr);align-items:center;gap:10px;min-width:0;padding:12px 5px;border-bottom:1px solid var(--l);background:transparent}.coin-logo-wrap{width:38px;height:38px;border-radius:50%;background:var(--p2);border:1px solid var(--l);display:flex;align-items:center;justify-content:center;overflow:hidden}.coin-logo{width:34px;height:34px;object-fit:contain}.coin-identity{min-width:0;text-align:right}.coin-identity b{display:block;font-size:14px;font-weight:800;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.coin-identity small{display:block;color:var(--m);font-size:10px;margin-top:3px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.coin-compact-metric{min-width:0;text-align:left}.coin-compact-metric small{display:block;color:var(--m);font-size:10px;white-space:nowrap;margin-bottom:3px}.coin-compact-metric b{display:block;font-size:13px;font-variant-numeric:tabular-nums;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.coin-compact-value{text-align:left}.coin-owned{display:block;color:var(--a);font-size:10px;font-weight:750;margin-top:4px;white-space:nowrap;font-variant-numeric:tabular-nums}..state-pill{display:inline-flex;align-items:center;gap:5px;border:1px solid var(--l);border-radius:20px;padding:5px 9px;font-size:11px;font-weight:700;background:var(--p2)}.state-pill.hold{color:var(--g);border-color:color-mix(in srgb,var(--g) 45%,var(--l))}.state-pill.trim{color:var(--y);border-color:color-mix(in srgb,var(--y) 45%,var(--l))}.state-pill.exit{color:var(--r);border-color:color-mix(in srgb,var(--r) 45%,var(--l))}.value-cell{font-weight:750;font-variant-numeric:tabular-nums}.sub-cell{display:block;color:var(--m);font-size:11px;margin-top:3px}.field{margin:10px 0}.field input,.field textarea{width:100%;padding:10px 12px;background:var(--p2);border:1px solid var(--l);border-radius:10px;color:var(--t);font:inherit;outline:none;transition:border-color .15s,box-shadow .15s}.field input:focus,.field textarea:focus{border-color:var(--a);box-shadow:0 0 0 3px color-mix(in srgb,var(--a) 18%,transparent)}.field textarea{min-height:92px;resize:vertical}.suggest-wrap{position:relative}.suggestions{position:absolute;z-index:20;top:100%;right:0;left:0;background:var(--p);border:1px solid var(--l);border-radius:12px;max-height:230px;overflow:auto;box-shadow:0 10px 28px #0003}.suggestion{display:flex;justify-content:space-between;align-items:center;width:100%;padding:10px 12px;border:0;border-bottom:1px solid var(--l);background:transparent;color:var(--t);text-align:right;font:inherit}.suggestion:last-child{border-bottom:0}.suggestion:active{background:var(--p2)}.selected-coins{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px}.coin-chip{border:1px solid var(--a);border-radius:18px;padding:5px 9px;font-size:12px;background:var(--p2)}.coin-chip button{border:0;background:transparent;color:var(--r);font-weight:bold;margin-right:5px}.coins{display:grid;grid-template-columns:repeat(3,1fr);gap:7px}.coins label{background:var(--p2);padding:8px;border-radius:9px;font-size:13px}.notice{padding:10px;border:1px solid #d69b3d66;color:var(--y);border-radius:12px;font-size:12px;line-height:1.6}.hide{display:none}.bottom{position:fixed;bottom:0;left:0;right:0;background:var(--bg);border-top:1px solid var(--l);text-align:center;padding:10px;color:var(--m);font-size:11px}@media(max-width:700px){.wrap{width:96%;max-width:620px}.grid{grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}.stats{grid-template-columns:repeat(2,minmax(0,1fr))}.stats b{font-size:13px}.assets-table{min-width:1040px}.holdings-hint{font-size:10px}.assets-table td,.assets-table th{padding:9px 10px}.coins{grid-template-columns:repeat(2,minmax(0,1fr));gap:6px}body{padding:12px 0;font-size:13px}.card{padding:11px;border-radius:14px;margin:9px 0}.metric b{font-size:21px}.stats{gap:6px}.stats div{padding:8px}.stats b{font-size:13px}.btn{padding:7px 9px;font-size:12px}.coins label{padding:7px;font-size:12px}.field{margin:9px 0}h2{font-size:16px}.notice{font-size:11px}.bottom{padding:9px 6px}}
</style><body><main class="wrap"><header class="top"><div class="brand"><div class="logo">BG</div><div><b>BalanceGuard</b><br><small>إدارة المخاطر وإعادة التوازن</small></div></div><button class="btn" id="theme">فاتح / غامق</button></header>
<div class="notice">وضع تجريبي معزول — Paper Trading فقط. لا مفاتيح Bitget ولا أوامر حقيقية ولا رافعة ولا Short.</div>
<div class="card risk-overview"><div class="risk-heading"><div><span class="eyebrow">MARKET RISK MONITOR</span><h2>مؤشرات قياس مخاطر السوق</h2><small>محركات السوق العالمية • 8 مصادر • نسبة الخطر والتغيرات</small></div><div class="risk-total"><b id="riskTotal">--%</b><small>مستوى الخطر الكلي</small></div></div><div class="risk-filters" id="riskFilters"><div class="risk-empty">جارٍ تحميل مؤشرات المخاطر...</div></div><div class="risk-legend"><span><i class="legend-dot low"></i> منخفض 0–29%</span><span><i class="legend-dot mid"></i> حذر 30–69%</span><span><i class="legend-dot high"></i> مرتفع 70–100%</span></div></div>
<h2>نبض السوق <span class="pill" id="status">جارٍ الاتصال</span></h2><div class="grid"><div class="card metric"><small>مخاطر السوق</small><b id="risk">--</b><small id="label">--</small></div><div class="card metric"><small>ثقة البيانات</small><b id="confidence">--</b><small>المصادر الأساسية</small></div><div class="card metric"><small>BTC 24 ساعة</small><b id="btc">--</b><small id="trend">--</small></div><div class="card metric"><small>اتساع سلبي</small><b id="breadth">--</b><small>العملات المتابعة</small></div></div>
<div class="card"><div class="row"><b>منحنى مخاطر السوق</b><small>آخر 60 قياسًا • تحديث كل دقيقة</small></div><canvas id="marketChart" class="marketchart"></canvas><div class="row"><small>0% مخاطر منخفضة</small><small>100% مخاطر شديدة</small></div><div class="factors" id="factors">بانتظار البيانات</div></div>
<div class="row"><div><h2>محافظ المحاكاة</h2><small id="updated">جارٍ تحديث بيانات المحافظ...</small></div><button class="btn primary" id="open">＋ إنشاء محفظة</button></div>
<div class="card hide" id="form"><div class="row"><b>محفظة جديدة</b><button class="btn" id="close">إغلاق</button></div><div class="field"><label>اسم المحفظة</label><input id="name" value="محفظتي التجريبية"></div><div class="field"><label>رأس المال الافتراضي USDT</label><input id="capital" type="number" value="1000" min="10"></div><p><small>اختر أي عدد من العملات من القائمة أو أضف عدة رموز دفعة واحدة. لا يوجد حد ثابت لعدد العملات.</small></p><div class="coins" id="coins"></div><div class="field"><label>ابحث عن عملة لإضافتها</label><div class="suggest-wrap"><input id="coinSearch" autocomplete="off" placeholder="اكتب اسم العملة أو الرمز مثل SU أو SUI"><div id="coinSuggestions" class="suggestions hide"></div></div><div id="selectedCoins" class="selected-coins"></div><small>الاقتراحات تُسحب من أزواج Bitget Spot/USDT المتاحة حاليًا فقط. اضغط على العملة لإضافتها.</small></div><div class="field"><label>إضافة عدة عملات دفعة واحدة</label><textarea id="bulkSymbols" placeholder="LINK, BTC, SOL, XRP, ADA, ETH, QNT, ENA, NEAR, TIA, WLD"></textarea><small>افصل بين الرموز بفاصلة أو مسافة أو سطر جديد. يقبل أيضًا LINK/USDT.</small></div><p><button class="btn primary" id="create">إنشاء</button> <small id="msg"></small></p></div>
<div id="portfolios"><div class="card">لم تنشئ محافظ بعد.</div></div><h2>آخر عمليات المحاكاة</h2><div class="card scroll"><table><thead><tr><th>الوقت</th><th>العملة</th><th>العملية</th><th>القيمة USDT</th><th>سبب الإجراء</th></tr></thead><tbody id="trades"><tr><td colspan="4">لا توجد عمليات</td></tr></tbody></table></div></main><footer class="bottom">BalanceGuard Paper • Spot فقط • لا أوامر حقيقية</footer>
<script>
var C=['BTC','ETH','SOL','BNB','XRP','ADA','DOGE','LINK','AVAX','DOT','LTC','TRX','BCH','TON','SHIB'],D=null,manualCoins=[];
function el(x){return document.getElementById(x)}function f(x){return Number(x||0).toLocaleString('en-US',{maximumFractionDigits:2})}function qty(x){return Number(x||0).toLocaleString('en-US',{maximumFractionDigits:8})}function esc(x){return String(x==null?'':x).replace(/[&<>"]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
function api(path,opts){var key=localStorage.getItem('bg-key')||'';opts=opts||{};opts.headers=Object.assign({'Content-Type':'application/json','X-Dashboard-Key':key},opts.headers||{});return fetch(path,opts).then(function(r){if(r.status===401){key=prompt('أدخل رمز الدخول للوحة التحكم');if(!key)throw Error('يلزم رمز الدخول');localStorage.setItem('bg-key',key);opts.headers['X-Dashboard-Key']=key;return fetch(path,opts)}return r}).then(function(r){return r.json().then(function(j){if(!r.ok)throw Error(j.error||'تعذر تنفيذ الطلب');return j})})}
function lineChart(canvas,values){if(!canvas)return;var w=Math.max(80,canvas.clientWidth||112),h=canvas.clientHeight||34,ratio=window.devicePixelRatio||1;canvas.width=w*ratio;canvas.height=h*ratio;var c=canvas.getContext('2d');c.scale(ratio,ratio);c.clearRect(0,0,w,h);c.strokeStyle=getComputedStyle(document.body).getPropertyValue('--l');c.lineWidth=1;[0.25,0.5,0.75].forEach(function(y){c.beginPath();c.moveTo(0,h*y);c.lineTo(w,h*y);c.stroke()});if(!values||!values.length)return;var a=values.slice(-60);c.strokeStyle=getComputedStyle(document.body).getPropertyValue('--a');c.lineWidth=2;c.beginPath();a.forEach(function(v,i){var x=4+i*(w-8)/Math.max(1,a.length-1),y=h-4-(Math.max(0,Math.min(100,v))/100)*(h-8);if(i)c.lineTo(x,y);else c.moveTo(x,y)});c.stroke()}
function render(){if(!D)return;var m=D.market;if(m){el('riskTotal').textContent=m.score+'%';var bars=(m.breakdown||[]).map(function(x){var v=Math.max(0,Math.min(100,Number(x.value)||0)),col=v<30?'var(--g)':v<70?'var(--y)':'var(--r)';return '<div class="risk-filter"><div class="risk-filter-top"><span class="risk-filter-name">'+esc(x.name)+'</span><b class="risk-filter-pct" style="color:'+col+'">'+v+'%</b></div><div class="risk-track"><i style="width:'+v+'%;background:'+col+'"></i></div><div class="risk-filter-detail"><span>'+esc(x.detail)+'</span><span>'+x.points+'/'+x.max+' نقطة</span></div></div>'}).join('');var driverMeta=[['NASDAQ','N','ناسداك 100'],['SPX','500','ستاندرد آند بورز 500'],['DXY','$','مؤشر الدولار DXY'],['VIX','VIX','مؤشر التقلب VIX'],['US10Y','10Y','عائد سندات 10 سنوات'],['USDT.D','₮','هيمنة USDT'],['BTC_BOOK','₿','دفتر أوامر BTC الفوري'],['BTC_FUNDING','ƒ','معدل تمويل BTC']];var drivers=m.drivers||{};var macroCards=driverMeta.map(function(meta){var k=meta[0],d=drivers[k]||{},v=d.risk==null?null:Math.max(0,Math.min(100,Number(d.risk)||0)),col=v==null?'var(--m)':v<30?'var(--g)':v<70?'var(--y)':'var(--r)',ch24=d.change24h==null?'--':(Number(d.change24h)>0?'+':'')+Number(d.change24h).toFixed(2)+'%',ch1=d.change1h==null?'--':(Number(d.change1h)>0?'+':'')+Number(d.change1h).toFixed(2)+'%';return '<div class="driver-tile"><div class="driver-logo">'+meta[1]+'</div><b class="driver-name">'+meta[2]+'</b><div class="driver-risk" style="color:'+col+'">'+(v==null?'غير متاح':v.toFixed(0)+'% خطر')+'</div><div class="driver-changes"><span>24س <b>'+ch24+'</b></span><span>1س <b>'+ch1+'</b></span></div><small class="driver-source">'+esc(d.source||'بانتظار المصدر')+' · '+(d.status==='متصل'?'متصل':'غير متاح')+'</small></div>'}).join('');el('riskFilters').innerHTML=macroCards||'<div class="risk-empty">محركات السوق غير متاحة حاليًا</div>';el('risk').textContent=m.score+'/100';el('risk').className=m.score<25?'good':m.score<55?'warn':'bad';el('label').textContent=m.label;el('btc').textContent=(m.btcChange>0?'+':'')+f(m.btcChange)+'%';el('trend').textContent=m.trend;el('breadth').textContent=f(m.breadth)+'%';el('factors').innerHTML=m.factors.length?m.factors.map(function(x){return '<span class="factor">'+esc(x)+'</span>'}).join(''):'لا توجد إشارات ضغط رئيسية';lineChart(el('marketChart'),D.marketHistory)}el('confidence').textContent=D.confidence+'%';el('status').textContent=D.error?'بيانات متوقفة':'متصل • Paper';el('updated').textContent=D.priceUpdated?'آخر تحديث للأسعار '+new Date(D.priceUpdated*1000).toLocaleTimeString('ar-EG'):'بانتظار تحديث الأسعار';el('updated').textContent=D.updated?new Date(D.updated*1000).toLocaleString('ar-EG'):(D.error||'بانتظار البيانات');if(D.error)el('factors').textContent=D.error;
var ps=D.portfolios||[];el('portfolios').innerHTML=ps.length?ps.map(function(p){var h='<article class="card"><div class="row"><div><b>'+esc(p.name)+'</b><br><span class="pill '+(p.active?'good':'warn')+'">'+(p.active?'مفعلة':'متوقفة')+'</span></div><div class="actions"><button class="btn" data-toggle="'+p.id+'">'+(p.active?'إيقاف':'تشغيل')+'</button><button class="btn" data-rebalance="'+p.id+'">إعادة توازن</button><button class="btn" data-finish="'+p.id+'">إنهاء</button><button class="btn danger" data-delete="'+p.id+'">حذف المحفظة</button></div></div><div class="stats"><div><small>إجمالي المحفظة</small><b>'+f(p.equity)+' USDT</b></div><div><small>قيمة العملات المملوكة</small><b>'+f(p.invested)+' USDT</b></div><div><small>الرصيد النقدي المتاح</small><b>'+f(p.cash)+' USDT</b></div><div><small>خطر المحفظة</small><b class="'+(p.riskScore==null?'muted':p.riskScore<40?'good':p.riskScore<70?'warn':'bad')+'">'+(p.riskScore==null?'بانتظار البيانات':f(p.riskScore)+'/100')+'</b><small>'+esc(p.riskLabel||'')+'</small></div><div><small>الربح / الخسارة</small><b class="'+(p.pnl>=0?'good':'bad')+'">'+(p.pnl>=0?'+':'')+f(p.pnl)+' ('+f(p.pnlPct)+'%)</b></div></div><div class="holdings-heading"><strong>تفاصيل العملات واvar coinNames={BTC:'Bitcoin',ETH:'Ethereum',SOL:'Solana',BNB:'BNB',XRP:'XRP',ADA:'Cardano',DOGE:'Dogecoin',LINK:'Chainlink',AVAX:'Avalanche',DOT:'Polkadot',LTC:'Litecoin',TRX:'TRON',BCH:'Bitcoin Cash',TON:'Toncoin',SHIB:'Shiba Inu',SUI:'Sui',TIA:'Celestia',NEAR:'NEAR Protocol',QNT:'Quant',ENA:'Ethena',WLD:'Worldcoin',STX:'Stacks'};h+='<div class="coin-compact-row"><div class="coin-logo-wrap"><img class="coin-logo" src="https://assets.coincap.io/assets/icons/'+encodeURIComponent(a.symbol.toLowerCase())+'@2x.png" alt="" loading="lazy" onerror="this.style.display=\'none\'"></div><div class="coin-identity"><b>'+esc(a.symbol)+'USDT</b><small>'+(coinNames[a.symbol]||esc(a.symbol))+' / TetherUS</small></div><div class="coin-compact-metric coin-compact-value"><small>السعر الحالي</small><b>'+f(a.price)+'</b><span class="'+(ch==null?'muted':ch>0?'good':ch<0?'bad':'muted')+'" style="font-size:11px;display:block;margin-top:3px">'+chg+'</span><span class="coin-owned">أملك الآن: '+f(a.value)+' USDT</span></div></div>lass="coin-compact-metric"><small>تغير 24س</small><b class="'+(ch==null?'muted':ch>0?'good':ch<0?'bad':'muted')+'">'+chg+'</b></div><div class="coin-compact-metric"><small>أملك الآن</small><b>'+qty(a.qty)+'</b><span class="sub-cell">وحدة</span></div><div class="coin-compact-metric coin-compact-value"><small>القيمة الحالية</small><b>'+f(a.value)+'</b><span class="sub-cell">USDT</span></div></div>'});return h+'</div></article>'}).join(''):'<div class="card">لا توجد محافظ بعد. أنشئ أول محفظة تجريبية.</div>';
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
window.addEventListener('resize',function(){if(D)render()});load();setInterval(load,15000);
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
    init();threading.Thread(target=macro_engine,daemon=True).start();threading.Thread(target=engine,daemon=True).start();threading.Thread(target=price_engine,daemon=True).start()
    port=int(os.environ.get("PORT","8080"));print("BalanceGuard Paper listening; PAPER_ONLY; database="+DB,flush=True)
    ThreadingHTTPServer(("0.0.0.0",port),H).serve_forever()
if __name__=="__main__":main()
,VIX:'VIX',US10Y:'10Y','USDT.D':'₮',BTC_BOOK:'₿',BTC_FUNDING:'ƒ'};var macroBars=Object.keys(m.drivers||{}).map(function(k){var d=m.drivers[k],v=d.risk==null?0:Math.max(0,Math.min(100,Number(d.risk)||0)),col=v<30?'var(--g)':v<70?'var(--y)':'var(--r)',state=d.status==='متصل'?'متصل':'غير متاح';var ch24=d.change24h==null?'--':(d.change24h>0?'+':'')+Number(d.change24h).toFixed(2)+'%',ch1=d.change1h==null?'--':(d.change1h>0?'+':'')+Number(d.change1h).toFixed(2)+'%';return '<div class="driver-tile"><div class="driver-logo">'+(driverMarks[k]||'•')+'</div><b class="driver-name">'+esc(d.name||k)+'</b><b class="driver-risk" style="color:'+(d.risk==null?'var(--m)':col)+'">'+(d.risk==null?state:v+'% خطر')+'</b><div class="risk-track"><i style="width:'+v+'%;background:'+col+'"></i></div><div class="driver-changes"><span>24س <b>'+ch24+'</b></span><span>1س <b>'+ch1+'</b></span></div><small class="driver-source">'+esc(d.source||'')+'</small></div>'}).join('');el('riskFilters').innerHTML=bars+macroBars||'<div class="risk-empty">لا توجد بيانات كافية لتقييم الفلاتر</div>';el('risk').textContent=m.score+'/100';el('risk').className=m.score<25?'good':m.score<55?'warn':'bad';el('label').textContent=m.label;el('btc').textContent=(m.btcChange>0?'+':'')+f(m.btcChange)+'%';el('trend').textContent=m.trend;el('breadth').textContent=f(m.breadth)+'%';el('factors').innerHTML=m.factors.length?m.factors.map(function(x){return '<span class="factor">'+esc(x)+'</span>'}).join(''):'لا توجد إشارات ضغط رئيسية';lineChart(el('marketChart'),D.marketHistory)}el('confidence').textContent=D.confidence+'%';el('status').textContent=D.error?'بيانات متوقفة':'متصل • Paper';el('updated').textContent=D.priceUpdated?'آخر تحديث للأسعار '+new Date(D.priceUpdated*1000).toLocaleTimeString('ar-EG'):'بانتظار تحديث الأسعار';el('updated').textContent=D.updated?new Date(D.updated*1000).toLocaleString('ar-EG'):(D.error||'بانتظار البيانات');if(D.error)el('factors').textContent=D.error;
var ps=D.portfolios||[];el('portfolios').innerHTML=ps.length?ps.map(function(p){var h='<article class="card"><div class="row"><div><b>'+esc(p.name)+'</b><br><span class="pill '+(p.active?'good':'warn')+'">'+(p.active?'مفعلة':'متوقفة')+'</span></div><div class="actions"><button class="btn" data-toggle="'+p.id+'">'+(p.active?'إيقاف':'تشغيل')+'</button><button class="btn" data-rebalance="'+p.id+'">إعادة توازن</button><button class="btn" data-finish="'+p.id+'">إنهاء</button><button class="btn danger" data-delete="'+p.id+'">حذف المحفظة</button></div></div><div class="stats"><div><small>إجمالي المحفظة</small><b>'+f(p.equity)+' USDT</b></div><div><small>قيمة العملات المملوكة</small><b>'+f(p.invested)+' USDT</b></div><div><small>الرصيد النقدي المتاح</small><b>'+f(p.cash)+' USDT</b></div><div><small>خطر المحفظة</small><b class="'+(p.riskScore==null?'muted':p.riskScore<40?'good':p.riskScore<70?'warn':'bad')+'">'+(p.riskScore==null?'بانتظار البيانات':f(p.riskScore)+'/100')+'</b><small>'+esc(p.riskLabel||'')+'</small></div><div><small>الربح / الخسارة</small><b class="'+(p.pnl>=0?'good':'bad')+'">'+(p.pnl>=0?'+':'')+f(p.pnl)+' ('+f(p.pnlPct)+'%)</b></div></div><div class="holdings-heading"><strong>تفاصيل العملات والأرصدة</strong><span>السعر والتغير اليومي وقيمة ما تملكه بالدولار USDT</span></div><div class="holdings-grid">';p.assets.forEach(function(a){var ch=a.change24h,chg=ch==null?'--':(ch>0?'+':'')+Number(ch).toFixed(2)+'%';var stateText=String(a.state||'بانتظار التقييم'),stateClass=/خروج/.test(stateText)?'exit':/حذر|بسيط|تخفيف|تقليل/.test(stateText)?'trim':'hold';var target=Number(a.exposure||0)*100;h+='<div class="coin-compact-row"><div class="coin-logo-wrap"><img class="coin-logo" src="https://assets.coincap.io/assets/icons/'+encodeURIComponent(a.symbol.toLowerCase())+'@2x.png" alt="" loading="lazy" onerror="this.style.display=\'none\'"></div><div class="coin-compact-metric"><small>تغير 24س</small><b class="'+(ch==null?'muted':ch>0?'good':ch<0?'bad':'muted')+'">'+chg+'</b></div><div class="coin-compact-metric"><small>أملك الآن</small><b>'+qty(a.qty)+'</b><span class="sub-cell">وحدة</span></div><div class="coin-compact-metric coin-compact-value"><small>القيمة الحالية</small><b>'+f(a.value)+'</b><span class="sub-cell">USDT</span></div></div>'});return h+'</div></article>'}).join(''):'<div class="card">لا توجد محافظ بعد. أنشئ أول محفظة تجريبية.</div>';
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
window.addEventListener('resize',function(){if(D)render()});load();setInterval(load,15000);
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
    init();threading.Thread(target=macro_engine,daemon=True).start();threading.Thread(target=engine,daemon=True).start();threading.Thread(target=price_engine,daemon=True).start()
    port=int(os.environ.get("PORT","8080"));print("BalanceGuard Paper listening; PAPER_ONLY; database="+DB,flush=True)
    ThreadingHTTPServer(("0.0.0.0",port),H).serve_forever()
if __name__=="__main__":main()
