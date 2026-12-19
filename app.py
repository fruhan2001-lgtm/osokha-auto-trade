import os,time,threading,requests,copy,psycopg
from psycopg.types.json import Jsonb
from datetime import datetime,timezone
from flask import Flask,jsonify
app=Flask(__name__)
s=dict(mode="paper",cash=43.0,qty=0.0,entry=0.0,last=0.0,trades=0,error=None,day=None,day_start=43.0,halted=False,history=[],fees=0.0,realized_pnl=0.0,version="paper-v21-target-050",checks=0,last_check=None,last_success=None,signal=None,buys=0,sells=0)
def db():
    return psycopg.connect(os.environ["DATABASE_URL"],connect_timeout=8)
def restore():
    with db() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS rosokha_paper_state (id integer PRIMARY KEY, payload jsonb NOT NULL)")
        row=conn.execute("SELECT payload FROM rosokha_paper_state WHERE id=1").fetchone()
        if row:
            s.update(row[0])
        else:
            conn.execute("INSERT INTO rosokha_paper_state VALUES (1,%s)",(Jsonb(s),))
    s.update(mode="paper",version="paper-v21-target-050",storage="postgres")
def save():
    with db() as conn:
        conn.execute("UPDATE rosokha_paper_state SET payload=%s WHERE id=1",(Jsonb(s),))
def loop():
    while True:
        try:
            restore()
            print("PAPER storage restored",flush=True)
            break
        except Exception:
            s["error"]="Database unavailable; trading paused"
            time.sleep(15)
    seen=tuple(s.get("seen") or [])
    symbols=["BTCUSDT","ETHUSDT","SOLUSDT","BNBUSDT"]
    s.setdefault("symbol","BTCUSDT")
    while True:
        before=copy.deepcopy(s)
        started=time.monotonic()
        s["checks"]+=1
        s["last_check"]=datetime.now(timezone.utc).isoformat()
        try:
            def candles(symbol, interval):
                r=requests.get("https://data-api.binance.vision/api/v3/klines",params={"symbol":symbol,"interval":interval,"limit":240},timeout=4)
                r.raise_for_status()
                data=r.json()[:-1]
                if len(data)<200 or not 0<=time.time()-data[-1][6]/1000<={"5m":420,"15m":1020,"1h":3720}[interval]:
                    raise ValueError("Stale candles: "+symbol)
                return data
            def avg(prices,n):
                v=prices[0]
                for x in prices[1:]: v+=(x-v)*2/(n+1)
                return v
            candidates=[]
            diagnostics={}
            for symbol in ([s["symbol"]] if s["qty"] else symbols):
                rows=candles(symbol,"5m")
                p5=[float(x[4]) for x in rows]
                confirmed=False
                if not s["qty"]:
                    p15=[float(x[4]) for x in candles(symbol,"15m")]
                    delta=[y-x for x,y in zip(p5[-15:-1],p5[-14:])]
                    gain=sum(max(0,x) for x in delta)
                    loss=sum(max(0,-x) for x in delta)
                    rsi=100*gain/(gain+loss) if gain+loss else 50
                    vol=[float(x[5]) for x in rows]
                    trend=avg(p15,25)>avg(p15,99) and p15[-1]>avg(p15,25)
                    fast=avg(p5,7)>avg(p5,25) and p5[-1]>avg(p5,25)
                    breakout=p5[-1]>max(float(x[2]) for x in rows[-21:-1]) and vol[-1]>=sum(vol[-21:-1])/20
                    pullback=min(float(x[3]) for x in rows[-4:])<=avg(p5,25)*1.002 and p5[-1]>p5[-2] and p5[-1]<=avg(p5,25)*1.008
                    momentum=p5[-1]>p5[-2] and p5[-2]>=p5[-3]
                    recovery=fast and 50<=rsi<=70 and p5[-1]>avg(p5,7) and p5[-1]>p5[-2] and p5[-1]>p5[-4]
                    confirmed=(trend and fast and 40<=rsi<=75 and (breakout or pullback or momentum)) or recovery
                    diagnostics[symbol]=dict(trend=trend,fast=fast,rsi=round(rsi,2),breakout=breakout,pullback=pullback,momentum=momentum,confirmed=confirmed,recovery=recovery)

                candidates.append((confirmed,(avg(p5,7)-avg(p5,25))/avg(p5,25),symbol,"5m",rows))
            multi_ok,_,symbol,interval,rows=max(candidates,key=lambda x:(x[0],x[1]))
            s["symbol"]=symbol
            s["filters"]=diagnostics
            s["interval"]=interval
            s["candle_closed_at"]=datetime.fromtimestamp(rows[-1][6]/1000,timezone.utc).isoformat()
            p=[float(x[4]) for x in rows]
            def ema(n, series=None):
                series=p if series is None else series
                v=series[0]
                for x in series[1:]: v+=(x-v)*2/(n+1)
                return v
            fee_rate=.001
            tr=[max(float(y[2])-float(y[3]),abs(float(y[2])-float(x[4])),abs(float(y[3])-float(x[4]))) for x,y in zip(rows[-15:-1],rows[-14:])]
            atr=sum(tr)/len(tr)
            stop_fraction=max(.005,min(.02,1.5*atr/p[-1]))
            target=1.005/(1-fee_rate)**2-1
            if s["qty"]:
                stop_fraction=s.get("position_stop",.005)
                target=1.005/(1-fee_rate)**2-1
            estimated_net=(1-fee_rate)*(1+target)*(1-fee_rate)-1
            trend_ok=(ema(7)>ema(25) and p[-1]>ema(25))
            s["entry_filter_ok"]=multi_ok and trend_ok and estimated_net>=.005-1e-10
            s["target_net_fraction"]=estimated_net
            if s["qty"]: s["position_target"]=target
            quote=requests.get("https://data-api.binance.vision/api/v3/ticker/price",params={"symbol":symbol},timeout=8)
            quote.raise_for_status()
            price=float(quote.json()["price"]); s["last"]=price
            s["signal"]="BUY" if s["entry_filter_ok"] else ("SELL" if ema(7)<ema(25) else "HOLD")
            day=datetime.now(timezone.utc).date().isoformat()
            equity=s["cash"]+s["qty"]*price
            if s["day"]!=day:
                s.update(day=day,day_start=equity,halted=False)
            if equity<=s["day_start"]-0.30: s["halted"]=True
            # Preserve a cumulative loss guard across UTC day boundaries.
            if equity<=42.50: s["halted"]=True
            if s.get("risk_day")!=day:
                s.update(risk_day=day,entries_today=0)
            if s["qty"]:
                s["peak_price"]=max(s.get("peak_price",s["entry"]),price)
            trailing_exit=bool(s["qty"] and s.get("peak_price",0)>=s["entry"]*1.008 and price<=max(s["entry"]*1.003,s["peak_price"]*(1-stop_fraction)))
            blockers=[]
            if s["halted"]: blockers.append("risk_guard")
            if s["qty"]: blockers.append("position_open")
            if s["cash"]<10: blockers.append("insufficient_cash")
            if not s["entry_filter_ok"]: blockers.append("entry_filter")
            if seen==(symbol,interval,rows[-1][0]): blockers.append("same_candle")
            if not p[-1]*.995<=price<=p[-1]*1.004: blockers.append("price_outside_entry_range")
            s["entry_blockers"]=blockers
            s["signal"]="WAIT" if s["entry_filter_ok"] else "HOLD"
            if True:
                if s["qty"] and (s["halted"] or trailing_exit or price<=s["entry"]*(1-stop_fraction) or price>=s["entry"]*(1+target) or ema(7)<ema(25)):
                    gross=s["qty"]*price
                    fee=gross*.001
                    pnl=gross-fee-10
                    s["fees"]+=fee
                    s["realized_pnl"]+=pnl
                    s["cash"]+=gross-fee
                    s["history"].append(dict(side="SELL",symbol=symbol,interval=interval,price=price,time=datetime.now(timezone.utc).isoformat(),fee=fee,pnl=pnl))
                    s["signal"]="SELL"
                    s["qty"]=0; s["trades"]+=1; s["sells"]+=1
                    s["last_exit_epoch"]=time.time()
                elif not blockers:
                    seen=(symbol,interval,rows[-1][0])
                    s["signal"]="BUY"
                    s["buys"]+=1
                    s["entries_today"]+=1
                    s["peak_price"]=price
                    s["fees"]+=.01
                    s["cash"]-=10; s["qty"]=9.99/price; s["entry"]=price
                    s["position_stop"]=stop_fraction; s["position_target"]=target
                    s["history"].append(dict(side="BUY",symbol=symbol,price=price,time=datetime.now(timezone.utc).isoformat(),fee=.01))
            s["history"]=s["history"][-100:]
            s["error"]=None
            s["last_success"]=datetime.now(timezone.utc).isoformat()
            s["seen"]=list(seen)
            save()
            print("PAPER filters="+str(diagnostics)+" entry_blockers="+str(blockers),flush=True)
            print(f'PAPER check={s["checks"]} symbol={symbol} interval={interval} price={price} signal={s["signal"]} buys={s["buys"]} sells={s["sells"]} cash={s["cash"]:.4f} fees={s["fees"]:.4f} realized={s["realized_pnl"]:.4f}',flush=True)
        except Exception as e:
            s.clear(); s.update(before)
            seen=tuple(s.get("seen") or [])
            s["error"]="Market or storage error; cycle rolled back"
            print("PAPER market or storage error: "+type(e).__name__,flush=True)
        time.sleep(max(1,60-(time.monotonic()-started)))
@app.get("/")
def status(): return jsonify(dict(s,equity=s["cash"]+s["qty"]*s["last"],pnl=s["cash"]+s["qty"]*s["last"]-43))
if __name__=="__main__":
    threading.Thread(target=loop,daemon=True).start()
    app.run(host="0.0.0.0",port=int(os.getenv("PORT","10000")))
