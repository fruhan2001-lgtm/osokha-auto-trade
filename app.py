import os,time,threading,requests,copy,psycopg
from psycopg.types.json import Jsonb
from datetime import datetime,timezone
from flask import Flask,jsonify
app=Flask(__name__)
s=dict(mode="paper",cash=43.0,qty=0.0,entry=0.0,last=0.0,trades=0,error=None,day=None,day_start=43.0,halted=False,history=[],fees=0.0,realized_pnl=0.0,version="paper-v10-confirmed-trend",checks=0,last_check=None,last_success=None,signal=None,buys=0,sells=0)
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
    s.update(mode="paper",version="paper-v10-confirmed-trend",storage="postgres")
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
            candidates=[]
            for symbol,interval in ([(s["symbol"],s["interval"])] if s["qty"] else [(x,i) for x in symbols for i in ("15m",)]):
                r=requests.get("https://data-api.binance.vision/api/v3/klines",params={"symbol":symbol,"interval":interval,"limit":120},timeout=15)
                r.raise_for_status()
                data=r.json()[:-1]
                if len(data)<99 or not 0<=time.time()-data[-1][6]/1000<=({"1m":120,"5m":420,"15m":1020}[interval]):
                    raise ValueError("Stale or insufficient candles: "+symbol)
                prices=[float(x[4]) for x in data]
                def calc(n):
                    v=prices[0]
                    for x in prices[1:]: v+=(x-v)*2/(n+1)
                    return v
                a,b,d=calc(7),calc(25),calc(99)
                candidates.append((a>b>d,(a-b)/b,symbol,interval,data))
            _,_,symbol,interval,rows=max(candidates,key=lambda x:(x[0],x[1]))
            s["symbol"]=symbol
            s["interval"]=interval
            s["candle_closed_at"]=datetime.fromtimestamp(rows[-1][6]/1000,timezone.utc).isoformat()
            p=[float(x[4]) for x in rows]
            def ema(n, series=None):
                series=p if series is None else series
                v=series[0]
                for x in series[1:]: v+=(x-v)*2/(n+1)
                return v
            fee_rate=.001
            target=.012
            estimated_net=(1-fee_rate)*(1+target)*(1-fee_rate)-1
            trend_ok=(ema(7)>ema(25)>ema(99) and ema(25)>ema(25,p[:-3]) and ema(99)>ema(99,p[:-3]) and p[-1]>ema(25) and p[-2]>ema(25,p[:-1]))
            s["entry_filter_ok"]=trend_ok and estimated_net>=.008
            s["target_net_fraction"]=estimated_net
            quote=requests.get("https://data-api.binance.vision/api/v3/ticker/price",params={"symbol":symbol},timeout=8)
            quote.raise_for_status()
            price=float(quote.json()["price"]); s["last"]=price
            s["signal"]="BUY" if ema(7)>ema(25)>ema(99) else ("SELL" if ema(7)<ema(25) else "HOLD")
            day=datetime.now(timezone.utc).date().isoformat()
            equity=s["cash"]+s["qty"]*price
            if s["day"]!=day:
                s.update(day=day,day_start=equity,halted=False)
            if equity<=s["day_start"]-0.50: s["halted"]=True
            if s["qty"] or seen!=(symbol,interval,rows[-1][0]):
                seen=(symbol,interval,rows[-1][0])
                if s["qty"] and (s["halted"] or price<=s["entry"]*.995 or price>=s["entry"]*(1+target) or ema(7)<ema(25)):
                    gross=s["qty"]*price
                    fee=gross*.001
                    pnl=gross-fee-10
                    s["fees"]+=fee
                    s["realized_pnl"]+=pnl
                    s["cash"]+=gross-fee
                    s["history"].append(dict(side="SELL",symbol=symbol,interval=interval,price=price,time=datetime.now(timezone.utc).isoformat(),fee=fee,pnl=pnl))
                    s["qty"]=0; s["trades"]+=1; s["sells"]+=1
                    s["last_exit_epoch"]=time.time()
                elif not s["halted"] and not s["qty"] and s["cash"]>=10 and time.time()-s.get("last_exit_epoch",0)>=3600 and s["entry_filter_ok"] and (ema(7)-ema(25))/ema(25)>=.003 and ema(25)<price<=ema(7)*1.003:
                    s["buys"]+=1
                    s["fees"]+=.01
                    s["cash"]-=10; s["qty"]=9.99/price; s["entry"]=price
                    s["history"].append(dict(side="BUY",symbol=symbol,price=price,time=datetime.now(timezone.utc).isoformat(),fee=.01))
            s["history"]=s["history"][-100:]
            s["error"]=None
            s["last_success"]=datetime.now(timezone.utc).isoformat()
            s["seen"]=list(seen)
            save()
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
