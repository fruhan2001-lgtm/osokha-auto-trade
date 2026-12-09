import os,time,threading,requests
from datetime import datetime,timezone
from flask import Flask,jsonify
app=Flask(__name__)
s=dict(mode="paper",cash=43.0,qty=0.0,entry=0.0,last=0.0,trades=0,error=None,day=None,day_start=43.0,halted=False,history=[],fees=0.0,realized_pnl=0.0,version="paper-v3",checks=0,last_check=None,last_success=None,signal=None,buys=0,sells=0)
def loop():
    seen=None
    while True:
        s["checks"]+=1
        s["last_check"]=datetime.now(timezone.utc).isoformat()
        try:
            r=requests.get("https://data-api.binance.vision/api/v3/klines",params={"symbol":"BTCUSDT","interval":"15m","limit":120},timeout=15)
            r.raise_for_status()
            rows=r.json()[:-1]
            p=[float(x[4]) for x in rows]
            def ema(n):
                v=p[0]
                for x in p[1:]: v+=(x-v)*2/(n+1)
                return v
            price=p[-1]; s["last"]=price
            s["signal"]="BUY" if ema(7)>ema(25)>ema(99) else ("SELL" if ema(7)<ema(25) else "HOLD")
            day=datetime.now(timezone.utc).date().isoformat()
            equity=s["cash"]+s["qty"]*price
            if s["day"]!=day:
                s.update(day=day,day_start=equity,halted=False)
            if equity<=s["day_start"]-0.50: s["halted"]=True
            if seen!=rows[-1][0]:
                seen=rows[-1][0]
                if s["qty"] and (s["halted"] or price<=s["entry"]*.98 or price>=s["entry"]*1.03 or ema(7)<ema(25)):
                    gross=s["qty"]*price
                    fee=gross*.001
                    pnl=gross-fee-10
                    s["fees"]+=fee
                    s["realized_pnl"]+=pnl
                    s["cash"]+=gross-fee
                    s["history"].append(dict(side="SELL",price=price,time=datetime.now(timezone.utc).isoformat(),fee=fee,pnl=pnl))
                    s["qty"]=0; s["trades"]+=1; s["sells"]+=1
                elif not s["halted"] and not s["qty"] and s["cash"]>=10 and ema(7)>ema(25)>ema(99):
                    s["buys"]+=1
                    s["fees"]+=.01
                    s["cash"]-=10; s["qty"]=9.99/price; s["entry"]=price
                    s["history"].append(dict(side="BUY",price=price,time=datetime.now(timezone.utc).isoformat(),fee=.01))
            s["history"]=s["history"][-100:]
            s["error"]=None
            s["last_success"]=datetime.now(timezone.utc).isoformat()
            print(f'PAPER check={s["checks"]} price={price} signal={s["signal"]} buys={s["buys"]} sells={s["sells"]}',flush=True)
        except Exception as e:
            s["error"]=str(e)
            print(f"PAPER market error: {e}",flush=True)
        time.sleep(60)
@app.get("/")
def status(): return jsonify(dict(s,equity=s["cash"]+s["qty"]*s["last"],pnl=s["cash"]+s["qty"]*s["last"]-43))
if __name__=="__main__":
    threading.Thread(target=loop,daemon=True).start()
    app.run(host="0.0.0.0",port=int(os.getenv("PORT","10000")))
