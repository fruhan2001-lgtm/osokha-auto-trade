import os,time,threading,requests
from flask import Flask,jsonify
app=Flask(__name__)
s=dict(mode="paper",cash=43.0,qty=0.0,entry=0.0,last=0.0,trades=0,error=None)
def loop():
    seen=None
    while True:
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
            if seen!=rows[-1][0]:
                seen=rows[-1][0]
                if s["qty"] and (price<=s["entry"]*.98 or price>=s["entry"]*1.03 or ema(7)<ema(25)):
                    s["cash"]+=s["qty"]*price*.999
                    s["qty"]=0; s["trades"]+=1
                elif not s["qty"] and s["cash"]>=33 and ema(7)>ema(25)>ema(99):
                    s["cash"]-=10; s["qty"]=9.99/price; s["entry"]=price
            s["error"]=None
        except Exception as e: s["error"]=str(e)
        time.sleep(60)
@app.get("/")
def status(): return jsonify(dict(s,equity=s["cash"]+s["qty"]*s["last"]))
if __name__=="__main__":
    threading.Thread(target=loop,daemon=True).start()
    app.run(host="0.0.0.0",port=int(os.getenv("PORT","10000")))
