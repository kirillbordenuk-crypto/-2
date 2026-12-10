import os,time
from flask import Flask,request,jsonify
app=Flask(__name__)
started=time.time()
@app.get('/health')
def health(): return jsonify(status='running',uptime=int(time.time()-started))
@app.get('/')
def work():
    time.sleep(min(2,max(0,float(request.args.get('delay',0.1)))))
    return jsonify(replica=os.environ['REPLICA_ID'],result='OK')
if __name__=='__main__': app.run(host=os.getenv('WORKER_BIND','127.0.0.1'),port=int(os.environ['PORT']),threaded=True)
