import os,sys,time,uuid,subprocess,socket,threading
from pathlib import Path
from flask import Flask,request,jsonify,abort
app=Flask(__name__)
replicas={}; lock=threading.RLock()
secret=os.environ['CLUSTER_SECRET']
@app.before_request
def auth():
    if request.headers.get('X-Cluster-Key')!=secret: abort(403)
@app.get('/replicas')
def status():
    with lock:
        return jsonify([dict(id=k,port=v[1],status='running' if v[0].poll() is None else 'stopped',uptime=int(time.time()-v[2])) for k,v in replicas.items()])
@app.post('/replicas')
def create():
    config=request.get_json(); rid=uuid.uuid4().hex
    with lock:
        with socket.socket() as s:
            s.bind(('',0)); port=s.getsockname()[1]
        env=dict(os.environ,PORT=str(port),REPLICA_ID=rid,WORKER_BIND=os.getenv('WORKER_BIND','127.0.0.1'))
        env.update({k:str(v) for k,v in config.get('env',{}).items() if k=='APP_ENV'})
        p=subprocess.Popen([sys.executable,str(Path(__file__).with_name('worker.py'))],env=env)
        replicas[rid]=(p,port,time.time())
    return jsonify(id=rid,port=port),201
@app.delete('/replicas/<rid>')
def remove(rid):
    with lock:
        item=replicas.pop(rid,None)
        if item:
            p=item[0]
            if p.poll() is None:
                p.terminate()
                try: p.wait(timeout=3)
                except subprocess.TimeoutExpired: p.kill(); p.wait()
    return '',204
if __name__=='__main__': app.run(host=os.getenv('AGENT_BIND','127.0.0.1'),port=int(os.getenv('AGENT_PORT','5001')),threaded=True)
