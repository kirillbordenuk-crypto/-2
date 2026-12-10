import os,time,threading
from urllib.parse import urlsplit
import requests
from flask import Flask,request,jsonify,abort,Response
app=Flask(__name__)
secret=os.environ['CLUSTER_SECRET']; admin=os.environ['ADMIN_SECRET']
headers={'X-Cluster-Key':secret}
hosts=set(os.getenv('AGENTS','http://127.0.0.1:5001').split(',')); desired=int(os.getenv('REPLICAS','2'))
minimum=desired; maximum=20; state={}; history=[]; lock=threading.RLock(); hits=0; cursor=0; auto=True; low=0
config={'env':{'APP_ENV':'production'}}
def call(host,method,path,**kwargs):
    r=requests.request(method,host+path,headers=headers,timeout=2,**kwargs); r.raise_for_status(); return r

def reconcile():
    global state,desired,hits,low
    while True:
        time.sleep(3)
        with lock:
            fresh={}
            for host in sorted(hosts):
                try:
                    rows=call(host,'GET','/replicas').json(); fresh[host]={'online':True,'replicas':rows}
                    for row in rows:
                        if row['status']=='stopped':
                            history.append(dict(row,host=host)); call(host,'DELETE','/replicas/'+row['id'])
                except requests.RequestException:
                    fresh[host]={'online':False,'replicas':state.get(host,{}).get('replicas',[])}
            state=fresh; history[:]=history[-100:]
            online={h:[r for r in v['replicas'] if r['status']=='running'] for h,v in state.items() if v['online']}
            if auto:
                if hits>=20: desired=min(maximum,desired+1); low=0
                elif hits<=2:
                    low+=1
                    if low>=3: desired=max(minimum,desired-1); low=0
                else: low=0
            hits=0
            if not online: continue
            total=sum(map(len,online.values()))
            try:
                while total<desired:
                    h=min(online,key=lambda h:len(online[h])); row=call(h,'POST','/replicas',json=config).json(); online[h].append(row); total+=1
                while total>desired:
                    h=max(online,key=lambda h:len(online[h])); row=online[h].pop(); call(h,'DELETE','/replicas/'+row['id']); total-=1
                # Move one replica per cycle if placement is uneven.
                a=max(online,key=lambda h:len(online[h])); b=min(online,key=lambda h:len(online[h]))
                if len(online[a])-len(online[b])>1:
                    call(b,'POST','/replicas',json=config); call(a,'DELETE','/replicas/'+online[a][-1]['id'])
            except requests.RequestException: pass

def authorized():
    if request.headers.get('X-Admin-Key')!=admin: abort(403)
@app.get('/status')
def status():
    with lock: return jsonify(desired=desired,hosts=state,history=history,autoscaling=auto)
@app.post('/scale')
def scale():
    global desired,minimum,auto
    authorized(); n=request.get_json().get('replicas')
    if type(n) is not int or not 1<=n<=maximum: abort(400)
    with lock: desired=minimum=n; auto=False
    return jsonify(desired=n)
@app.post('/autoscale')
def autoscale():
    global auto
    authorized()
    with lock: auto=True
    return jsonify(autoscaling=True)
@app.post('/hosts')
def add_host():
    authorized(); host=request.get_json()['url'].rstrip('/')
    # Only operators may register trusted private agent addresses.
    if urlsplit(host).scheme!='http' or not urlsplit(host).hostname: abort(400)
    with lock: hosts.add(host)
    return jsonify(host=host),201
@app.get('/')
def proxy():
    global hits,cursor
    with lock:
        hits+=1
        targets=[(h,r) for h,v in state.items() if v['online'] for r in v['replicas'] if r['status']=='running']
        if not targets: return jsonify(error='No replicas'),503
        cursor=(cursor+1)%len(targets); targets=targets[cursor:]+targets[:cursor]
    for h,r in targets:
        try:
            url=f'http://{urlsplit(h).hostname}:{r["port"]}/'; response=requests.get(url,params=request.args,timeout=3)
            if response.ok: return Response(response.content,content_type='application/json')
        except requests.RequestException: continue
    return jsonify(error='No available replicas'),503
if __name__=='__main__':
    threading.Thread(target=reconcile,daemon=True).start(); app.run(host=os.getenv('CONTROLLER_BIND','127.0.0.1'),port=5000,threaded=True)
