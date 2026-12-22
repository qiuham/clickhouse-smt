import os,ssl,http.client,hashlib,hmac,datetime,concurrent.futures as cf,random,collections,time,socket
AK,SK=os.environ['SMT_S3_AK'],os.environ['SMT_S3_SK']; H='s3.brquant.com:9000'; B='/clickhouse-smt-test/'
ips=sorted({a[4][0] for a in socket.getaddrinfo('s3.brquant.com',9000)}); ctx=ssl.create_default_context(cafile='/tmp/smt/work/test-config-cloud/ca-bundle.crt')
class C(http.client.HTTPSConnection):
    def __init__(s,ip): super().__init__('s3.brquant.com',9000,context=ctx,timeout=20); s.ip=ip
    def connect(s): s.sock=ctx.wrap_socket(socket.create_connection((s.ip,9000),20),server_hostname='s3.brquant.com')
def req(c,m,key,body=b''):
    t=datetime.datetime.now(datetime.timezone.utc); d=t.strftime('%Y%m%dT%H%M%SZ'); day=d[:8]; h=hashlib.sha256(body).hexdigest(); p=B+key
    cr=f"{m}\n{p}\n\nhost:{H}\nx-amz-content-sha256:{h}\nx-amz-date:{d}\n\nhost;x-amz-content-sha256;x-amz-date\n{h}"; sc=f"{day}/us-east-1/s3/aws4_request"
    k=('AWS4'+SK).encode()
    for x in (day,'us-east-1','s3','aws4_request'): k=hmac.new(k,x.encode(),hashlib.sha256).digest()
    sg=hmac.new(k,f"AWS4-HMAC-SHA256\n{d}\n{sc}\n{hashlib.sha256(cr.encode()).hexdigest()}".encode(),hashlib.sha256).hexdigest()
    c.request(m,p,body=body if m=='PUT' else None,headers={'Host':H,'x-amz-date':d,'x-amz-content-sha256':h,'Authorization':f"AWS4-HMAC-SHA256 Credential={AK}/{sc}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sg}"})
    r=c.getresponse(); r.read(); return r.status
pre=f"raw-{int(time.time())}/"; end=time.time()+45
def work(w):
    st=collections.Counter(); late=[]; cs={i:C(i) for i in ips}; n=0
    while time.time()<end:
        a=random.choice(ips); same=n%2==0; b=a if same else random.choice([i for i in ips if i!=a]); key=f"{pre}{w}/{n}"; n+=1
        s=req(cs[a],'PUT',key,os.urandom(2000)); 
        if s!=200: st['put',s]+=1; continue
        t0=time.time(); r=req(cs[b],'HEAD',key); k='同节点' if same else '换节点'; st[k,r]+=1
        if r==404:
            while time.time()-t0<10:
                if req(cs[b],'HEAD',key)==200: break
                time.sleep(0.005)
            late.append((k,round((time.time()-t0)*1000)))
        req(cs[a],'DELETE',key)
    return st,late
tot=collections.Counter(); L=[]
with cf.ThreadPoolExecutor(48) as e:
    for s,l in e.map(work,range(48)): tot+=s; L+=l
print('节点',len(ips)); [print(k,v) for k,v in sorted(tot.items(),key=str)]; print('404 后多久可见(ms):',sorted(L,key=lambda x:x[1])[-12:],len(L))
