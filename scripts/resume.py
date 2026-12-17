"""Public SSE audit. A second, uninterrupted curl is the control reader."""
import datetime as dt
import hashlib
import json
import subprocess as sp
import threading
import time

stream='https://ziaoliu.io/pages/datamart-relay/api/stream'
def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()
class Reader:
    def __init__(self,cursor=None):
        cmd=['curl','--no-buffer','-fsS','--max-time','220']
        if cursor:cmd+=['-H','Last-Event-ID: '+cursor]
        self.p=sp.Popen(cmd+[stream],stdout=sp.PIPE,text=True)
        self.ids=[]
        self.beats=[]
        self.started=threading.Event()
        self.thread=threading.Thread(target=self.read,daemon=True)
        self.thread.start()
        assert self.started.wait(20)
    def read(self):
        for line in self.p.stdout:
            if line.startswith(': connected'):self.started.set()
            if line.startswith(': heartbeat'):self.beats.append(now())
            if line.startswith('id: '):self.ids.append(line.strip()[4:])
    def wait(self,test):
        until=time.monotonic()+55
        while not test():
            assert time.monotonic()<until and self.p.poll() is None
            time.sleep(.02)
    def close(self):
        self.p.terminate()
        self.p.wait(timeout=4)
        self.thread.join(4)

control=Reader()
subject=Reader()
subject.wait(lambda:len(subject.ids)>=3)
subject.close()
cursor=subject.ids[-1]
disconnected=now()
t=time.monotonic()
time.sleep(60)
elapsed=time.monotonic()-t
reconnect=now()
resumed=Reader(cursor)
control.wait(lambda:cursor in control.ids and len(control.ids)>control.ids.index(cursor)+1)
reference=control.ids[control.ids.index(cursor)+1:]
resumed.wait(lambda:len(resumed.ids)>=len(reference))
resumed.close()
control.close()
actual=resumed.ids[:len(reference)]
def digest(ids):
    return hashlib.sha256(('\n'.join(ids)+'\n').encode()).hexdigest()
result=dict(disconnected=disconnected,reconnected=reconnect,seconds=elapsed,cursor=cursor,
            expected=len(reference),received=len(actual),first=actual[0],last=actual[-1],
            control_sha256=digest(reference),resume_sha256=digest(actual),
            duplicates=len(actual)-len(set(actual)),gaps=len(set(reference)-set(actual)),
            same_order=reference==actual,heartbeats=control.beats)
print(json.dumps(result,indent=2))
assert actual==reference and len(set(actual))==len(actual) and cursor not in actual
