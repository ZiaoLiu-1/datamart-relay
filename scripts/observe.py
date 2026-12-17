"""On the Compose host, collect >30min of bounded status and AMQPS checks."""
import datetime as dt
import json
import argparse
import subprocess
import time
import urllib.request
from pathlib import Path

def sh(*args):
    return subprocess.check_output(args,text=True).strip()
def snapshot():
    with urllib.request.urlopen('http://127.0.0.1:18797/api/status',timeout=4) as r:
        return json.load(r)

def sockets():
    # 1627 hex = 5671. The workload has its own network namespace.
    rows = sh('docker','compose','exec','-T','bridge','cat','/proc/net/tcp','/proc/net/tcp6')
    return sum(len(x)>3 and x[2].endswith(':1627') and x[3]=='01' for x in (v.split() for v in rows.splitlines()))

parser=argparse.ArgumentParser()
parser.add_argument('--output', default='observations', type=Path)
out=parser.parse_args().output
for _ in range(180):
    d=snapshot()
    if d['kafka_ok'] and d['bridge'].get('connected') and d['bridge']['last_at']>d['bridge']['started']:
        break
    time.sleep(2)
else:
    raise SystemExit('bridge did not recover')
time.sleep(8)
out.mkdir(exist_ok=False)
start=time.monotonic()
for i in range(182):
    time.sleep(max(0,start+10*i-time.monotonic()))
    d=snapshot()
    if i in (0,181):
        (out/('status-start.json' if not i else 'status-end.json')).write_text(json.dumps(d,indent=2)+'\n')
    services=sh('docker','compose','ps','--format','{{.Service}} {{.Health}}').splitlines()
    row={'at':d['now'],'sockets':sockets(),'healthy':sorted(s.split()[0] for s in services if s.endswith(' healthy')),
         'synced':d['clock']['synchronized'],'kafka':d['kafka_ok'],'connected':d['bridge']['connected'],
         'offsets':{k:sum(v['end']) for k,v in d['topics'].items()},'reconnects':d['bridge']['reconnects'],
         'forwarded':d['bridge']['forwarded'],'redelivered':d['bridge']['redelivered'],'quarantined':d['bridge']['quarantined'],
         'requeued':d['api']['requeued'],'oversized':d['bridge']['oversized'],'commit':d['version']['commit'],
         'service_starts':{k:d[k]['started'] for k in ['bridge','fetcher','materializer','api']},
         'queues':{k:q['connected'] for k,q in d['bridge']['queues'].items()},
         'duplicates':d['bridge']['duplicates'],'downloads':d['fetcher']['downloads'],'api':d['api'].get('read',0)}
    with (out/'observations.jsonl').open('a') as f:
        print(json.dumps(row,separators=(',',':')),file=f)
print('measurement completed',dt.datetime.now(dt.timezone.utc).isoformat())
