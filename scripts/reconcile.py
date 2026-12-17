"""Run on the host. Compare fixed Kafka ranges with local receipt and journal IDs."""
import hashlib
from pathlib import Path
import json
from collections import Counter, defaultdict
from datetime import datetime
from math import ceil

def read(name):
    return json.loads(Path('observations/status-'+name+'.json').read_text())
a,b=read('start'),read('end')

def ns(s):
    # All relay process timestamps are UTC.
    main,_,suffix=s.rstrip('Z').partition('.')
    return int(datetime.fromisoformat(main+'+00:00').timestamp())*10**9+int((suffix+'000000000')[:9])

def digest(ids):
    return hashlib.sha256(('\n'.join(sorted(ids))+'\n').encode()).hexdigest()

def quantiles(ns_list):
    data=sorted(ns_list)
    return {f'p{p}':round(data[ceil(len(data)*p/100)-1]/1e6,3) for p in (50,95,99)}

expected={f'{topic}-{p}:{n}' for topic in ['dd.notify.alerts','dd.notify.obs']
          for p,end in enumerate(b['topics'][topic]['end'])
          for n in range(a['topics'][topic]['end'][p],end)}
acks={}
for f in Path('data').glob('acks-*'):
    for line in f.read_text().splitlines():
        k,_,n=line.partition(' ')
        if k in expected:
            assert k not in acks
            acks[k]=int(n)
seen=Counter()
measurements=defaultdict(list)
for f in Path('data').glob('events-*'):
    with f.open() as lines:
        for line in lines:
            if not line.endswith('\n'):continue
            e=json.loads(line)
            if e['id'] not in expected:continue
            seen[e['id']]+=1
            if e.get('acked_at'):
                assert ns(e['acked_at'])==acks[e['id']]
                t=[ns(e[k]) for k in ('published_at','received_at','acked_at','api_at')]
                measurements[e['kind']].append([y-x for x,y in zip(t,t[1:])])
out={'expected':len(expected),'ack_receipts':len(acks),'read_ids':len(seen),
     'duplicates':sum(n-1 for n in seen.values()),'missing_ids':len(expected-set(seen)),
     'expected_sha256':digest(expected),'acks_sha256':digest(acks),'journal_sha256':digest(seen),
     'notice_timings_ms':{k:dict(n=len(rows),source_bridge=quantiles([x[0] for x in rows]),
                           bridge_kafka=quantiles([x[1] for x in rows]),kafka_api=quantiles([x[2] for x in rows]))
                           for k,rows in measurements.items()}}
print(json.dumps(out,indent=2))
assert set(seen)==set(acks)==expected and all(n==1 for n in seen.values())

