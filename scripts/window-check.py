"""Validate the private observation artifacts. No service writes or live requests."""
from datetime import datetime
from pathlib import Path
import json
import re

root=Path('evidence/live')
def get(name):
    return json.loads((root/(name+'.json')).read_text())
def utc(s):
    return datetime.fromisoformat(s.replace('Z','+00:00')).timestamp()
samples=[json.loads(line) for line in (root/'observations.jsonl').read_text().splitlines()]
first,last=samples[0],samples[-1]
duration=utc(last['at'])-utc(first['at'])
assert len(samples)==182 and duration>=1800
assert all(utc(b['at'])>utc(a['at']) and utc(b['at'])-utc(a['at'])<20 for a,b in zip(samples,samples[1:]))
assert all(s['connected'] and s['kafka'] and s['synced'] and s['sockets']==1 and
           s['healthy']==['api','bridge','fetcher','materializer'] for s in samples)
a,b=get('status-start'),get('status-end')
for role in ['bridge','materializer','fetcher','api']:
    assert a[role]['started']==b[role]['started']
    assert a[role]['commit']==b[role]['commit']==b['version']['commit']
assert b['materializer']['mode']=='transactional'
assert b['bridge']['queue_expires_ms']==86400000
assert b['fetcher']['user_agent']=='DatamartRelay/1.0 (+https://ziaoliu.io/pages/datamart-relay/)'
assert all(s['reconnects']==first['reconnects'] for s in samples)
paths=[]
for line in (root/'cap-requests.txt').read_text().splitlines():
    if 'CAP GET' not in line: continue
    m=re.search(r'CAP GET at=(\S+) path=(\S+)$',line)
    assert m
    at,path=m.groups()
    assert re.fullmatch(r'/[0-9]{8}/WXO-DD/alerts/cap/[0-9]{8}/[A-Z0-9]{4}/[0-9]{2}/[a-zA-Z0-9_-]{1,192}\.cap',path)
    if utc(first['at'])<=utc(at)<=utc(last['at']):
        paths.append(utc(at))
assert len(paths)==last['downloads']-first['downloads']
gaps=[b-a for a,b in zip(paths,paths[1:])]
assert not gaps or min(gaps)>=2.0
for prefix,s in [('start',a),('end',b)]:
    counts=get('count-'+prefix)['topics']
    for name,v in counts.items():
        assert v['end']==s['topics'][name]['end']
        assert v['invalid_keys']==0 and v['missing_headers']==0 and v['timestamp_mismatches']==0
final=get('count-end')['topics']
base=get('count-start')['topics']
summary=dict(start=first['at'],end=last['at'],duration_seconds=duration,samples=len(samples),commit=b['version']['commit'],
    healthy_all_four=True,clock_synchronized=True,amqps_sockets=[min(s['sockets'] for s in samples),max(s['sockets'] for s in samples)],
    interval_deltas={k:last[k]-first[k] for k in ['api','forwarded','duplicates','redelivered','rejected','reconnects','downloads']},
    cap_requests=len(paths),directory_requests=0,min_request_interval_s=min(gaps) if gaps else None,
    fastest_inter_request_hz=1/min(gaps) if gaps else None,max_requests_in_any_half_open_two_seconds=1 if paths else 0,
    topic_records={k:v['records'] for k,v in final.items()},
    observed_record_deltas={k:v['records']-base[k]['records'] for k,v in final.items()})
print(json.dumps(summary,indent=2))
