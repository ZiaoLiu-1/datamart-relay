"""Read a bounded public replay and compare the CAP request counter."""
from datetime import datetime,timedelta,timezone
import subprocess
import json,time,urllib.parse
base='https://ziaoliu.io/pages/datamart-relay/api/'
def status():
    return json.loads(subprocess.check_output(['curl','-fsS',base+'status']))
before=status()
start=datetime.now(timezone.utc)-timedelta(minutes=10)
url=base+'replay?'+urllib.parse.urlencode({'from':start.isoformat()})
t=time.monotonic()
p=subprocess.run(['curl','-NsSf','--max-time','24',url],capture_output=True,text=True,check=True)
elapsed=time.monotonic()-t
time.sleep(1.2) # Allow a full meter flush between the final record and the second sample.
after=status()
assert 'event: end' in p.stdout
items=[json.loads(line[6:]) for line in p.stdout.splitlines() if line.startswith('data: ')]
tail=items.pop()
assert 0<len(items)==tail['count']<=tail['limit']==200
assert elapsed>=(len(items)-1)*.05
parts={}
for e in items:
    k=e['topic']+'-'+str(e['partition'])
    rng=parts.setdefault(k,dict(first=e['offset'],last=-1,n=0))
    assert e['offset']>rng['last']
    assert datetime.fromisoformat(e['published_at'].replace('Z','+00:00'))>=start
    rng['last']=e['offset']
    rng['n']+=1
print(json.dumps(dict(url=url,seconds=elapsed,**tail,per_partition=parts,first=items[0]['id'],last=items[-1]['id'],
                      observed_from=before['now'],observed_to=after['now'],
                      downloads_before=before['fetcher']['downloads'],downloads_after=after['fetcher']['downloads']),indent=2))
assert before['fetcher']['downloads']==after['fetcher']['downloads']
