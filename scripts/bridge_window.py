"""Run once from the private Compose directory with the bridge healthy."""
from datetime import datetime, timezone
import json, pathlib, subprocess, time


def now():
    return datetime.now(timezone.utc).isoformat()


def status():
    return json.loads(pathlib.Path('data/bridge.json').read_text())


def compose(*args):
    subprocess.run(['docker','compose',*args,'bridge'], check=True)


before = status()
assert before['connected']
start_requested = now()
try:
    compose('stop')
    start = now()
    offline = status()
    assert not offline['connected']
    time.sleep(120)
finally:
    end = now()
    compose('start')
time.sleep(50)
after = status()
assert after['connected']
# String normalization to microsecond precision before interval comparisons.
def parse(s):
    return datetime.fromisoformat(s.split(".")[0] + "." + (s.split(".")[1].split("+")[0].rstrip("Z") + "000000")[:6] + "+00:00") if "." in s else datetime.fromisoformat(s.replace("Z","+00:00"))

events=[]
for f in sorted(pathlib.Path('data').glob('events-*'))[-2:]:
    with f.open() as lines:
        for l in lines:
            if not l.endswith('\n'):continue
            e=json.loads(l)
            if parse(start)<=parse(e['published_at'])<parse(end) and parse(e['received_at'])>=parse(end):
                events.append(e)
print(json.dumps(dict(stop_requested=start_requested,offline=start,start_requested=end,observed_until=now(),
                       before=before,offline_meter=offline,after=after,
                       matched=len(events),unique_ids=len({e['id'] for e in events}),
                       redelivered=sum(e['redelivered'] for e in events),
                       duplicate_flags=sum(e['duplicate'] for e in events),
                       first=events[:1],last=events[-1:]),indent=2))

