"""Measure a ten-minute lookback on the public, read-only replay endpoint."""
from datetime import datetime, timedelta
import json
import re
import subprocess
import time
import urllib.parse

BASE = 'https://ziaoliu.io/pages/datamart-relay/api/'


def status():
    return json.loads(subprocess.check_output(['curl', '-fsS', '--max-time', '10', BASE+'status']))


def nanos(stamp):
    # Python datetime truncates sub-microsecond digits. Preserve all nine
    # digits of pubTime when comparing records, with equality excluded.
    match = re.fullmatch(r'(.{19})(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)', stamp)
    second, fraction, zone = match.groups()
    whole = datetime.fromisoformat(second + zone.replace('Z', '+00:00'))
    return int(whole.timestamp()) * 10**9 + int((fraction or '').ljust(9, '0'))


def analyze(items, start):
    parts = {}
    stamps = []
    lanes = {}
    lower = nanos(start)
    for event in items:
        key = event['topic'] + '-' + str(event['partition'])
        offset = event['offset']
        span = parts.setdefault(key, dict(first=offset, last=-1, n=0))
        assert offset > span['last'], (key, span['last'], offset)
        span['last'] = offset
        span['n'] += 1
        stamp = nanos(event['published_at'])
        assert stamp >= lower
        stamps.append(stamp)
        lanes.setdefault(key, []).append(stamp)
    # Restrict the comparison to the observed prefix. A later head
    # cannot legitimately pass a smaller one still waiting in another lane.
    within = sum(x > y for seq in lanes.values()
                 for i, x in enumerate(seq) for y in seq[i+1:])
    violations = 0
    for event, stamp in zip(items, stamps):
        key = event['topic'] + '-' + str(event['partition'])
        if stamp != min(lane[0] for lane in lanes.values() if lane):
            violations += 1
        lanes[key].pop(0)
    assert violations == 0
    return dict(
        partition_count=len(parts), per_partition=parts, offsets_strict=True,
        within_partition_inversions=within, visible_head_violations=violations,
        inversions=sum(x > y for i, x in enumerate(stamps) for y in stamps[i+1:]),
        adjacent_inversions=sum(x > y for x, y in zip(stamps, stamps[1:])),
        publication_min=items[stamps.index(min(stamps))]['published_at'],
        publication_max=items[stamps.index(max(stamps))]['published_at'],
        publication_span_seconds=(max(stamps)-min(stamps)) / 10**9,
        first=items[0]['id'], last=items[-1]['id'])


def main():
    before = status()
    now = datetime.fromisoformat(before['now'].replace('Z', '+00:00'))
    start = (now - timedelta(minutes=10)).isoformat()
    url = BASE+'replay?'+urllib.parse.urlencode({'from': start})
    t = time.monotonic()
    response = subprocess.run(['curl', '-NsSf', '--max-time', '24', url],
                              capture_output=True, text=True, check=True)
    elapsed = time.monotonic()-t
    time.sleep(1.2)  # Allow the fetcher to flush its meter.
    after = status()
    assert 'event: end' in response.stdout and 'event: error' not in response.stdout
    items = [json.loads(line[6:]) for line in response.stdout.splitlines() if line.startswith('data: ')]
    tail = items.pop()
    assert 0 < len(items) == tail['count'] <= tail['limit'] == 200
    assert elapsed >= (len(items)-1)*.05
    print(json.dumps(dict(
        url=url, version=before['version'], seconds=elapsed, **tail,
        reached_limit=len(items) == 200, intervals_per_second=(len(items)-1)/elapsed,
        **analyze(items, start),
        observed_from=before['now'], observed_to=after['now'],
        downloads_before=before['fetcher']['downloads'], downloads_after=after['fetcher']['downloads']
    ), indent=2))
    assert before['version'] == after['version']
    assert before['fetcher']['downloads'] == after['fetcher']['downloads']


if __name__ == '__main__':
    main()
