import csv
import json
import re
import sqlite3
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent
IST = timezone(timedelta(hours=5, minutes=30))
DAY = 288
UPSERT = '''INSERT INTO k VALUES (?,?,?,?,?,?,?) ON CONFLICT(c,t) DO UPDATE SET
 q=excluded.q,b=excluded.b,p=excluded.p,r=excluded.r,a=excluded.a WHERE excluded.q>k.q'''


def ingest(db, source):
    db.execute('CREATE TABLE k(c,t INTEGER,q INTEGER,b INTEGER,p REAL,r INTEGER,a INTEGER,PRIMARY KEY(c,t)) WITHOUT ROWID')
    raw = late = 0
    latest = None
    def readings():
        nonlocal raw, late, latest
        for q, ts, cell, total, prb, rrc, drops, attempts, avail in source:
            raw += 1
            t = int(datetime.fromisoformat(ts).timestamp())
            latest = t if latest is None else max(latest, t)
            if t < latest - 7200:
                late += 1
                continue
            yield cell, t, int(q), int(total), float(prb) if prb else None, int(rrc), int(avail)
    db.executemany(UPSERT, readings())
    db.commit()
    start, end, unique = db.execute('SELECT min(t),max(t),count(*) FROM k').fetchone()
    if start is None:
        raise ValueError('No readings remained after applying the late-row limit')
    return start, end, unique, raw, late


def delta(previous, current):
    if previous is None:
        return 0
    return current if current < previous else current - previous


def normalize_prb(value, vendor):
    return value * 100 if vendor == 'CHARLIE' else value


def analyze(job):
    path, cells, epoch, n = job
    db = sqlite3.connect(path)
    traffic = [0] * n
    resets = samples = prb_total = 0
    outages, suspects = [], []
    for meta in cells:
        cell = meta['cell_id']
        row = ['M'] * n
        decommissioned = None
        if meta['decommissioned_at']:
            decommissioned = int(datetime.fromisoformat(meta['decommissioned_at']).timestamp())
            first_retired = max(0, (decommissioned - epoch + 299) // 300)
            for i in range(first_retired, n):
                row[i] = 'X'
        volume = [0] * n
        history = [None] * n
        previous = None
        query = 'SELECT t,b,p,r,a FROM k WHERE c=? ORDER BY t'
        for t, counter, p, rrc, avail in db.execute(query, (cell,)):
            if decommissioned is not None and t >= decommissioned:
                continue
            i = (t - epoch) // 300
            traffic[i] += delta(previous, counter)
            volume[i] = delta(previous, counter)
            resets += previous is not None and counter < previous
            if p is not None:
                samples += 1
                prb_total += round(normalize_prb(p, meta['vendor']) * 100)
            row[i] = 'D' if avail == 0 else 'A'
            if avail == 300:
                history[i] = volume[i]
            if i >= DAY and avail == 300 and counter == previous and rrc == 0:
                row[i] = 'Q'
            previous = counter
        for match in re.finditer('D{2,}', ''.join(row)):
            outages.append((meta['site_id'], *match.span(), cell))
        for match in re.finditer('Q+(?:MQ+)*', ''.join(row)):
            a, b = match.span()
            quiet = [i for i in range(a, b) if row[i] == 'Q']
            baseline = [history[i - DAY] for i in quiet if i >= DAY and history[i-DAY] is not None]
            busy = sum(v > 0 for v in baseline)
            if len(quiet) >= 12 and len(baseline) >= .8 * len(quiet) and busy >= .8 * len(baseline):
                suspects.append(dict(cell=cell, start=a, end=b, observed=len(quiet),
                                     baseline=len(baseline), busy=busy, prior=sum(baseline)))
                for i in quiet:
                    row[i] = 'S'
        meta['state'] = ''.join(row).replace('Q', 'A')
    db.close()
    return cells, traffic, resets, samples, prb_total, outages, suspects


def merge_incidents(outages, maintenance):
    grouped = []
    for site, start, end, cell in sorted(outages):
        if grouped and grouped[-1]['site'] == site and start < grouped[-1]['end']:
            event = grouped[-1]
            event['end'] = max(event['end'], end)
        else:
            event = dict(site=site, start=start, end=end, cells=[])
            grouped.append(event)
        if cell not in grouped[-1]['cells']:
            grouped[-1]['cells'].append(cell)
    for event in grouped:
        event['ticket'] = next((ticket for site, start, end, ticket in maintenance
                                if site == event['site'] and start <= event['start']
                                and event['end'] <= end), None)
    return sorted(grouped, key=lambda e: e['start'], reverse=True)


def build_report():
    with open(ROOT / 'cells.csv', newline='') as f:
        inventory = list(csv.DictReader(f))
    cells, outages, suspects = [], [], []
    resets = prb_total = samples = 0
    with TemporaryDirectory() as temp:
        db_path = str(Path(temp) / 'feed.sqlite')
        db = sqlite3.connect(db_path)
        with open(ROOT / 'kpi_5min.csv', newline='') as f:
            reader = csv.reader(f)
            next(reader)
            epoch, last, unique, raw, late = ingest(db, reader)
        db.close()
        intervals = (last - epoch) // 300 + 1
        traffic = [0] * intervals
        jobs = [(db_path, inventory[i::4], epoch, intervals) for i in range(4)]
        with ProcessPoolExecutor(max_workers=4) as pool:
            for group, series, reset_count, sample_count, prb, event_rows, alerts in pool.map(analyze, jobs):
                traffic = [x + y for x, y in zip(traffic, series)]
                resets += reset_count
                samples += sample_count
                prb_total += prb
                cells.extend(group)
                outages.extend(event_rows)
                suspects.extend(alerts)
    def ist_slot(value):
        return (datetime.fromisoformat(value).replace(tzinfo=IST).timestamp() - epoch) / 300
    with open(ROOT / 'maintenance.csv', newline='') as f:
        reader = csv.reader(f)
        next(reader)
        windows = [(site, ist_slot(start), ist_slot(end), ticket)
                   for ticket, site, activity, start, end in reader]
    missing = sum(cell['state'].count('M') for cell in cells)
    retired = sum(cell['state'].count('X') for cell in cells)
    expected = len(cells) * intervals
    if unique + missing + retired != expected:
        raise AssertionError(f'Grid accounting mismatch: {unique} readings, {missing} missing, {retired} retired, expected {expected}')
    stats = dict(raw=raw, late=late, unique=unique, duplicates=raw-late-unique,
                 bytes=sum(traffic), resets=resets, missing=missing, retired=retired,
                 samples=samples, prb=prb_total / 100 / samples if samples else None)
    return dict(stats=stats, epoch=epoch, traffic=traffic,
                events=merge_incidents(outages, windows),
                suspects=sorted(suspects, key=lambda s: -s['prior']),
                cells=sorted(cells, key=lambda c: c['cell_id']))


if __name__ == '__main__':
    report = build_report()
    payload = json.dumps(report, separators=(',', ':'))
    (ROOT / 'report.json').write_text(payload, encoding='utf8')
    template = ROOT / 'console.html'
    if template.exists():
        safe_payload = payload.replace('<', r'\u003c').replace('>', r'\u003e')
        (ROOT / 'index.html').write_text(
            template.read_text(encoding='utf8').replace('/*REPORT*/', safe_payload), encoding='utf8')
    print(json.dumps(report['stats'], indent=2))
    print(f"Incident groups: {len(report['events'])}, planned: {sum(bool(e['ticket']) for e in report['events'])}, unplanned: {sum(not e['ticket'] for e in report['events'])}")
    print(f"Sleeping-cell candidates: {len(report['suspects'])}")
