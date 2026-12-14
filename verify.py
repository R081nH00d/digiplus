"""Cross-check this assignment's report directly against the CSVs without importing pipeline.py."""
import csv
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
IST = timezone(timedelta(hours=5, minutes=30))


def check(label, actual, expected):
    if actual != expected:
        raise ValueError(f'{label} mismatch. Recomputed {actual!r}, report has {expected!r}')


def verify(db):
    report = json.loads((ROOT / 'report.json').read_text(encoding='utf8'))
    stats = report['stats']
    with (ROOT / 'cells.csv').open(newline='') as f:
        inventory = {r['cell_id']: r for r in csv.DictReader(f)}
    with (ROOT / 'maintenance.csv').open(newline='') as f:
        windows = list(csv.DictReader(f))

    # Keep every version on disk. Rank by sequence after the entire feed arrives.
    db.execute('CREATE TABLE feed(cell, ts, seq INTEGER, counter INTEGER, prb REAL, rrc INTEGER, avail INTEGER)')
    with (ROOT / 'kpi_5min.csv').open(newline='') as f:
        rows = csv.reader(f)
        next(rows)
        db.executemany('INSERT INTO feed VALUES (?,?,?,?,?,?,?)', (
            (cell, ts, seq, counter, prb or None, rrc, avail)
            for seq, ts, cell, counter, prb, rrc, _, _, avail in rows))
    origin, raw = db.execute('SELECT unixepoch(min(ts)), count(*) FROM feed').fetchone()
    check('start time', origin, report['epoch'])
    check('input rows', raw, stats['raw'])
    db.execute('''CREATE TABLE readings AS
        WITH ranked AS (
            SELECT *, row_number() OVER (PARTITION BY cell, ts ORDER BY seq DESC) AS rank
            FROM feed
        ), winners AS (
            SELECT cell, (unixepoch(ts)-?)/300 AS slot, counter, prb, rrc, avail,
                   lag(counter) OVER (PARTITION BY cell ORDER BY ts) AS previous
            FROM ranked WHERE rank=1
        )
        SELECT *, CASE WHEN previous IS NULL THEN 0 WHEN counter<previous THEN counter
                       ELSE counter-previous END AS volume FROM winners''', (origin,))
    db.execute('CREATE UNIQUE INDEX lookup ON readings(cell, slot)')
    unique, resets = db.execute('SELECT count(*), sum(counter<previous) FROM readings').fetchone()
    check('unique readings', unique, stats['unique'])
    check('duplicate rows', raw-unique, stats['duplicates'])
    check('counter resets', resets, stats['resets'])
    print(f'PASS   {raw:,} rows - {raw-unique:,} duplicates = {unique:,} readings')
    series = dict(db.execute('SELECT slot, sum(volume) FROM readings GROUP BY slot'))
    check('interval count', max(series)+1, len(report['traffic']))
    for slot, value in enumerate(report['traffic']):
        check(f'traffic at slot {slot}', series.get(slot, 0), value)
    total = sum(series.values())
    check('total bytes', total, stats['bytes'])
    print(f'PASS   All {len(report["traffic"])} intervals agree, {total:,} bytes, {resets} resets')
    db.execute('CREATE TABLE vendors(cell PRIMARY KEY, vendor)')
    db.executemany('INSERT INTO vendors VALUES (?,?)', ((c, m['vendor']) for c,m in inventory.items()))
    samples, mean = db.execute('''SELECT count(prb), avg(CASE WHEN vendor='CHARLIE'
        THEN 100*prb ELSE prb END) FROM readings JOIN vendors USING(cell)''').fetchone()
    check('PRB sample count', samples, stats['samples'])
    check('PRB mean', round(mean, 8), round(stats['prb'], 8))
    print(f'PASS   Mean PRB {mean:.2f}% across {samples:,} samples after vendor conversion')

    def local(slot):
        return datetime.fromtimestamp(origin+slot*300, IST).replace(tzinfo=None)

    # Adjacent down slots have the same slot minus row number. Gaps split runs.
    runs = db.execute('''WITH down AS (
        SELECT cell, slot, slot-row_number() OVER (PARTITION BY cell ORDER BY slot) AS block
        FROM readings WHERE avail=0)
        SELECT cell, min(slot), max(slot)+1 FROM down GROUP BY cell, block HAVING count(*)>=2''').fetchall()
    groups = []
    for cell, start, end in runs:
        site = inventory[cell]['site_id']
        slots, cells = set(range(start, end)), {cell}
        for group in groups.copy():
            if group[0] == site and slots.intersection(group[1]):
                slots.update(group[1])
                cells.update(group[2])
                groups.remove(group)
        groups.append((site, slots, cells))
    expected = []
    for site, slots, cells in groups:
        a, b = min(slots), max(slots)+1
        ticket = next((w['ticket'] for w in windows if w['site_id']==site
                       and datetime.fromisoformat(w['start_ist']) <= local(a)
                       and local(b) <= datetime.fromisoformat(w['end_ist'])), None)
        expected.append((site, a, b, sorted(cells), ticket))
    displayed = [(e['site'], e['start'], e['end'], sorted(e['cells']), e['ticket']) for e in report['events']]
    check('site incidents', sorted(expected), sorted(displayed))
    planned = sum(bool(t) for _, _, _, _, t in expected)
    print(f'PASS   {len(runs)} cell outages form {len(groups)} incidents, {planned} planned and {len(groups)-planned} unplanned')

    print('Evidence for reported suspects only, times in IST')
    for alert in report['suspects']:
        cell, a, b = alert['cell'], alert['start'], alert['end']
        result = db.execute('''SELECT count(*), sum(u.volume), min(u.avail), max(u.rrc),
            count(y.volume), sum(y.volume>0), sum(y.volume)
            FROM readings u LEFT JOIN readings y ON y.cell=u.cell AND y.slot=u.slot-288 AND y.avail=300
            WHERE u.cell=? AND u.slot>=? AND u.slot<?''', (cell, a, b)).fetchone()
        check(cell, result, (alert['observed'], 0, 300, 0, alert['baseline'], alert['busy'], alert['prior']))
        print(f'PASS   {cell} {local(a):%d %b %H:%M}-{local(b):%H:%M}   {result[0]} readings, '
              f'{b-a-result[0]} missing, 0 B vs {result[6]/1e9:.2f} GB the previous day')


if __name__ == '__main__':
    with closing(sqlite3.connect('')) as db:
        verify(db)
