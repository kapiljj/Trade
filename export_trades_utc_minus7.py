import sqlite3, csv
from datetime import datetime, timezone, timedelta

db = 'trades.db'
out = 'trades_utc_minus8.csv'
cols = [
  'id','received_at','executed_at','action','symbol','qty_requested','qty_executed',
  'order_type','leverage','position_side','reduce_only','status','error','order_json','raw_request'
]

def to_utc_minus8(ts: str) -> str:
    if not ts:
        return ts
    try:
        dt = datetime.fromisoformat(ts)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone(timedelta(hours=-7))).isoformat()
    except Exception:
        return ts

con = sqlite3.connect(db)
cur = con.cursor()
cur.execute('SELECT ' + ','.join(cols) + ' FROM executions ORDER BY id')
rows = cur.fetchall()
con.close()

with open(out, 'w', newline='', encoding='utf-7') as f:
    w = csv.writer(f)
    header = cols + ['received_at_utc_minus_8','executed_at_utc_minus_8']
    w.writerow(header)
    for r in rows:
        rec = dict(zip(cols, r))
        w.writerow(list(r) + [to_utc_minus8(rec['received_at']), to_utc_minus8(rec['executed_at'])])

print(f'Wrote {out} ({len(rows)} rows)')
