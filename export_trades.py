import sqlite3, csv

db = 'trades.db'
out = 'trades.csv'
cols = ["id","received_at","executed_at","action","symbol","qty_requested","qty_executed","order_type","leverage","position_side","reduce_only","status","error","order_json","raw_request"]

con = sqlite3.connect(db)
cur = con.cursor()
cur.execute("SELECT " + ",".join(cols) + " FROM executions ORDER BY id")
rows = cur.fetchall()
con.close()

with open(out, 'w', newline='', encoding='utf-8') as f:
    w = csv.writer(f)
    w.writerow(cols)
    w.writerows(rows)

print(f"Wrote {out} ({len(rows)} rows)")
