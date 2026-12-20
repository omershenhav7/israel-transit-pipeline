# SIRI vs GTFS check, 2026-12-17

The scripts behind [docs/research/realtime-siri.md](../../../docs/research/realtime-siri.md). They are one-off research code, not pipeline code, and the date (2026-12-17, a Thursday) is fixed in them.

```bash
python3 -m venv venv && venv/bin/pip install brotli duckdb
mkdir -p day/siri day/gtfs
B=https://openbus-stride-public.s3.eu-west-1.amazonaws.com
curl -o day/gtfs/feed.zip $B/gtfs_archive/2026/12/17/israel-public-transportation.zip
(cd day/gtfs && unzip feed.zip routes.txt trips.txt calendar.txt stop_times.txt)
# Real-time files from 2026-12-16 22:00 to 2026-12-18 02:00 UTC (the Israeli day plus 4 hours past midnight).
python3 -c "
from datetime import datetime as D, timedelta as T
t = D(2026,12,16,22)
while t < D(2026,12,18,2): print(t.strftime('%Y/%m/%d/%H/%M')); t += T(minutes=1)" |
  xargs -P 6 -I{} sh -c 'curl -s --retry 4 -o day/siri/$(echo {} | tr / _).br $0/stride-siri-requester/{}.br' $B
venv/bin/python planned.py day/gtfs day/planned.parquet
venv/bin/python siri_parse.py day/siri day/siri.parquet
venv/bin/python report.py
```

A missing minute comes back from S3 as a small XML error file. `siri_parse.py` lists those as bad and skips them.
