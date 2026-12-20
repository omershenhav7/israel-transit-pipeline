import brotli, json, sys, glob, os
import duckdb
from concurrent.futures import ProcessPoolExecutor
src, out = sys.argv[1], sys.argv[2]
def parse(p):
    snap = os.path.basename(p)[:-3]
    try:
        j = json.loads(brotli.decompress(open(p, 'rb').read()))
    except Exception as e:
        return snap, None
    rows = []
    sd = j['Siri']['ServiceDelivery']
    for dlv in sd.get('StopMonitoringDelivery', []):
        for x in dlv.get('MonitoredStopVisit', []):
            m = x['MonitoredVehicleJourney']; c = m.get('MonitoredCall', {}); loc = m.get('VehicleLocation', {})
            oa = m.get('OriginAimedDepartureTime', '')
            if not oa.startswith('2026-12-17'): continue
            rows.append((snap, x.get('RecordedAtTime'), m.get('LineRef'), m.get('OperatorRef'), oa,
                         m.get('FramedVehicleJourneyRef', {}).get('DatedVehicleJourneyRef'),
                         m.get('VehicleRef'), c.get('StopPointRef'), c.get('Order'), c.get('DistanceFromStop'),
                         loc.get('Latitude'), loc.get('Longitude')))
    return snap, rows
files = sorted(glob.glob(os.path.join(src, '*.br')))
import csv
tmp = out + '.csv'
fh = open(tmp, 'w', newline=''); w = csv.writer(fh)
w.writerow(['snap','recorded_at','line_ref','operator_ref','origin_aimed','journey_ref','vehicle_ref','stop_ref','ord','dist','lat','lon'])
bad = []
with ProcessPoolExecutor(3) as ex:
    for snap, rows in ex.map(parse, files, chunksize=8):
        if rows is None: bad.append(snap); continue
        w.writerows(rows)
print('files', len(files), 'bad', bad[:10], len(bad))
fh.close()
con = duckdb.connect()
con.execute(f"copy (select * from read_csv('{tmp}', header=true, all_varchar=true)) to '{out}' (format parquet)")
print(con.execute(f"select count(*) from '{out}'").fetchall())
os.remove(tmp)
