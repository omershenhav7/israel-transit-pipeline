import duckdb, sys
g = sys.argv[1]
con = duckdb.connect()
def t(name): return f"read_csv('{g}/{name}.txt', header=true, all_varchar=true)"
for n in ['routes','trips','calendar','stop_times']:
    con.execute(f"create view {n}_raw as select * from {t(n)}")
    cols = [r[0] for r in con.execute(f"describe {n}_raw").fetchall()]
    sel = ", ".join(f'"{c}" as "{c.lstrip(chr(0xfeff))}"' for c in cols)
    con.execute(f"create view {n} as select {sel} from {n}_raw")
# 2026-12-17 is a Thursday. Same rules as gold: buses (route_type 3), calendar runs on D, start = departure at lowest stop_sequence.
con.execute("""
create table planned as
with bus_trips as (
  select t.trip_id, t.route_id, t.direction_id, r.agency_id
  from trips t join routes r using (route_id)
  join calendar c using (service_id)
  where trim(r.route_type)='3' and c.thursday='1' and c.start_date<='20261217' and c.end_date>='20261217'
),
st as (
  select trip_id, cast(stop_sequence as int) seq, departure_time, arrival_time
  from stop_times where trip_id in (select trip_id from bus_trips)
),
ends as (
  select trip_id, min(seq) first_seq, max(seq) last_seq, count(*) n_stops,
         arg_min(departure_time, seq) dep, arg_max(arrival_time, seq) arr
  from st group by trip_id
)
select b.*, e.first_seq, e.last_seq, e.n_stops, e.dep, e.arr,
  split_part(b.trip_id,'_',1) journey_num,
  cast(split_part(e.dep,':',1) as int)*3600+cast(split_part(e.dep,':',2) as int)*60+cast(split_part(e.dep,':',3) as int) dep_s,
  cast(split_part(e.arr,':',1) as int)*3600+cast(split_part(e.arr,':',2) as int)*60+cast(split_part(e.arr,':',3) as int) arr_s
from bus_trips b join ends e using (trip_id)
""")
con.execute(f"copy planned to '{sys.argv[2]}' (format parquet)")
print(con.execute("select count(*) rides, count(distinct route_id) routes, count(distinct (route_id, dep)) uniq_route_dep, min(dep), max(dep) from planned").fetchall())
