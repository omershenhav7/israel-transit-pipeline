create or replace view s as
select distinct line_ref, operator_ref, substr(origin_aimed,12,8) dep, journey_ref, vehicle_ref,
       cast(ord as int) ord, cast(dist as int) dist, recorded_at,
       epoch(cast(recorded_at as timestamptz)) rec_s
from 'day/siri.parquet';
create or replace table sr as
select line_ref route_id, dep,
       count(distinct recorded_at) n_pos, count(distinct vehicle_ref) n_veh,
       min(ord) min_ord, max(ord) max_ord,
       max(journey_ref) journey_ref,
       min(rec_s) first_s, max(rec_s) last_s
from s group by 1,2;
create or replace table gaps as
select route_id, dep, max(g) max_gap_s from (
  select line_ref route_id, dep, rec_s - lag(rec_s) over (partition by line_ref, dep order by rec_s) g
  from (select distinct line_ref, dep, rec_s from s)) group by 1,2;
create or replace table p as select * from 'day/planned.parquet';
create or replace table m as
select p.*, sr.n_pos, sr.n_veh, sr.min_ord, sr.max_ord, sr.journey_ref, g.max_gap_s,
  sr.first_s - (epoch(timestamptz '2026-12-17 00:00:00+02') + p.dep_s) first_vs_dep_s,
  sr.last_s  - (epoch(timestamptz '2026-12-17 00:00:00+02') + p.arr_s) last_vs_arr_s
from p left join sr on sr.route_id=p.route_id and sr.dep=p.dep
left join gaps g on g.route_id=p.route_id and g.dep=p.dep;
