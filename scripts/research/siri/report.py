"""Print the coverage numbers. Run from the folder that holds day/ after planned.py and siri_parse.py."""
import duckdb

con = duckdb.connect("day/cmp.duckdb")
con.execute(open(__file__.replace("report.py", "compare.sql")).read())


def q(title, sql):
    r = con.execute(sql)
    print(f"## {title}")
    print([c[0] for c in r.description])
    for row in r.fetchall():
        print(row)
    print()


q("Planned rides found", "select count(*) planned, count(n_pos) found, round(100.0*count(n_pos)/count(*),1) pct from m")
con.execute("create or replace table extra as select * from sr where not exists (select 1 from p where p.route_id=sr.route_id and p.dep=sr.dep)")
q("Real-time rides not in the plan", "select count(*) n, sum(case when n_pos<=2 then 1 else 0 end) one_or_two_pings, sum(case when n_pos>=10 then 1 else 0 end) ten_plus from extra")
q("Trip number vs trip_id", "select count(*) found, sum(case when journey_ref=journey_num then 1 else 0 end) matches from m where n_pos is not null")
q("Tracking of found rides", """select count(*) found,
  sum(case when min_ord<=first_seq+1 then 1 else 0 end) seen_at_start,
  sum(case when max_ord>=last_seq-2 then 1 else 0 end) within_2_of_end,
  sum(case when max_ord>=last_seq-3 then 1 else 0 end) within_3_of_end,
  sum(case when max_gap_s<=600 then 1 else 0 end) no_gap_over_10min,
  sum(case when min_ord<=first_seq+1 and max_ord>=last_seq-3 and max_gap_s<=600 then 1 else 0 end) strict
  from m where n_pos is not null""")
q("Stops covered, gaps, first position vs planned departure", """select
  quantile_cont(1.0*(max_ord-min_ord+1)/n_stops,[0.1,0.25,0.5]) share_of_stops,
  quantile_cont(max_gap_s,[0.5,0.9,0.95]) max_gap_s,
  quantile_cont(first_vs_dep_s/60,[0.1,0.5,0.9]) first_pos_vs_dep_min
  from m where n_pos is not null""")
q("By planned departure hour", """select floor(dep_s/3600)::int h, count(*) planned,
  round(100.0*count(n_pos)/count(*),1) pct_found,
  round(100.0*sum(case when min_ord<=first_seq+1 and max_ord>=last_seq-2 then 1 else 0 end)/count(*),1) pct_start_to_end
  from m group by 1 order by 1""")
