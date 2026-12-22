# Stage 4: gold

**Status: approved 2026-11-25, nothing built.**

**Goal:** turn each day's silver tables into the star schema of [`schema.md`](schema.md): what every bus was planned to do on that date, with routes and stops as they were that day, kept forever.

**Why:** the Ministry's feed forgets the past. Gold is the part of this project that remembers it, and the base that real-time data will later be compared with. Lateness will be measured against `planned_arrival`.

Gold is the last part of `gtfs_build`, after silver.

How to read this document: what the user decided is under "Decided". Everything marked *my call* was proposed by the assistant. The user approved the design as a whole, which does not make those calls the user's own ideas.

## Goals

- One fact row per planned stop visit, per service date.
- The history of every route and stop, so a past day is read as it was then.
- Any day can be built or rebuilt alone, in any order, from its own zip.
- Nothing is published for a day before it passes a quality gate.

## Non-goals

- Alerts. Gold only records results and flags.
- Real-time data, and matching GPS to visits.
- Speed for many readers. The data is internal, so a more complex join is fine.
- Non-bus modes.

## Anti-goals

- Never build a day from another day's feed, and never fill in a missed day.
- Never delete a gold partition because of age. `cleanup()` in `lakehouse.py` does that, so it must never be called on a gold table.
- Never lose a visit in a join, and never multiply one.
- Never let the result for one day depend on which other days were built, or when. (The one thing that looks at other days is the row-count flag, which changes no data.)

## Constraints

- One VM (2 OCPU, 12 GB), one Spark job at a time (the 1-slot `spark` pool), 4 GB driver.
- No metastore: there is no Glue catalog, tables are paths on S3.
- Delta commits one table at a time. There is no transaction across tables.
- Storage has no keys. Gold's checks enforce them.
- Silver on 2026-11-25 kept 6,603 routes, 326,709 trips, 12,491,639 stop times, 30,649 stops and stations, 29 operators and 31,780 calendar rows, with no rejects. That is the whole feed, about 31 service dates. One date is a part of it: about 4.7M visits on a weekday by an older, unverified estimate.
- A bronze and silver run takes about 33 minutes.

## Decided

1. **A day is rebuilt alone.** Building day D reads only D's zip (bronze and silver are rebuilt from it if they expired) and replaces only D's results. Days may be built in any order. After a logic bug, rerun every day from the first affected one through today. After a failed day, rerun that day alone. Later days don't wait for it. Missed days stay missing.
2. **Daily snapshots.** Routes and stops are kept as daily snapshots forever, one partition per day.
3. **SCD2 dimensions by date.** `dim_route` and `dim_stop` are one table each, recomputed from all snapshots on every run. Facts join them by `route_id` / `stop_id` and by `service_date` between `valid_from` and `valid_to` (null `valid_to` = still valid). No surrogate keys and no hash.
4. **Tolerant gate.** Up to 0.1% unmatched stop visits pass and are recorded. Above that the day fails. Stop times whose trip was rejected can't be kept, because their route and service days aren't known. They are dropped, recorded, and counted toward the same limit.
5. **Unusual row count.** Flagged and recorded, and still published. Only an empty day fails.
6. **Slightly wide fact.** Besides `route_id` and `stop_id` it carries `line_id`, `operator_id` and the stop's latitude and longitude, because the next stage matches GPS positions to stops. `planned_arrival` is the planned arrival at the stop.
7. **Dropped stop times count as if they ran on D.** A dropped stop time counts in full toward the 0.1% limit, though nobody can tell which service date it belongs to.
8. **Holidays include eves and leave out chol hamoed.** This decides the list, and so which days are left out of the row-count comparison.

## Approaches considered

How a fact points at a dimension version:

| Approach | Trade-off |
|---|---|
| **Natural ID + date range (chosen)** | Facts never need rewriting when dimension periods change, so days can be built in any order. Every query repeats a range condition, which a shared function hides. |
| Content hash as the key | Same content, same key, whatever the order. But a version that comes back (A, B, A) has one key and two periods, so one row can't hold its dates. |
| Content hash + separate history table | Solves A, B, A, at the cost of an extra table and an extra join just to read dates. |
| Hash of content and `valid_from` | Rejected: `valid_from` depends on other days, so building an older day late would change keys already stored in facts. |
| Classic SCD2 with surrogate keys | The textbook join. Needs days processed in date order, and rebuilding an old day means renumbering facts after it. |
| Daily dimensions (join on ID + date) | Simplest and fully per-day, but the "dimension" is 30K rows a day and doesn't show what changed. The snapshots still give this: joining the fact to the snapshot of its date returns the same rows. |

How wide the fact is:

| Option | Trade-off |
|---|---|
| Narrow: IDs only | Smallest, but every lateness query and GPS match starts with a date-range join. |
| **Slightly wide (chosen)** | Grouping by line or operator, and GPS matching, need no join. Costs four columns. |
| Fully wide: names, cities, station | No joins at all, but every name is repeated millions of times a day, and the dimensions lose their purpose. |

References that don't match:

| Option | Trade-off |
|---|---|
| Strict: any unmatched visit fails the day | Clean data, but one bad stop blocks a whole day of history. |
| **Tolerant, up to 0.1% (chosen)** | A few bad rows don't cost a day and stay visible. A broken feed still stops. |

Row count unusual for the weekday:

| Option | Trade-off |
|---|---|
| Block the day | Catches broken feeds, but strikes, holidays and real service changes would be blocked too. |
| **Flag and publish (chosen)** | The history stays complete and oddities can be found. A bad day can be published and needs a look. |

Where the gate runs:

| Option | Trade-off |
|---|---|
| **Staging tables, gate, then publish, as separate tasks (chosen, *my call*)** | Each step is visible and retried alone, as in bronze and silver, and the rows published are the rows checked. Costs a second write of the day and more Spark start-ups. |
| One job that computes, checks and writes | Fewer moving parts, but one failure redoes everything and Airflow shows one box. Rejected for bronze and silver for the same reason. |
| Publish, then check and undo | Readers see bad data, and an undo can crash too. |

## Tables

```
s3a://<bucket>/gold/fct_planned_stop_visit/service_date=YYYY-MM-DD/
s3a://<bucket>/gold/snapshot_route/feed_date=YYYY-MM-DD/
s3a://<bucket>/gold/snapshot_stop/feed_date=YYYY-MM-DD/
s3a://<bucket>/gold/dim_route/                     (not partitioned)
s3a://<bucket>/gold/dim_stop/                      (not partitioned)
s3a://<bucket>/gold/dim_date/                      (not partitioned)
s3a://<bucket>/gold/gate_result/service_date=YYYY-MM-DD/
s3a://<bucket>/gold/gate_unmatched/service_date=YYYY-MM-DD/
s3a://<bucket>/gold_staging/<table>/<partition>/   (kept 7 days)
```

The layout and names are *my call*. Paths come from `table_path(root, "gold", name)` and `table_path(root, "gold_staging", name)`. The service date always equals the feed date.

### `fct_planned_stop_visit`

Grain: one row per `(service_date, trip_id, stop_sequence)`. Columns in this order (*my call*, beyond what is decided above):

| Column | Type | From |
|---|---|---|
| `service_date` | date, not null | D, the partition column |
| `trip_id` | string, not null | silver `stop_times` |
| `stop_sequence` | int, not null | silver `stop_times` |
| `route_id` | string, not null | silver `trips` |
| `stop_id` | string, not null | silver `stop_times` |
| `line_id` | string | D's `snapshot_route`, null if the route is unmatched |
| `operator_id` | string | D's `snapshot_route`, null if the route is unmatched |
| `stop_lat`, `stop_lon` | double | D's `snapshot_stop` `lat`, `lon`, null if the stop is unmatched |
| `trip_headsign` | string | silver `trips` |
| `trip_start_time` | timestamp | departure from the trip's first stop, null if not known (below) |
| `planned_arrival` | timestamp, not null | `arrival_seconds` |
| `planned_departure` | timestamp, not null | `departure_seconds` |
| `boarding_allowed`, `alighting_allowed` | boolean | silver `stop_times` |
| `dist_from_trip_start_m` | int | silver `stop_times` |
| `is_first_stop`, `is_last_stop` | boolean | computed, null if not known (below) |
| `feed_date` | date, not null | D. Always equal to `service_date`, kept as lineage. |
| `_loaded_at` | timestamp, not null | when the day was staged |

The location columns are called `stop_lat` and `stop_lon` so they can't be confused with `dim_stop.lat` and `lon` once joined.

**Which trips run on D** (*my call*): the trip's `service_id` has a silver `calendar` row with D's weekday flag true and `start_date` ≤ D ≤ `end_date`. The feed has no `calendar_dates` file (checked on the Oct 9 feed), so the calendar is the whole rule.

**Times** (*my call*): `planned = (12:00 on D in Asia/Jerusalem, as an instant) − 12 hours + seconds`, all in absolute seconds. That is the GTFS definition. `25:30:00` becomes 01:30 on the next day and keeps service date D. On the two clock-change days, times after the change show the same wall clock as the feed. Times before it, in the small hours, are shifted by one hour. The GTFS rule says so; whether the Ministry's night trips mean it can only be checked against real-time data. Timestamps are stored as instants, so readers need the session time zone `Asia/Jerusalem`, which `get_spark` sets.

**First stop, last stop and start time** (*my call*): judged on every sequence number the feed gave the trip: silver's kept stop times plus the trip's stop times in `silver/_rejects` (`table = 'stop_times'`, with `trip_id` and `stop_sequence` read from the `row` JSON). Using only the kept rows would quietly make the second stop the first one, and give real-time matching a wrong start time.

- The lowest number is the first stop and the highest is the last.
- If the first stop's row was rejected, `trip_start_time` is null for the whole trip and no row has `is_first_stop` true. Same for the last stop and `is_last_stop`.
- If a rejected row's sequence number can't be read, the first and last aren't known: `trip_start_time`, `is_first_stop` and `is_last_stop` are null for the whole trip.
- A rejected stop in the middle changes nothing.

Within the day, rows are sorted by `route_id`, `trip_id`, `stop_sequence` (*my call*: compresses well, and lets a query for one route skip data).

### `snapshot_route` and `snapshot_stop`

D's routes and stops exactly as silver has them, with names joined in. Columns (*my call*: the dimension's columns and nothing else, so the dimension can be recomputed from snapshots alone):

| `snapshot_route` | Type | From silver |
|---|---|---|
| `route_id` | string | `routes` |
| `route_direction`, `route_variant` | string | `routes` |
| `line_id`, `line_public_number` | string | `routes` |
| `operator_id` | string | `routes` |
| `operator_name` | string | `operators`, left join, null if missing |
| `mode` | string | always `bus` |
| `origin_name`, `origin_city`, `destination_name`, `destination_city` | string | `routes` |
| `feed_date` | date | D, the partition column |
| `_loaded_at` | timestamp | when the day was staged |

| `snapshot_stop` | Type | From silver |
|---|---|---|
| `stop_id` | string | `stops`, both stops and stations |
| `stop_public_code`, `stop_name`, `street`, `city` | string | `stops` |
| `lat`, `lon` | double | `stops` |
| `station_id` | string | `stops`; for a station (`location_type` 1), its own `stop_id` |
| `station_name` | string | `stop_name` of the `stops` row with `location_type` 1 whose `stop_id` is this `station_id`. Left join, null if missing. |
| `platform`, `floor` | string | `stops` |
| `feed_date` | date | D, the partition column |
| `_loaded_at` | timestamp | when the day was staged |

Stations are rows, with themselves as their station. The design first left them out, assuming buses only stop at the platforms inside. The first real builds (2026-12-21 and 22) failed the gate on it: about 8,100 visits a day (0.18%) are at 54 stations themselves. `route_color` isn't kept. Each day is one small file per table.

Changing the snapshot's columns later means rebuilding every day from its zip, since the dimensions read all of them.

### `dim_route` and `dim_stop`

The snapshot's columns without `feed_date` and `_loaded_at`, then `valid_from` (date, not null), `valid_to` (date) and `is_current` (boolean, not null). Key: ID + `valid_from`.

**What a version is** (*my call*): all columns except the ID. Any difference, with null equal to null, is a new version. That gives the rule everything rests on:

> For every built day E, the dimension rows valid on E are exactly snapshot E.

Leaving a column out of the comparison would break it: the dimension would show one day's value on another.

**How periods are made** (the first two are *my call*, proposed earlier and not objected to):

- A *built day* is a day with a partition in the snapshot table. Missed, failed and not-yet-built days all look the same: no partition.
- A period continues from one built day to the next built day when the ID is in both with the same version. So it continues across a missed day when both sides match.
- It ends, with `valid_to` the last built day it was seen on, when the next built day has a different version or doesn't contain the ID. If both sides of a missed day differ, the missed day belongs to neither.
- `valid_from` is the first built day of the period. Both dates are inclusive.
- If the period reaches the newest built day, `valid_to` is null and `is_current` is true. "Newest" is by date, not by when it was built.

| Case | Result |
|---|---|
| A, B, A on three days | three rows, each with its own period |
| Nov 19 A, Nov 20 missed, Nov 21 A | one row from Nov 19 |
| Nov 19 A, Nov 20 missed, Nov 21 B | A 19–19, B from 21. Nov 20 has no version, and no facts either. |
| Nov 20 built late, with B | A 19–19, B 20–20, A from 21. The fact rows of 19 and 21 aren't touched and still match the same content. |
| Nov 19 rebuilt while Nov 25 is the newest | only periods around Nov 19 can change. `is_current` still means "in the Nov 25 snapshot". |
| A stop missing from one built day, then back | two periods. Silver's stops are those that buses visit in the ~31 days of the feed, so this can happen without a real change. |

Rebuilding D can move other periods' boundaries. It can't change which content is valid on any other built day, so other days' results stay the same.

### `dim_date`

One row per day from 2026-11-01 to December 31 of the next year (by today's date in Israel), replaced whole on every run. Columns and types as in [`schema.md`](schema.md). `day_name` is in English.

**Holidays** (which days count is decided; where the list comes from is *my call*) come from a CSV in git (`holiday_date,holiday_name`, with a `covered_to` date in code), filled once from a published Hebrew calendar and checked by the user. No service and no new dependency, the list can be reviewed, and it gives the same result every time. `is_holiday` is null after `covered_to`, so an expired list reads as "not known" and not as "no holiday". The first list covers through the end of 2028. It holds Rosh Hashanah (both days), Yom Kippur, the first day of Sukkot, Simchat Torah, the first and seventh days of Passover, Independence Day and Shavuot, each with its eve, and no chol hamoed. A library was the alternative: it never runs out, but adds a dependency whose list can change between versions.

### `gate_result` and `gate_unmatched`

`gate_result`, one row per service date:

| Column | Type | Meaning |
|---|---|---|
| `service_date` | date | D, the partition column |
| `status` | string | `passed` or `failed`. Always `passed` in gold; failures stay in staging. |
| `failed_checks` | string | comma-separated check names, null if passed |
| `visits`, `trips`, `routes`, `stops` | long | rows in the fact, distinct trips in it, rows in each snapshot |
| `stop_missing`, `route_missing`, `operator_missing` | long | unmatched visits, kept in the fact |
| `trip_missing`, `calendar_missing` | long | stop times dropped |
| `unmatched_share` | double | the number compared with 0.1% |
| `trips_without_start` | long | trips with a null `trip_start_time` |
| `count_check` | string | `normal`, `unusual`, `holiday` or `not_enough_history` |
| `baseline_visits` | double | what `visits` was compared with, null if not judged |
| `baseline_days` | int | how many days that came from |
| `_loaded_at` | timestamp | when the gate ran |

`gate_unmatched`, one row per reason and missing ID: `service_date` (date, the partition column), `reason` (string), `missing_id` (string, null if unknown), `visits` (long), `_loaded_at`. Grouping keeps it small even when a whole day is wrong. The kept visits themselves can be found in the fact.

**A row in gold's `gate_result` means D is completely published** (*my call*). Publishing deletes D's row first and writes it back last.

### The date join

*My call:* a function, `planned_visits(spark, root, date_from, date_to)`, in the gold module. A persistent view isn't possible: Spark keeps views in a metastore, and there is none. A temporary view lasts one session, so for SQL a second function, `register_views(spark, root)`, registers the fact, the dimensions and the joined result (`planned_visits`) as temporary views.

- Left joins to `dim_route` and `dim_stop`, so unmatched visits stay. The condition is the ID, `valid_from <= service_date`, and `valid_to` null or `>= service_date`.
- Dates are filtered on the fact's partition before joining, and the dimensions are broadcast, being small.
- Columns: all fact columns, then from the route `route_direction`, `route_variant`, `line_public_number`, `operator_name`, `mode`, `origin_name`, `origin_city`, `destination_name`, `destination_city`, then from the stop `stop_public_code`, `stop_name`, `street`, `city` (as `stop_city`), `platform`, `floor`, `station_id`, `station_name`, then `route_matched` and `stop_matched` (boolean).
- `line_id`, `operator_id`, `stop_lat` and `stop_lon` are the fact's own.

## Building a day

```
spark-submit src/transit/jobs/gold.py --step stage_dims --feed-date 2026-11-25
```

Five steps, one `spark-submit` each (*my call* on the split). Every read and write of a day's table is limited to D's partition, and every write of it uses `replaceWhere`, then compares the rows written with the rows meant to be written.

**1. `stage_dims`**: from silver `routes`, `operators`, `stops`.
   1. Fail without writing if D's partition of any of the three is missing or empty.
   2. Delete D's row from staging `gate_result`, so an old pass can't cover new rows.
   3. Write staging `snapshot_route` and `snapshot_stop`.

**2. `stage_fact`**: from silver `stop_times`, `trips`, `calendar` and `_rejects`, and the staged snapshots.
   1. Fail without writing if D's partition of a silver table (except `_rejects`, which may be empty) or a staged snapshot is missing.
   2. Delete D's row from staging `gate_result`.
   3. Left join stop times to trips, and trips to calendar. Put the stop times with no trip, or whose trip has no calendar row, aside as dropped.
   4. Keep the trips that run on D, compute the times and flags above, and left join the staged snapshots for `line_id`, `operator_id`, `stop_lat` and `stop_lon`.
   5. Write staging `dropped_stop_times` (grouped, with the columns of `gate_unmatched`), then staging `fct_planned_stop_visit`.

**3. `gate`**: below. Reads staging, the holiday list, and gold's `gate_result` for the row-count flag. Writes staging `gate_unmatched` and `gate_result`, then fails the task if the day failed.

**4. `publish_dims`**: stop unless D's staging `gate_result` says `passed`.
   1. Delete D's row from gold `gate_result`.
   2. Copy D's staged `snapshot_route`, then `snapshot_stop`, to gold.
   3. Recompute `dim_route` and `dim_stop` from all gold snapshots. Check both before writing: no two periods of an ID overlap, no null `valid_from`, and the rows valid on D equal snapshot D. Then overwrite `dim_route`, `dim_stop`, `dim_date`.

**5. `publish_fact`**: stop unless D's staging `gate_result` says `passed`.
   1. Copy D's staged fact to gold, then `gate_unmatched`.
   2. Write D's row to gold `gate_result`, last.
   3. `cleanup()` on the staging tables (7 days, like silver).
   4. `VACUUM` the gold tables.

**Why this order:** dimensions before facts, so a new day's visits are never visible without their routes and stops, and the marker last.

**Retention** (*my call*): fact, snapshots, dimensions and gate tables are kept forever. `VACUUM` with Delta's default 7 days removes only files that a rewrite has already replaced, which matters most for the dimensions, rewritten every day. A day needed again after that is rebuilt from its zip. `cleanup()` only knows a `feed_date` column, and the staged fact and gate tables use `service_date`, so it needs a column parameter. In this stage it is used on `gold_staging` only.

## The gate

It runs on staged rows, before anything in gold changes. The day fails if any of these fails:

| Check | Rule |
|---|---|
| `not_empty` | the staged fact and both snapshots have rows |
| `unique_visits` | `(trip_id, stop_sequence)` appears once |
| `unique_dims` | `route_id` and `stop_id` each appear once in their snapshot. Together with the period checks in `publish_dims`, each visit matches at most one row per dimension. |
| `required_values` | no null where the fact says "not null", and `service_date` = D everywhere |
| `unmatched` | the share below is at most 0.1% (exactly 0.1% passes) |

**What is unmatched** (*my call*). Each visit is counted once, under the first reason that applies:

| Reason | Meaning | What happens | `missing_id` |
|---|---|---|---|
| `trip_missing` | the stop time's trip isn't in silver `trips`, so it was rejected | dropped | `trip_id` |
| `calendar_missing` | the trip's `service_id` isn't in silver `calendar`, so its days aren't known | dropped | `service_id` |
| `route_missing` | the route isn't in D's snapshot | kept, `line_id` and `operator_id` null | `route_id` |
| `operator_missing` | the route is there but has no `operator_name` | kept | `operator_id` |
| `stop_missing` | the stop isn't in D's snapshot: rejected or absent | kept, `stop_lat` and `stop_lon` null | `stop_id` |

- A missing station only leaves `station_name` null. It isn't unmatched, because the visit's stop is known.
- A trip with a calendar row that doesn't run on D is just not part of D.
- A stop time rejected by silver isn't counted again: silver's own 0.1% limit covers it. Gold counts references.

**The share** = (kept unmatched visits + dropped stop times) ÷ (visits in the staged fact + dropped stop times).

Dropped stop times come from the whole feed, because nobody can tell which of them run on D. All are counted as if they did (decided). So the share never understates the problem: at most 0.1% of D can be lost or unmatched. The cost is that about 120 rejected trips fail a weekday, and about 20 fail a Saturday (~0.8M visits, 38 stops a trip), even if none of them ran on that day, while silver lets up to 0.1% of trips (about 326) through. Nothing has been rejected so far, and a failed day can be rebuilt from its zip. The alternative, dividing the dropped ones by the whole feed's stop times, fails less often but could pass a Saturday missing about 1%.

**Unusual row count** (*my call* on the numbers): compare `visits` with the median of the most recent 4 **earlier** service dates in gold `gate_result`, on the same weekday, within 56 days, not holidays. More than 20% away is `unusual`. Why 20%: two feeds' counts for the same date have differed by −8.8% to +15.1%.

- Fewer than 2 such days: `not_enough_history`. Gold starts on 2026-11-15, so the first day that can be judged is 2026-11-29, if nothing is missed.
- D itself is a holiday or an eve in the list: `holiday`, not judged. Dates after `covered_to` are treated as ordinary days.
- Only earlier dates are used, so building days in date order gives the same flag on a rerun. Days built out of order may be flagged from less history. The flag changes no other data.

Above any limit, the gate still writes its results to staging, so the reason can be read. Gold is unchanged: a first-time day stays absent, and a rebuilt day keeps its previous published rows.

## Airflow

In `gtfs_build`, five more `@task.bash` tasks in the `spark` pool, with the same retries and timeout as silver, except that `gold_gate` isn't retried: the same rows give the same answer. (A passing fault, like a lost S3 connection, then needs the task cleared by hand.)

| Task | Waits for |
|---|---|
| `gold_stage_dims` | `silver_routes`, `silver_operators`, `silver_stops` |
| `gold_stage_fact` | `gold_stage_dims`, `silver_stop_times`, `silver_trips`, `silver_calendar` |
| `gold_gate` | `gold_stage_fact` |
| `gold_publish_dims` | `gold_gate` |
| `gold_publish_fact` | `gold_publish_dims` |

- All also take the `feed_date` task's value. Nothing depends on an earlier run (`depends_on_past` stays off), so a failed day doesn't block later ones.
- `stop_times` in `_rejects` comes from `silver_stop_times`, which `gold_stage_fact` already waits for.
- The DAG can't import pyspark at parse time, so the list of steps lives in a module that doesn't, like `SOURCES`.
- The existing test that silver tasks have no downstream tasks changes.
- The gold part is expected to add 15–20 minutes. This is a guess, to be measured.

**Rebuilding one day:** trigger `gtfs_build` with that `feed_date`. A day whose silver is still there can also be rebuilt by clearing its gold tasks and everything downstream.

**After a logic bug:** trigger `gtfs_build` for each captured day from the first affected one through today, in date order.

**The first days:** every captured day since 2026-11-15 is built the same way, one run per stored zip, in date order (order only matters for the row-count flag). Bronze before 2026-11-18 has expired, so the zip is the only source. At about 50 minutes a day, eleven days take about 9 hours. Runs queue one at a time (`max_active_runs=1`), and the day's own run waits its turn. Keep one batch under a day, so two landing events can't pile up into one run, which would fail for naming two dates.

## What can go wrong

| Case | Result |
|---|---|
| Missed day | No zip, no build, no partition. Never filled in. A date with no row in `gate_result` must not be read as "no buses ran". |
| Day built late, or old day rebuilt | Only D's partitions change. Dimensions are recomputed from all snapshots, and other days match the same content as before. |
| Silver partition expired | The staging step fails without writing. Run the whole `gtfs_build` for D. |
| Gate fails | Gold unchanged. Results in staging for 7 days, and in the task log. |
| Crash while staging or in the gate | Gold unchanged. No staged pass for D, so nothing can be published. |
| Crash in `publish_dims` after a snapshot write | Snapshots may be ahead of dimensions, and for a moment `snapshot_route` may have a day that `snapshot_stop` doesn't. No new fact is visible. |
| A period check fails in `publish_dims` | A bug in the code, since the staged rows passed the gate. The snapshots of D are already in gold, the dimensions and the fact are unchanged, and D has no marker. Fix and rerun D. |
| Crash between `dim_route` and `dim_stop` | One dimension includes D and the other doesn't. No new fact for D. The next run of any day recomputes both. |
| Crash after dimensions, before the fact | New day: dimensions know D, no facts for it, no marker. Rebuilt day: the old facts stand next to the new dimensions; left joins keep every visit. |
| Crash after the fact, before the marker | Facts complete, no `gate_result` row. |
| Publishing cleared after 7 days | Refused: no staged pass. Run the whole day. |
| Gate failed on a rerun, then an old run's publish task is cleared | Refused: the rerun removed the staged pass and the gate wrote `failed`. |

**Why rerunning D repairs all of these:** every step rewrites whole partitions of D, or whole dimension tables, from inputs that don't depend on what the crash left. After a crash while publishing, D has no `gate_result` row in gold until the rerun finishes.

Rerunning D with the same code and zip gives the same rows, apart from `_loaded_at`.

## Tests (no network or AWS needed)

Against small local Delta tables, like the silver tests:

Fact
- A trip is in the fact only when its weekday flag is on and D is within its dates. Both end dates count.
- `25:30:00` on 2026-11-25 is 01:30 on 2026-11-26, with service date 2026-11-25.
- On the clock-change days 2027-03-26 (spring) and 2027-10-31 (autumn), `08:00:00` is 08:00 local time.
- `trip_start_time`, `is_first_stop` and `is_last_stop`: all stops kept; first stop rejected; middle one rejected; last one rejected; unreadable sequence.
- A built day never has more rows than silver stop times, whatever the dimensions hold.

Snapshots and dimensions
- A station is a row, in its own station, and its name is on its stops. A visit at a station is matched and gets its location. A missing station gives a null name. A missing operator gives a null name.
- A, B, A gives three rows. Null to null is not a change. Each tracked column alone makes a new version, including a small move of `lat`.
- Missed day with equal sides, and with different sides. An ID missing from a built day, then back.
- Days built in a shuffled order give the same dimensions as in date order.
- For every built day, the dimension rows valid on it equal its snapshot, also after an old day is rebuilt with other content. `is_current` still follows the newest day.

Gate
- Exactly 0.1% passes and just over fails. One test per reason, with the row kept or dropped as said. A visit with two problems counts once.
- An empty day, duplicate visits and a duplicate route each fail.
- A failed gate leaves every gold table unchanged and staging holds the reason.
- The row-count flag: too little history, normal, unusual (still published), holiday, and later dates ignored.

Publishing
- Publishing without a staged pass is refused, also after staging was redone.
- Stop after each write in turn, rerun D, and compare with an uninterrupted build.
- Building D twice gives the same rows. Building a second day leaves the first day's fact files unchanged.
- Staging older than 7 days is removed. No gold partition ever is.

Other
- `planned_visits` keeps unmatched visits and never multiplies rows.
- `dim_date`: Sunday is 0, holidays and eves, null after `covered_to`.
- The DAG has the tasks and dependencies above.

## Done when

On the VM:

1. The tests pass in the image.
2. `gtfs_build` for a real day publishes it. `visits` equals a count made separately from the zip, and five visits checked by hand match `stop_times.txt`, at least one past 24:00.
3. A second run gives the same counts and the same rows, apart from `_loaded_at`.
4. Every captured day since 2026-11-15 is in `gate_result`, and for each one the dimension rows valid on it equal its snapshot.
5. Rebuilding one older day changes no other day's fact or snapshot files (seen in the Delta log).
6. A run killed between `publish_dims` and `publish_fact` is repaired by rerunning the day.
7. Measured and written here: visits per weekday, Friday and Saturday; the size of one fact partition (an earlier 35–40 MB a day is only a guess); time of each task; time of `planned_visits` for one real day against the plain fact; time and bytes read for recomputing the dimensions; lowest free memory.

**To watch:** recomputing dimensions reads every snapshot, about 37,000 rows more each day. Reads from S3 to the VM are downloads and can cost money. If it grows too slow or too big, the answer is a cheaper way to compute the same table, not a different design.

## Not in this stage

Alerts and the dead man's switch, any real-time data (`fct_observed_stop_visit`, `fct_stop_visit_performance`), SQL access for others (Athena, Glue), non-bus modes.

## Left to the builder

- Module layout (for example `src/transit/gold.py` for the rules, steps listed in a pyspark-free module).
- How period boundaries are computed (a window over the snapshots' days is enough), as long as the rules and tests hold.
- Broadcast hints, caching and file count per fact partition, from what is measured.
- How the first-and-last-stop rule reads the JSON in `_rejects`.
- How the holiday CSV is packaged and where `covered_to` lives.
