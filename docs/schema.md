# Schema: gold layer star schema

The gold layer answers two questions per day: **which lines most often never show up**, and **which lines are late the most**. It is built daily from the Israel Ministry of Transport (MOT) GTFS feed and stored as Delta Lake (Parquet) tables, processed with PySpark.

An editable version of the diagram is in [`schema.dbml`](schema.dbml) (paste into [dbdiagram.io](https://dbdiagram.io)).

**Scope: buses only** (GTFS `route_type` 3). Trains, light rail, cable cars, shared taxis and on-demand services are excluded. The vocabulary below still describes them for completeness.

**Keys are not enforced by storage.** Delta Lake has no primary or foreign key constraints, so the `PK` / `FK` markings below document intent, and the pipeline's quality checks enforce them.

---

## 1. Vocabulary

Transit data mixes three vocabularies: GTFS terms (*agency*, *route*), Ministry of Transport terms (*makat*, *alternative*) and everyday words (*line*, *station*). This project uses **one name per concept**, defined here. All tables and docs use these names.

### What runs: operator → line → route → trip → stop visit

| Term | Definition | Example | Source in GTFS |
|---|---|---|---|
| **Operator** | A company running service under contract with the Ministry. | Kavim | `agency.txt` (GTFS calls it *agency*) |
| **Line** | A licensed transit service between two areas, in both directions and all its variants. Identified by the **line ID**: the Ministry's line license number (*makat*, מק״ט). | Line `11337`, public number 337, Modiin Illit ↔ Jerusalem | First part of `routes.route_desc` |
| **Line public number** | The number printed on the bus. **Not an identifier**: the same number is reused by unrelated lines in different regions. | "337" is both line `11337` (Kavim, Modiin Illit ↔ Jerusalem) and line `10337` (GB Tours, Bu'eine Nujeidat ↔ Haifa) | `routes.route_short_name` |
| **Route** | **One direction of one variant of a line**: a fixed, ordered list of stops. Every trip on a route visits the same stops in the same order. | Route `9690`: line 11337, direction 1, variant 0, Modiin Illit → Jerusalem | `routes.txt`, one row per route (`route_id`) |
| **Route direction** | Which way the route runs along its line: `1` and `2` are the two opposite directions, `3` means a circular route that ends where it starts. | Route `9690` is direction 1, route `9692` is direction 2 | Second part of `route_desc` |
| **Route variant** | A version of the line that differs in its stops: a short-turn, a detour through another neighbourhood, an extension at certain hours. `0` or `#` is the base version. *(The Ministry calls it "alternative".)* | Jerusalem light rail line `73001`: variant 0 runs the full line, variant 4 starts mid-line at Givat HaMivtar | Third part of `route_desc` |
| **Trip** | One run of a vehicle along a route, at a specific time, on a specific day. | The 07:30 departure of route 9690 on 2026-11-03 | `trips.txt` (`trip_id`) |
| **Stop visit** | One trip at one of its stops: the trip's planned arrival at that stop. **This is the grain of the fact table.** | Trip of 07:30, 7th stop, planned 07:52 | `stop_times.txt` |

```mermaid
flowchart LR
    OP["Operator<br/>Kavim"] --> L["Line 11337<br/>public number 337<br/>Modiin Illit - Jerusalem"]
    L --> R1["Route 9690<br/>direction 1, variant 0<br/>Modiin Illit to Jerusalem"]
    L --> R2["Route 9692<br/>direction 2, variant 0<br/>Jerusalem to Modiin Illit"]
    R1 --> T1["Trip<br/>07:30 run on 2026-11-03"]
    R1 --> T2["Trip<br/>08:00 run on 2026-11-03"]
    T1 --> V1["Stop visit<br/>stop 1 at 07:30"]
    T1 --> V2["Stop visit<br/>stop 2 at 07:33"]
    T1 --> V3["..."]
```

**How many?** Today's feed has 36 operators, about 7,800 routes and 310,000 trips (123,000 of them on a weekday). Each trip visits 38 stops on average.

**Trains are an exception.** Israel Railways routes don't follow the line ID / direction / variant scheme (`route_desc` holds a single number and there is no public number), so for trains those columns are empty and the route is the smallest unit.

### Where it stops: station → stop

| Term | Definition | Example | Source in GTFS |
|---|---|---|---|
| **Stop** | A physical point where vehicles stop and passengers board: a pole, a shelter, or a platform. **Every stop visit happens at a stop, or at a station itself (below).** | Stop `38831`: "Bar Lev school / Ben Yehuda", Kfar Saba | `stops.txt` rows with `location_type = 0` |
| **Stop ID** | Internal GTFS identifier of a stop. Stable across daily feeds. | `1` | `stops.stop_id` |
| **Stop public code** | The number printed on the stop sign, which riders type into apps. Also stable. | `38831` | `stops.stop_code` |
| **Station** | A complex that groups several stops under one name: a central bus station, a train station, a terminal. **Vehicles usually stop at the stops (platforms) inside it, but some trips list only the station itself** (54 stations, about 8,100 of 4.45M visits on 2026-12-22). Most street stops belong to no station. | Jerusalem Central Bus Station contains, among others, stop `4170` (platform 15, floor 3) | `stops.txt` rows with `location_type = 1`, linked through `parent_station` |

```mermaid
flowchart LR
    S["Station<br/>Jerusalem Central Bus Station"] --> P1["Stop 4170<br/>platform 15, floor 3"]
    S --> P2["Stop ...<br/>platform 16, floor 3"]
    S --> P3["..."]
    X["Street stop 38831<br/>Kfar Saba<br/>(no station)"]
```

Today's feed: 35,164 stops, of which 1,088 are inside one of 238 stations.

### Time

| Term | Definition |
|---|---|
| **Service date** | The operating day a trip belongs to. GTFS times count from the start of that day and can go past 24:00: a trip at `25:30:00` on service date Nov 3 actually runs at 01:30 on Nov 4. |
| **Snapshot** | All routes, or all stops, of one day's feed, kept forever. The dimensions' history is computed from the snapshots. |
| **Feed date** | The day a GTFS feed was published. Each feed covers about the next 31 service dates and nothing earlier. This pipeline builds service date *D* only from the feed of day *D*. |

### Naming rules

- `*_id`: a stable identifier (`line_id`, `route_id`, `stop_id`, `station_id`, `operator_id`, `trip_id`).
- `*_public_*`: what riders see. Useful for display, **never unique** (`line_public_number`, `stop_public_code`).
- There are no surrogate keys. A dimension version is found by its ID and a date (see SCD2 below).

---

## 2. Star schema

```mermaid
erDiagram
    dim_date ||--o{ fct_planned_stop_visit : "service_date"
    dim_route ||--o{ fct_planned_stop_visit : "route_id + date"
    dim_stop ||--o{ fct_planned_stop_visit : "stop_id + date"

    fct_planned_stop_visit {
        date service_date PK "operating day, partition"
        string trip_id PK "one run of a route"
        int stop_sequence PK "position of the stop in the trip"
        string route_id FK "with service_date"
        string stop_id FK "with service_date"
        string line_id "line license number (makat)"
        string operator_id
        double stop_lat "stop location that day"
        double stop_lon "stop location that day"
        string trip_headsign "destination shown on the bus"
        timestamp trip_start_time "planned departure from first stop"
        timestamp planned_arrival "at this stop"
        timestamp planned_departure "from this stop"
        boolean boarding_allowed
        boolean alighting_allowed
        int dist_from_trip_start_m "meters along the route"
        boolean is_first_stop
        boolean is_last_stop
        date feed_date "lineage"
        timestamp _loaded_at
    }

    dim_route {
        string route_id PK "GTFS route"
        string route_direction "1, 2, or 3 = circular"
        string route_variant "0 or # = base version"
        string line_id "line license number (makat)"
        string line_public_number "e.g. 337, not unique"
        string operator_id
        string operator_name "Egged, Dan, Kavim..."
        string mode "always bus for now"
        string origin_name
        string origin_city
        string destination_name
        string destination_city
        date valid_from PK "SCD2, first day"
        date valid_to "SCD2, last day, null = still valid"
        boolean is_current "SCD2"
    }

    dim_stop {
        string stop_id PK "GTFS stop"
        string stop_public_code "number on the sign"
        string stop_name
        string street
        string city
        double lat
        double lon
        string station_id "null for street stops"
        string station_name
        string platform
        string floor
        date valid_from PK "SCD2, first day"
        date valid_to "SCD2, last day, null = still valid"
        boolean is_current "SCD2"
    }

    dim_date {
        date date PK
        tinyint day_of_week "0 = Sunday"
        string day_name
        boolean is_weekend "Fri or Sat"
        boolean is_holiday "null = not known"
        string holiday_name
        date week_start "Sunday"
        tinyint month
        smallint year
    }
```

The diagram shows the star. Gold also keeps daily snapshots (`snapshot_route`, `snapshot_stop`) and the quality gate's results (`gate_result`, `gate_unmatched`), described below.

Planned for the real-time phase (not built yet): `fct_observed_stop_visit` (stop visits inferred from SIRI GPS data) and `fct_stop_visit_performance` (planned joined to observed, with `delay_seconds` and a `status` of on_time / late / skipped / trip_not_run).

---

## 3. Table reference

### `fct_planned_stop_visit`: what the schedule promised

**One row = one stop visit: one trip at one of its stops, on one service date.**
For example: *"On 2026-11-03, the 07:30 trip of route 9690 is planned to reach stop 12345, its 7th stop, at 07:52."*

- **Natural key:** `(service_date, trip_id, stop_sequence)`
- **Size:** about 4.7M rows on a weekday, 2.4M on Friday, 0.8M on Saturday (an older estimate, to be measured in stage 4)
- **Partitioning:** by `service_date`, so a daily rerun overwrites exactly one partition

| Column | Meaning |
|---|---|
| `service_date` | Operating day (Israel local). |
| `trip_id` | The trip. Changes with every feed, so it identifies a trip only within one service date. Kept on the fact as a *degenerate dimension*: an identifier with no dimension table of its own. |
| `stop_sequence` | Position of the stop within the trip (1, 2, 3…). Needed because a circular route can visit the same stop twice. |
| `route_id` | The route this trip runs. Joins the `dim_route` version valid on `service_date`. |
| `stop_id` | The stop. Joins the `dim_stop` version valid on `service_date`. |
| `line_id`, `operator_id` | The route's line and operator that day, so grouping needs no join. Null if the route is unmatched. |
| `stop_lat`, `stop_lon` | The stop's location that day, for matching GPS positions. Null if the stop is unmatched. |
| `trip_headsign` | Destination text on the vehicle's sign. |
| `trip_start_time` | Planned departure from the trip's first stop. **Together with `route_id`, this is how real-time data is matched to planned trips.** Null if it can't be known because of a rejected row. |
| `planned_arrival` / `planned_departure` | Planned times at this stop, converted from GTFS `HH:MM:SS` offsets (from noon minus 12 hours, Israel time) to real timestamps. **Lateness is measured against `planned_arrival`.** |
| `boarding_allowed` / `alighting_allowed` | Whether passengers may get on / off here. The last stop of a trip allows no boarding, so a bus not stopping there isn't a "skip". |
| `dist_from_trip_start_m` | Meters along the route from the first stop. Helps match GPS points to stops. |
| `is_first_stop` / `is_last_stop` | Convenience flags. Null if they can't be known because of a rejected row. |
| `feed_date` | Which daily feed produced the row. Always equal to `service_date`. |
| `_loaded_at` | When the day was staged. |

A fact joins a dimension on its ID and date. The condition below is for `dim_route`; `dim_stop` is the same with `stop_id`:

```sql
LEFT JOIN dim_route r
  ON  f.route_id = r.route_id
  AND f.service_date >= r.valid_from
  AND (r.valid_to IS NULL OR f.service_date <= r.valid_to)
```

Each fact matches at most one row per dimension. Up to 0.1% of a day's visits may match none, so use a left join. A shared function, `planned_visits`, does this (see [`stage-4-gold.md`](stage-4-gold.md)).

### `dim_route`: what runs

**One row = one version of one route** (one direction of one variant of a line). The route's line and operator are stored on the same row, so you can group by `route_id` (one direction), by `line_id` (the whole line) or by `operator_name` without extra joins.

| Column | Meaning |
|---|---|
| `route_id` | GTFS route ID. Stable across feeds. Key together with `valid_from`. |
| `route_direction` | `1` / `2` = the two directions of the line, `3` = circular. |
| `route_variant` | Which version of the line: `0` or `#` = base, other values = short-turns, detours, extensions. |
| `line_id` | Line license number (*makat*). **Group by this to analyse a line.** Empty for trains. |
| `line_public_number` | Number on the bus. Display only: not unique across the country. |
| `operator_id`, `operator_name` | Operator currently running the route. |
| `mode` | Always `bus` while the scope is buses only. Other values (`train`, `light_rail`, `cable_car`, `shared_taxi`, `on_demand`) are for later. |
| `origin_name`, `origin_city`, `destination_name`, `destination_city` | First and last stop of the route, parsed from GTFS `route_long_name`. |
| `valid_from`, `valid_to`, `is_current` | First and last built day of this version, both inclusive. `valid_to` is null and `is_current` true while the version is in the newest built day. Recomputed from all snapshots on every run. |

### `dim_stop`: where vehicles stop

**One row = one version of one stop.** Stations are rows too, because some trips stop at the station itself. A stop inside a station carries the station's ID and name, and a station carries its own, so `stop_id = station_id` marks a station. Many stations have no visits of their own: to count stops served, count them in the fact.

| Column | Meaning |
|---|---|
| `stop_id` | GTFS stop ID. Stable across feeds. Key together with `valid_from`. |
| `stop_public_code` | Number on the stop sign. |
| `stop_name` | Usually "street / cross-street". |
| `street`, `city` | Parsed from GTFS `stop_desc`. |
| `lat`, `lon` | Location. Used later to check whether a GPS trace passed the stop. |
| `station_id`, `station_name` | The station this stop is part of. A station's own ID and name for a station. Empty for street stops. |
| `platform`, `floor` | Position inside the station, parsed from `stop_desc`. |
| `valid_from`, `valid_to`, `is_current` | First and last built day of this version, both inclusive. `valid_to` is null and `is_current` true while the version is in the newest built day. Recomputed from all snapshots on every run. |

### `dim_date`: calendar context

**One row = one calendar day.** Holds `day_of_week` (0 = Sunday), `is_weekend` (Friday/Saturday), `is_holiday` and `holiday_name`, `week_start`, `month` and `year`, so queries like "Sundays only" or "excluding holidays" need no date arithmetic. `is_holiday` includes holiday eves, and is null for dates the holiday list doesn't cover yet.

### `snapshot_route`, `snapshot_stop`: each day's routes and stops

**One row = one route (or stop) in one day's feed**, partitioned by `feed_date`, kept forever. Columns: the dimension's columns without `valid_from`, `valid_to` and `is_current`, plus `feed_date` and `_loaded_at`. The dimensions are computed from these tables.

### `gate_result`, `gate_unmatched`: how each day was checked

Partitioned by `service_date`. `gate_result` has one row per completely published day: counts, unmatched visits by reason, and whether the row count was unusual for the weekday. **A date with no row isn't (completely) published, which doesn't mean no buses ran.** `gate_unmatched` has one row per reason and missing ID, with the number of visits. Columns are in [`stage-4-gold.md`](stage-4-gold.md).

---

## 4. Design decisions

- **Star, not a normalized store.** Analysts query one fact table and a few small dimensions with simple joins. Column storage (Parquet) compresses the repeated values, which makes the denormalized fact affordable.
- **Line attributes live on `dim_route` (no `dim_line`).** A separate line table would turn the star into a snowflake for only three columns. Grouping by `line_id` gives the line-level view.
- **Stations are rows of `dim_stop`, and also attributes of their stops.** The feed has visits at stations themselves, so without the rows those visits would have no name or location. Each station is in its own station, so grouping by `station_id` covers its platforms and itself.
- **Planned facts hold only the plan.** Real-time observations go into a separate fact table instead of updating planned rows. A day is only ever rewritten whole, by rebuilding it from its own zip, and a rerun with the same code gives the same rows.
- **SCD type 2 dimensions.** When a route changes operator or a stop moves, the old version is closed (`valid_to`) and a new one added (51 stops moved within 25 days). A fact joins by ID and date to the version valid on its service date, so past days are analysed as they really were.
- **No surrogate keys.** The dimensions are recomputed from daily snapshots, so days can be built in any order and no fact is rewritten when periods change. The price is a date-range join.
- **Slightly wide fact.** Line, operator and stop location are on the fact, for grouping and GPS matching without a join.
- **Partition by `service_date`.** Each daily run writes exactly one partition, and queries filtered by date read only what they need.

## Appendix: mapping to the raw GTFS fields

| Gold column | GTFS source |
|---|---|
| `operator_id`, `operator_name` | `agency.agency_id`, `agency.agency_name` |
| `line_id`, `route_direction`, `route_variant` | `routes.route_desc` split on `-` (e.g. `11337-1-0`) |
| `line_public_number` | `routes.route_short_name` |
| `origin_*`, `destination_*` | `routes.route_long_name` (`origin-city<->destination-city-<dir><variant>`) |
| `mode` | `routes.route_type`: 3 bus (the only one loaded), 2 train, 0 light rail, 5 Carmelit / cable car, 8 shared taxi, 715 on-demand |
| `stop_public_code` | `stops.stop_code` |
| `street`, `city`, `platform`, `floor` | `stops.stop_desc` (`רחוב: … עיר: … רציף: … קומה: …`) |
| `station_id`, `station_name` | `stops.parent_station`, and `stop_name` of that station's own row. For a station (`location_type = 1`), its own `stop_id` and `stop_name` |
| `lat`, `lon` (`stop_lat`, `stop_lon` on the fact) | `stops.stop_lat`, `stops.stop_lon` |
| `boarding_allowed` / `alighting_allowed` | `stop_times.pickup_type = 0` / `stop_times.drop_off_type = 0` |
| `dist_from_trip_start_m` | `stop_times.shape_dist_traveled` |
