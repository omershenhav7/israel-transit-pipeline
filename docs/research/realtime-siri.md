# Research: real-time bus positions (SIRI)

*December 2026. Research only: nothing here is built yet.*

The project's goal is to find the bus lines that most often never show up and those that are late the most. The GTFS history (stages 1–4) says what was **planned**. This note covers where to get what **actually happened**, what that data looks like, and how complete it is.

## Summary

- Israel has **no GTFS-Realtime feed**. Real-time data comes only from the Ministry of Transport's **SIRI-SM** service.
- Hasadna's Open Bus project ("Stride") polls that service every minute and keeps **every answer, since January 2022, in a public S3 bucket**. No key is needed.
- One weekday checked (Thursday 2026-12-17): **96.3% of planned bus rides appear** in the real-time data. **86%** of those are tracked from the first stop until within 2 stops of the end.
- Real-time rides can be matched to planned ones on **`route_id` + planned departure time**. Gold already keeps `trip_start_time` for this. The trip number in the feed can't be used.
- **Recommendation:** build stage 5 on Stride's S3 files as a daily batch. Apply for our own Ministry access in parallel, so we don't depend on volunteers long term.

## Where the data can come from

| Source | What it is | Access | Fit for us |
|---|---|---|---|
| **Ministry SIRI-SM** | The official real-time service. SOAP/XML, SIRI 2.8, Stop Monitoring. Endpoint `http://siri.motrealtime.co.il:8081/Siri/SiriServices` | Sign the "SIRI SM" form and email it to `ptsupport@mot.gov.il`. The reply gives a user code tied to **one fixed server IP** (changing the IP means emailing again). | Live only. A minute not fetched is lost, so this would need an always-on poller, not a daily batch. The terms of use (storing and sharing) are not checked yet: gov.il refused automated reads. |
| **Stride raw files on S3** | The Ministry's full answer, saved once a minute as brotli-compressed JSON | Public: `openbus-stride-public` bucket (eu-west-1), at `stride-siri-requester/YYYY/MM/DD/HH/MM.br` (UTC) | **Best fit.** A daily job can download yesterday's 1,440 files. Uploaded about a minute after their time, with history since 2022-01-01, so we can backfill. Run by volunteers. |
| **Stride REST API** | `open-bus-stride-api.hasadna.org.il`: `siri_vehicle_locations`, `siri_rides`, `siri_ride_stops`, already matched to GTFS | Public, paginated | Good for exploring and for checking our own matching. Too slow for bulk, and about 12 minutes behind. |
| **GTFS-Realtime** | None, from the Ministry or Stride. An Organic Maps issue from September 2026 reached the same conclusion. | | |

The same bucket also keeps the Ministry's daily GTFS zips under `gtfs_archive/YYYY/MM/DD/`, which could fill days our own landing missed.

## What the data looks like

Each minute file is one JSON document: `Siri → ServiceDelivery → StopMonitoringDelivery[0] → MonitoredStopVisit[]`. It has one entry per bus currently on a trip. The 14:00 file of 2026-12-20 had about 9,250 entries: 8,018 buses, 3,256 lines and 32 operators. It is about 230 KB compressed (about 4.5 MB as JSON), so a day is about 330 MB compressed.

One entry:

```json
{
  "RecordedAtTime": "2026-12-20T13:59:11+02:00",
  "MonitoredVehicleJourney": {
    "LineRef": "5977",
    "FramedVehicleJourneyRef": {"DataFrameRef": "2026-12-20", "DatedVehicleJourneyRef": "58920514"},
    "OperatorRef": "4",
    "OriginAimedDepartureTime": "2026-12-20T13:55:00+02:00",
    "VehicleLocation": {"Longitude": "35.20222", "Latitude": "31.787683"},
    "Bearing": "270",
    "Velocity": "0",
    "VehicleRef": "14943602",
    "MonitoredCall": {"StopPointRef": "1678", "Order": "2", "DistanceFromStop": "389"}
  }
}
```

| Field | Meaning | In our model |
|---|---|---|
| `LineRef` | GTFS route (one direction of one variant) | `route_id` |
| `OriginAimedDepartureTime` | Planned departure from the first stop | `trip_start_time` |
| `DataFrameRef` | Service date | `service_date` |
| `DatedVehicleJourneyRef` | Trip number. `"0"` in about 15% of entries, and matches the GTFS `trip_id` number in only about 10% of rides. **Don't use it to match.** | |
| `VehicleRef` | The bus: licence plate or the operator's internal number, depending on the operator, and it can change without notice | |
| `RecordedAtTime` | When the GPS position was taken. **Not** the file's time: an entry can be up to an hour old (median 35 s, 90th percentile 33 minutes). | |
| `VehicleLocation`, `Bearing`, `Velocity` | Position (WGS84), heading in degrees, speed in km/h | |
| `MonitoredCall` | The next stop: its code, its order on the trip (follows GTFS `stop_sequence`) and the distance to it in metres | |

Things a stage-5 design must handle:

- **Everything is a string**, and times are in Israel time (`+02:00` or `+03:00`).
- **Repeats:** a bus repeats in every file until it sends a new position. Keep one row per `(VehicleRef, RecordedAtTime)`.
- **No arrival times:** there is no actual or expected arrival field. Arrival at a stop has to be inferred, for example when `DistanceFromStop` gets close to 0 or `Order` moves to the next stop.

## Completeness check: Thursday 2026-12-17

**Method.**
- **Plan:** the GTFS feed published that day (Stride's copy of the Ministry zip), with the same rules as gold: buses only (`route_type` 3), calendar runs that day, start time is the departure from the lowest `stop_sequence`.
- **Real time:** all real-time files from 2026-12-16 22:00 to 2026-12-18 02:00 UTC, keeping entries whose planned departure falls on the 17th.
- **Matching:** a planned ride counts as found when an entry has the same `route_id` and planned departure time.
- The scripts are in [`scripts/research/siri/`](../../scripts/research/siri/README.md).

### Planned rides found

| | Rides | Share of planned |
|---|---|---|
| Planned | 119,234 | |
| Found in real-time data | 114,864 | **96.3%** |
| Not found | 4,370 | 3.7% |

### Real-time rides not in the plan

- There are 23,508 of these. 86% of them are 1–2 stray position reports.
- About 2,700 have 10 or more positions. They are probably unplanned extra rides, or rides whose start time doesn't match the plan.

### How well found rides are tracked

| Check | Rides | Share of found |
|---|---|---|
| Seen at the first or second stop | 113,651 | 99% |
| Seen until within 2 stops of the last | 98,729 | 86% |
| Seen until within 3 stops of the last | 106,015 | 92% |
| No gap over 10 minutes between positions | 107,857 | 94% |
| All of: start, within 3 stops of the end, no 10-minute gap | 99,264 | 86% (83% of planned) |

- A new position arrives about every 60 seconds (90th percentile 88 s). The median ride is seen across 94% of its stops.
- Positions usually start about 5 minutes before the planned departure, while the bus waits at the first stop.
- Rides usually drop out of the feed 1–2 stops before the end, so "reached the last stop" can't simply be read off the data.

### By planned departure hour

| Hour | Planned | Found | First stop to within 2 of the end |
|---|---|---|---|
| 00 | 803 | 95.9% | 74.3% |
| 01 | 143 | 94.4% | 67.1% |
| 02 | 41 | 97.6% | 68.3% |
| 03 | 18 | 100.0% | 94.4% |
| 04 | 186 | 100.0% | 88.7% |
| 05 | 3,118 | 99.6% | 84.3% |
| 06 | 6,990 | 99.0% | 85.8% |
| 07 | 8,398 | 98.1% | 84.5% |
| 08 | 7,320 | 97.9% | 83.9% |
| 09 | 6,807 | 98.6% | 84.4% |
| 10 | 6,531 | 98.5% | 87.5% |
| 11 | 6,475 | 98.7% | 85.5% |
| 12 | 6,875 | 98.3% | 86.1% |
| 13 | 7,261 | 97.1% | 83.4% |
| 14 | 7,419 | 96.0% | 84.7% |
| 15 | 7,448 | 95.3% | 81.2% |
| 16 | 7,280 | 94.1% | 81.3% |
| 17 | 6,891 | 93.6% | 80.6% |
| 18 | 6,629 | 93.7% | 79.6% |
| 19 | 6,031 | 93.3% | 78.2% |
| 20 | 5,321 | 94.1% | 78.8% |
| 21 | 4,751 | 93.9% | 73.1% |
| 22 | 3,833 | 94.3% | 73.6% |
| 23 | 2,665 | 94.1% | 64.5% |

Rides are found best in the morning (98–99%) and worst from 16:00 on (93–94%). Tracking to the end gets weaker late at night.

### Gaps in Stride's files

12 of the 1,680 minute files don't exist, about one every two hours. Each costs one minute of positions, not a whole ride.

## Caveats

- **One weekday only.** Fridays, Saturdays and holidays still need checking.
- **Not compared with our own gold table.** The plan was rebuilt from the raw feed with gold's rules.
- **A missing ride isn't yet explained.** The 3.7% not found could be buses that didn't run or buses that ran without reporting. Telling these apart decides whether "never showed up" can be trusted.
- **Lateness isn't measured yet.**

## Next steps

1. Break the 4,370 missing rides down by operator and line, and look at the 2,700 extra rides with 10 or more positions.
2. Repeat the check on a Friday, a Saturday night and a holiday.
3. Apply for Ministry SIRI access (the owner signs the form; the Oracle VM's IP).
4. Design stage 5:
   - Landing: the raw minute files, kept forever.
   - Bronze and silver: deduplicated positions.
   - Gold: an actual-ride fact matched to `fct_planned_stop_visit` on `route_id` + `trip_start_time`.

## Sources

- [gov.il: real-time information (SIRI)](https://www.gov.il/he/pages/real_time_information_siri) and its [SIRI-SM FAQ](https://www.gov.il/BlobFolder/generalpage/real_time_information_siri/he/siri-faq_1.pdf)
- [Open Bus: SIRI data documentation](https://github.com/hasadna/open-bus/wiki/Bus-Real-Time-(SIRI)-Data-Documentation)
- [Stride pipelines and S3 layout](https://github.com/hasadna/open-bus-pipelines/blob/main/STRIDE.md) and [data model](https://github.com/hasadna/open-bus-stride-db/blob/main/DATA_MODEL.md)
- [Stride API](https://github.com/hasadna/open-bus-stride-api)
- [Organic Maps issue #170](https://github.com/organicmaps/gtfs-osm-matcher/issues/170)
- [curlbus](https://github.com/elad661/curlbus)
