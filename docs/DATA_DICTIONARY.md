# Data Dictionary

Both sources are cleaned into one shared schema (Table 1), which is what the dashboard shows. Each table ends with a few example rows taken from the real outputs; times are in UTC.

Tables 2 and 3 list the raw fields it is built from, Table 4 describes the signal gaps found in the historical data, Table 5 the shutdown spots learned from them, Tables 6 and 7 the vessels crossing the harbor's entrance gates, Tables 8 and 9 the ship lanes and the off-route reports flagged against them, Table 10 how long ships stay in port, and Table 11 the tide predictions the forecast uses.

**Follow one ship:** the container ship MSC JERSEY, arriving on 2024-08-20, appears in several examples: its reports (Table 1), its gate crossings (Table 6), the hourly count it adds to (Table 7), and its port stay (Table 10).

## Sources

- **Historical:** NOAA and BOEM MarineCadastre AIS vessel traffic data ([overview](https://hub.marinecadastre.gov/pages/vesseltraffic), [documentation](https://github.com/ocm-marinecadastre/ais-vessel-traffic)). Daily files used here: [2023](https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2023/) and [2024](https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2024/) (2024 only from July 1; earlier 2024 days are listed but do not download).
- **Live:** [AISStream.io](https://aisstream.io/), a free WebSocket feed of AIS messages ([documentation](https://aisstream.io/documentation)).
- **Tides:** [NOAA CO-OPS](https://tidesandcurrents.noaa.gov/stationhome.html?id=8531680) tide predictions for Sandy Hook, NJ (station 8531680), at the sea entrance ([API](https://api.tidesandcurrents.noaa.gov/api/prod/)).

## Table 1. Cleaned position reports (shown on the dashboard)

One row per position report inside the harbor box (latitude 40.40 to 40.95, longitude -74.30 to -73.70). Historical days are stored by date in `data/clean/`. Live reports go to `data/serving/positions/` for the dashboard (last 2 days) and to `data/live/history/` (one file per day, compacted every hour by the stream job). Replayed historical days go through the same stream into `data/serving/replay/positions/` (cleared at the start of each replay run). Historical data also has duplicate reports and isolated position spikes (implied speed over 50 knots to both neighbouring reports) removed; the live stream skips those two steps because they need each vessel's earlier reports, and the hourly compaction applies them to live history.

| Column        | Type      | Description                                                                                                                                                                  | From NOAA (Table 2) | From AISStream (Table 3)  |
| :------------ | :-------- | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :------------------ | :------------------------ |
| `ts`          | timestamp | Time of the report, stored in UTC. The dashboard shows it in New York time.                                                                                                  | `BaseDateTime`      | `MetaData.time_utc`       |
| `mmsi`        | integer   | Vessel's 9-digit radio ID. Only ship MMSIs are kept (first digit 2-7); base stations, aids to navigation, and search-and-rescue units are dropped.                           | `MMSI`              | `MetaData.MMSI`           |
| `name`        | text      | Vessel name, trimmed; empty when the vessel sent none (shown as "(no name)"). Live reports saved before this column was added (early Nov 2026) have none.                                            | `VesselName`        | `MetaData.ShipName`       |
| `lat`         | decimal   | Latitude in decimal degrees.                                                                                                                                                 | `LAT`               | `Latitude`                |
| `lon`         | decimal   | Longitude in decimal degrees (negative = west).                                                                                                                              | `LON`               | `Longitude`               |
| `sog`         | decimal   | Speed over ground, in knots. Empty when the vessel sent "not available" (102.3).                                                                                             | `SOG`               | `Sog`                     |
| `cog`         | decimal   | Course over ground (direction of travel), in degrees from true north. Empty when not available (360).                                                                         | `COG`               | `Cog`                     |
| `heading`     | integer   | Direction the bow points, in degrees from true north. Empty when not available (511).                                                                                        | `Heading`           | `TrueHeading`             |
| `vessel_type` | integer   | AIS ship type code (see Table 2). Live: taken from the vessel's latest static data message, so it is empty until one has been received since the live feed started.          | `VesselType`        | `Type` or `ReportB.ShipType` |
| `status`      | integer   | Navigational status code, e.g. 0 under way using engine, 1 at anchor, 5 moored. Empty for Class B transmitters, which do not send it.                                        | `Status`            | `NavigationalStatus`      |
| `date`        | date      | UTC date of `ts`; the Parquet files are partitioned by it.                                                                                                                   |                     |                           |

**Example:** MSC JERSEY heading into the harbor about a minute apart; it crosses the sea entrance gate between the first and second rows.

| `ts` | `mmsi` | `name` | `lat` | `lon` | `sog` | `cog` | `heading` | `vessel_type` | `status` | `date` |
| :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- |
| 2024-08-20 05:45:49 | 255805956 | MSC JERSEY | 40.5093 | -73.9681 | 12.9 | 297.0 | 297 | 70 | 0 | 2024-08-20 |
| 2024-08-20 05:46:58 | 255805956 | MSC JERSEY | 40.5112 | -73.9730 | 12.8 | 297.5 | 297 | 70 | 0 | 2024-08-20 |
| 2024-08-20 05:48:07 | 255805956 | MSC JERSEY | 40.5131 | -73.9779 | 13.0 | 296.6 | 297 | 70 | 0 | 2024-08-20 |

## Table 2. Historical AIS data (NOAA MarineCadastre, 2023 and 2024 daily files)

One CSV per day covering all US waters, one row per vessel position report. The archive keeps about one report per vessel per minute. Example: 2024-07-01 has 8,999,649 rows from 22,651 vessels. The 2023 files have the same columns. The archive has feed outages, minutes when almost no reports were recorded: 8,197 of the 600,480 minutes in the 417 sampled days (1.4%), the longest almost 11 hours (from 2024-09-28 01:02 UTC), and a short one just after 06:00 UTC on 166 of the days.

| Column             | Type      | Description                                                                                                                                           |
| :----------------- | :-------- | :---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `MMSI`             | integer   | Maritime Mobile Service Identity, the vessel's 9-digit radio ID. Main vessel key.                                                                     |
| `BaseDateTime`     | timestamp | Time of the report, in UTC (`YYYY-MM-DDTHH:MM:SS`).                                                                                                   |
| `LAT`              | decimal   | Latitude in decimal degrees.                                                                                                                          |
| `LON`              | decimal   | Longitude in decimal degrees (negative = west).                                                                                                       |
| `SOG`              | decimal   | Speed over ground, in knots. `102.3` means not available.                                                                                             |
| `COG`              | decimal   | Course over ground (direction of travel), in degrees from true north. `360` means not available.                                                      |
| `Heading`          | decimal   | True heading (direction the bow points), in degrees. `511` means not available.                                                                       |
| `VesselName`       | text      | Name broadcast by the vessel.                                                                                                                         |
| `IMO`              | text      | International Maritime Organization number, a permanent hull ID (e.g. `IMO9190705`). Often missing or `IMO0000000` for small craft.                   |
| `CallSign`         | text      | Radio call sign.                                                                                                                                      |
| `VesselType`       | integer   | AIS ship type code, e.g. 30 fishing, 31-32 towing, 37 pleasure craft, 52 tug, 60-69 passenger, 70-79 cargo, 80-89 tanker ([full code table](https://coast.noaa.gov/data/marinecadastre/ais/VesselTypeCodes2018.pdf)). Broadcast by the vessel itself, so it can be missing or wrong. |
| `Status`           | integer   | Navigational status code, e.g. 0 under way using engine, 1 at anchor, 5 moored, 15 not defined. Empty for Class B transmitters, which do not send it. |
| `Length`           | integer   | Vessel length, in metres.                                                                                                                             |
| `Width`            | integer   | Vessel width (beam), in metres.                                                                                                                       |
| `Draft`            | decimal   | Draft (depth below the waterline), in metres. Mostly empty for Class B.                                                                               |
| `Cargo`            | integer   | Cargo type code from the vessel's static data. Mostly empty for Class B.                                                                              |
| `TransceiverClass` | text      | AIS equipment class: `A` (large commercial vessels, required by law) or `B` (smaller vessels, fewer fields, less frequent reports).                   |

**Example:** rows from `AIS_2024_07_01.csv` for the container ship CMA CGM SURABAYA entering the harbor. The static fields (IMO number to transceiver class) repeat on every row.

| `MMSI` | `BaseDateTime` | `LAT` | `LON` | `SOG` | `COG` | `Heading` | `VesselName` | `IMO` | `CallSign` | `VesselType` | `Status` | `Length` | `Width` | `Draft` | `Cargo` | `TransceiverClass` |
| :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- |
| 256170000 | 2024-07-01T07:29:43 | 40.5073 | -73.9613 | 13.8 | 294.9 | 298 | CMA CGM SURABAYA | IMO9412830 | 9HA5723 | 70 | 0 | 172 | 27 | 7.5 | 70 | A |
| 256170000 | 2024-07-01T07:30:54 | 40.5092 | -73.9668 | 13.8 | 294.8 | 297 | CMA CGM SURABAYA | IMO9412830 | 9HA5723 | 70 | 0 | 172 | 27 | 7.5 | 70 | A |
| 256170000 | 2024-07-01T07:32:03 | 40.5110 | -73.9720 | 13.7 | 295.3 | 297 | CMA CGM SURABAYA | IMO9412830 | 9HA5723 | 70 | 0 | 172 | 27 | 7.5 | 70 | A |

## Table 3. Live AIS feed (AISStream.io WebSocket)

Each message is a JSON object with a `MessageType`, a `MetaData` block, and a `Message` block holding the decoded AIS fields. Position reports and static data (vessel type, size) arrive as separate message types. The last column shows the matching NOAA column.

| Field                                     | Message type       | Description                                                                                                                            | NOAA column                     |
| :---------------------------------------- | :----------------- | :------------------------------------------------------------------------------------------------------------------------------------- | :------------------------------ |
| `MessageType`                             | all                | Kind of message: `PositionReport` (Class A), `StandardClassBPositionReport`, `ShipStaticData` (Class A), `StaticDataReport` (Class B). |                                 |
| `MetaData.MMSI`                           | all                | Vessel's 9-digit radio ID. Also given as `UserID` inside `Message`.                                                                    | `MMSI`                          |
| `MetaData.time_utc`                       | all                | Message time stamped by AISStream, in UTC, to the nanosecond.                                                                          | `BaseDateTime`                  |
| `MetaData.latitude`, `MetaData.longitude` | all                | Vessel position in decimal degrees, rounded to 5 places. The exact values are in `Message` as `Latitude` and `Longitude`.              | `LAT`, `LON`                    |
| `MetaData.ShipName`                       | all                | Vessel name, if known (can be empty or padded with spaces).                                                                            | `VesselName`                    |
| `Sog`                                     | position reports   | Speed over ground, in knots.                                                                                                           | `SOG`                           |
| `Cog`                                     | position reports   | Course over ground, in degrees from true north.                                                                                        | `COG`                           |
| `TrueHeading`                             | position reports   | Direction the bow points, in degrees. `511` means not available.                                                                       | `Heading`                       |
| `NavigationalStatus`                      | `PositionReport`   | Navigational status code (same codes as NOAA). Not sent by Class B.                                                                    | `Status`                        |
| `RateOfTurn`                              | `PositionReport`   | Rate of turn as an encoded AIS value (0 = not turning).                                                                                |                                 |
| `Timestamp`                               | position reports   | Second of the minute (0-59) when the position was fixed; `60` means not available.                                                     |                                 |
| `PositionAccuracy`                        | position reports   | `true` if the position fix is accurate to within 10 m.                                                                                 |                                 |
| `Type`                                    | `ShipStaticData`   | AIS ship type code (same codes as NOAA).                                                                                               | `VesselType`                    |
| `ImoNumber`, `CallSign`, `Name`           | `ShipStaticData`   | IMO number (0 if none), call sign, and vessel name.                                                                                    | `IMO`, `CallSign`, `VesselName` |
| `Dimension.A`, `.B`, `.C`, `.D`           | `ShipStaticData`   | Distance in metres from the GPS antenna to bow, stern, port, and starboard. Length = A + B, width = C + D.                             | `Length`, `Width`               |
| `MaximumStaticDraught`                    | `ShipStaticData`   | Draft as reported by the vessel (0 = not available).                                                                                   | `Draft`                         |
| `Destination`, `Eta`                      | `ShipStaticData`   | Destination typed in by the crew, and estimated arrival time (month, day, hour, minute).                                               |                                 |
| `ReportA.Name` / `ReportB.ShipType`       | `StaticDataReport` | Class B static data sent in two parts: name, then ship type and call sign.                                                             | `VesselName`, `VesselType`      |

Other fields in the messages (`RepeatIndicator`, `Raim`, `CommunicationState`, `Spare`, and similar) are radio-protocol details and are not used.

**Example:** three messages from the live feed on 2026-11-19 (a Class A position, a Class B position, and Class A static data), flattened to the fields above (time shortened to milliseconds, empty where the message type has no such field). Static data messages carry no speed or course; the producer joins their vessel type to that vessel's later position reports.

| `MessageType` | `MetaData.MMSI` | `MetaData.time_utc` | `MetaData.ShipName` | `MetaData.latitude` | `MetaData.longitude` | `Sog` | `Cog` | `TrueHeading` | `NavigationalStatus` | `Type` |
| :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- |
| PositionReport | 366744020 | 2026-11-19 22:17:18.959 | MARY ALICE | 40.65412 | -74.14643 | 5.8 | 33.3 | 29 | 12 |  |
| StandardClassBPositionReport | 338367869 | 2026-11-19 22:17:20.160 | FISH & CHIPS | 40.69544 | -74.00064 | 0.2 | 360 | 511 |  |  |
| ShipStaticData | 257370000 | 2026-11-19 22:17:50.933 | BOW HERCULES | 40.48119 | -73.67085 |  |  |  |  | 89 |

## Table 4. Signal gaps (`make gaps`, stored in `data/gaps/`)

One row per gap: a Class A vessel that was reporting regularly went silent longer than its threshold (see the signal-gap definition in the project plan). Built from the cleaned historical data (Table 1). No gap is raised if a feed outage (a minute with under 25% of the day's median reports, or none) starts before the threshold passes.

| Column        | Type      | Description                                                                                                       |
| :------------ | :-------- | :---------------------------------------------------------------------------------------------------------------- |
| `mmsi`, `name`, `vessel_type`, `status` | | The vessel, as in Table 1. `status` is the status it declared in its last report.                   |
| `state`       | text      | `moving` (1 knot or more in the last report) or `stopped` (slower, or no speed; includes anchored and moored).    |
| `last_ts`     | timestamp | Time of the last report before the silence (UTC).                                                                 |
| `lat`, `lon`, `sog` | decimal | Position and speed in that last report.                                                                    |
| `threshold_s` | decimal   | Silence allowed, in seconds: the larger of the state minimum and 8 times the vessel's median recent interval.      |
| `alert_ts`    | timestamp | `last_ts` plus the threshold: when the gap is raised.                                                             |
| `resumed_ts`  | timestamp | Time of the next report; empty if the vessel was not seen again before the data ends (the end of a block of consecutive days). |
| `gap_s`       | decimal   | Length of the silence in seconds; empty when `resumed_ts` is empty. Can include a few feed outage minutes.        |
| `moved_km`    | decimal   | Distance from the last position to the position at `resumed_ts`, in km; empty when `resumed_ts` is empty.         |
| `known_spot`  | boolean   | True if the gap started in a shutdown spot (Table 5), where going silent is routine.                              |
| `date`        | date      | UTC date of `last_ts`; the Parquet files are partitioned by it.                                                   |

**Example:** a moving vessel (10-minute minimum), a stopped one (30 minutes) that went silent at a shutdown spot (Table 5), and one never seen again before its block of days ended.

| `mmsi` | `name` | `vessel_type` | `status` | `state` | `last_ts` | `lat` | `lon` | `sog` | `threshold_s` | `alert_ts` | `resumed_ts` | `gap_s` | `moved_km` | `known_spot` | `date` |
| :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- |
| 366999444 | MORITZ | 60 | 0 | moving | 2024-08-20 18:36:13 | 40.6751 | -74.0600 | 5.2 | 600 | 2024-08-20 18:46:13 | 2024-08-21 10:43:21 | 58028 | 1.37 | false | 2024-08-20 |
| 303197000 | NRC GUARDIAN | 54 | 0 | stopped | 2024-08-20 16:23:48 | 40.6465 | -74.1194 | 0.0 | 1800 | 2024-08-20 16:53:48 | 2024-08-22 09:59:11 | 149723 | 0.00 | true | 2024-08-20 |
| 369990251 | CG29251 | 51 | 15 | stopped | 2024-08-19 15:37:26 | 40.8128 | -73.7654 | 0.0 | 1800 | 2024-08-19 16:07:26 |  |  |  | true | 2024-08-19 |

The streaming job finds the same gaps as they happen and writes them as events to `data/serving/gap_events/` (replay: `data/serving/replay/gap_events/`), with the columns above except `known_spot`. A vessel that stays silent gets a row with an empty `resumed_ts` when its alert time passes, and a second row with `resumed_ts` filled when it reports again; the latest row per `mmsi` and `last_ts` is current. The feed-outage rule and the shutdown-spot label are applied when the events are read, from the reports per minute the stream writes to `minute_counts/` next to them (`minute`, the minute's start in UTC; `reports`; minutes without reports are absent).

## Table 5. Shutdown spots (`make gaps`, stored in `data/models/shutdown_spots.parquet`)

One row per grid cell (0.002° on a side, about 220 m north-south by 170 m east-west) where at least 2 vessels had a signal gap of an hour or more that ended within 200 m of where it started: berths and docks where vessels routinely switch AIS off. Learned from the gaps in Table 4 and drawn as gray rings on the dashboard maps.

| Column             | Type    | Description                                                        |
| :----------------- | :------ | :----------------------------------------------------------------- |
| `lat`, `lon`       | decimal | Center of the grid cell.                                           |
| `vessels`          | integer | Distinct vessels that went silent there.                           |
| `silences`         | integer | Number of such gaps.                                               |
| `median_silence_h` | decimal | Median length of those gaps, in hours.                             |

**Example:** the three spots with the most vessels, neighbouring cells by the Brooklyn Navy Yard.

| `lat` | `lon` | `vessels` | `silences` | `median_silence_h` |
| :-- | :-- | :-- | :-- | :-- |
| 40.702 | -73.974 | 42 | 346 | 8.0 |
| 40.704 | -73.976 | 39 | 9199 | 7.5 |
| 40.702 | -73.976 | 38 | 1108 | 9.5 |

## Table 6. Gate crossings (`make gates`, stored in `data/crossings/`)

One row per crossing: two consecutive reports of a vessel, at most 30 minutes apart, whose straight track crosses a gate, a line across a harbor entrance drawn on the dashboard maps (`gates` in `config.yaml`). Built from the cleaned historical data (Table 1).

| Column                                      | Type      | Description                                                                 |
| :------------------------------------------ | :-------- | :-------------------------------------------------------------------------- |
| `mmsi`, `name`, `vessel_type`, `lat`, `lon` |           | The vessel and its position just after crossing, as in Table 1.             |
| `gate`                                      | text      | `sea_entrance`, `narrows`, `east_river`, or `hudson`.                       |
| `direction`                                 | text      | `in` (toward the harbor) or `out`.                                          |
| `ts`                                        | timestamp | Time of the report just after the crossing (UTC).                           |
| `date`                                      | date      | UTC date of `ts`; the Parquet files are partitioned by it.                  |

**Example:** MSC JERSEY's two inbound crossings (first the sea entrance, then the Narrows 37 minutes later), and a pilot boat leaving through the sea entrance that afternoon.

| `mmsi` | `name` | `vessel_type` | `gate` | `direction` | `ts` | `lat` | `lon` | `date` |
| :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- |
| 255805956 | MSC JERSEY | 70 | sea_entrance | in | 2024-08-20 05:46:58 | 40.5112 | -73.9730 | 2024-08-20 |
| 255805956 | MSC JERSEY | 70 | narrows | in | 2024-08-20 06:23:33 | 40.6078 | -74.0447 | 2024-08-20 |
| 367448070 | PILOT YANKEE | 50 | sea_entrance | out | 2024-08-20 13:06:22 | 40.5238 | -73.9579 | 2024-08-20 |

## Table 7. Crossings per hour (`make gates`, stored in `data/crossings_hourly.parquet`)

The forecast target table: one row per UTC hour, gate, direction, and vessel group for every day in the history, including hours with no crossings. The forecast target is `sea_entrance`, `in`, groups `cargo` and `tanker`.

| Column      | Type      | Description                                                                                                       |
| :---------- | :-------- | :---------------------------------------------------------------------------------------------------------------- |
| `hour`      | timestamp | Start of the hour (UTC).                                                                                          |
| `gate`      | text      | Gate name (Table 6).                                                                                              |
| `direction` | text      | `in` or `out`.                                                                                                    |
| `group`     | text      | Vessel group from the AIS type (`vessel_groups` in `config.yaml`): `cargo`, `tanker`, `passenger`, `tug_tow`, `pleasure_sail`, or `other` (any other code, or none). |
| `crossings` | integer   | Crossings in that hour.                                                                                           |
| `outage_minutes` | integer | Minutes in that hour when the whole feed was down (under 25% of the day's median reports per minute, or none; the signal-gap outage rule). The forecast treats an hour with 10 or more as missing. |

**Example:** the forecast target's rows for the morning MSC JERSEY arrived (its crossing is the one cargo crossing at 05:00), with no tankers in that hour, and an hour with a 25-minute feed outage on another day.

| `hour` | `gate` | `direction` | `group` | `crossings` | `outage_minutes` |
| :-- | :-- | :-- | :-- | :-- | :-- |
| 2024-08-20 05:00:00 | sea_entrance | in | cargo | 1 | 0 |
| 2024-08-20 05:00:00 | sea_entrance | in | tanker | 0 | 0 |
| 2023-01-10 12:00:00 | sea_entrance | in | tanker | 1 | 25 |

`make gates SOURCE=live` writes the same table from the live history to `data/live/crossings_hourly.parquet` (and its crossings to `data/live/crossings/`), with only the hours complete by the newest report. `make score-live` scores the forecast on it; training never reads it.

## Table 8. Ship lanes (`make offroute`, stored in `data/models/ship_lanes.parquet`)

One row per grid cell (0.005° on a side, about 560 m north-south by 420 m east-west) where a cargo ship or tanker moved at 2 knots or more during the training days (before 2024-08-19), in that cell or one of its 8 neighbours. Cells not in the table had none.

| Column  | Type    | Description                                                                                       |
| :------ | :------ | :------------------------------------------------------------------------------------------------ |
| `cy`, `cx` | integer | The cell: latitude and longitude divided by 0.005, rounded down.                               |
| `ships` | integer | The most distinct cargo ships and tankers under way in the cell or any of its 8 neighbours.       |

**Example:** three cells. The busiest here, `cy` 8124 and `cx` -14811 (latitude 40.62, longitude -74.055), is just north of the Narrows; cells with 1 ship are at the edge of the lanes.

| `cy` | `cx` | `ships` |
| :-- | :-- | :-- |
| 8124 | -14811 | 1701 |
| 8088 | -14770 | 564 |
| 8183 | -14740 | 1 |

## Table 9. Off-route reports (`make offroute`, stored in `data/offroute/`)

One row per position report of a cargo ship or tanker under way (2 knots or more) in a cell with no ships in Table 8: the columns of Table 1 plus `lane_ships` (0). The batch job flags the test days (2024-08-19 on); the streaming job writes the same rows for the live feed to `data/serving/offroute/` (replay: `data/serving/replay/offroute/`). Flagged reports of one ship at most 30 minutes apart are one alert.

**Example:** the first flagged report of three ships in the test days. `lane_ships` is always 0, and `status` and `heading` are empty when the ship did not send them.

| `ts` | `mmsi` | `name` | `lat` | `lon` | `sog` | `cog` | `heading` | `vessel_type` | `status` | `lane_ships` | `date` |
| :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- |
| 2024-09-20 12:54:48 | 366215000 | CAPE SAN BLAS | 40.8767 | -73.7003 | 6.7 | 301.7 | 309 | 70 |  | 0 | 2024-09-20 |
| 2024-10-01 10:21:32 | 368028980 | DANIELLE MILLER | 40.9151 | -73.7107 | 8.9 | 241.1 | 246 | 70 | 0 | 0 | 2024-10-01 |
| 2024-10-09 02:52:05 | 367766210 | ICARUS | 40.5238 | -74.1358 | 3.2 | 0.5 |  | 70 | 3 | 0 | 2024-10-09 |

## Table 10. Port stays (`make stays`, stored in `data/port_stays.parquet`)

One row per arrival of a cargo ship or tanker at the sea entrance gate (an inbound crossing in Table 6), with how long it stayed: until the same vessel's next outbound crossing of that gate, if that comes before the end of its block of consecutive days. Otherwise the stay is cut off where the data end and is only a lower bound. Arrivals followed by another arrival (the departure was missed) and completed stays under 1 hour (ships turning at the line) are left out. The History page estimates the share still in port after each hour from these rows with Kaplan-Meier, which counts the cut-off stays as "stayed at least this long".

| Column        | Type      | Description                                                                                      |
| :------------ | :-------- | :----------------------------------------------------------------------------------------------- |
| `mmsi`        | integer   | Vessel identifier.                                                                               |
| `name`        | text      | Vessel name, if broadcast.                                                                       |
| `vessel_type` | integer   | AIS ship type code.                                                                              |
| `group`       | text      | `cargo` or `tanker` (`vessel_groups` in `config.yaml`).                                          |
| `in_ts`       | timestamp | Inbound crossing (UTC).                                                                          |
| `out_ts`      | timestamp | Next outbound crossing (UTC); empty if the data ended first.                                     |
| `hours`       | decimal   | The stay in hours, or, if `left` is false, the hours seen in port until the data ended.          |
| `left`        | boolean   | True if the ship was seen leaving.                                                               |

**Example:** MSC JERSEY stayed 26 hours. The last row is cut off: SUNNY LIGER was still in port when its block of days ended, so its 119 hours are a lower bound.

| `mmsi` | `name` | `vessel_type` | `group` | `in_ts` | `out_ts` | `hours` | `left` |
| :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- |
| 255805956 | MSC JERSEY | 70 | cargo | 2024-08-20 05:46:58 | 2024-08-21 07:48:33 | 26.0 | true |
| 636018728 | FPMC 36 | 80 | tanker | 2024-08-20 22:46:55 | 2024-08-22 10:58:00 | 36.2 | true |
| 538009607 | SUNNY LIGER | 89 | tanker | 2024-08-28 00:41:58 |  | 119.3 | false |

## Table 11. Tide predictions (`make tides`, stored in `data/tides/`)

NOAA's astronomical tide predictions for Sandy Hook, NJ (station 8531680), at the sea entrance gate, for the years in `tides.years` in `config.yaml`. They are published years ahead, so the day-ahead forecast may use them without leakage (`forecast.tides`). `hourly.parquet` holds one row per hour; `high_low.parquet` one row per high or low water. From them, each forecast bin gets the mean predicted level over the bin and the sine and cosine of where its middle falls in the cycle since the previous high water.

| Column     | Type      | Description                                                                   |
| :--------- | :-------- | :---------------------------------------------------------------------------- |
| `ts`       | timestamp | Time of the prediction (UTC): the hour, or the high or low water.              |
| `height_m` | decimal   | Predicted water level in meters above mean lower low water (MLLW).             |
| `type`     | text      | `high_low.parquet` only: `H` for high water, `L` for low water.                |

**Example:** 2024-08-20. `hourly.parquet` around the 06:56 low water:

| `ts` | `height_m` |
| :-- | :-- |
| 2024-08-20 06:00:00 | -0.027 |
| 2024-08-20 07:00:00 | -0.136 |
| 2024-08-20 08:00:00 | 0.024 |

`high_low.parquet`, the day's first three high and low waters:

| `type` | `ts` | `height_m` |
| :-- | :-- | :-- |
| H | 2024-08-20 00:21:00 | 1.896 |
| L | 2024-08-20 06:56:00 | -0.137 |
| H | 2024-08-20 12:50:00 | 1.674 |
