# Data Dictionary

Both sources are cleaned into one shared schema (Table 1), which is what the dashboard shows. Tables 2 and 3 list the raw fields it is built from, Table 4 describes the signal gaps found in the historical data, Table 5 the shutdown spots learned from them, Tables 6 and 7 the vessels crossing the harbor's entrance gates, Tables 8 and 9 the ship lanes and the off-route reports flagged against them, Table 10 how long ships stay in port, and Table 11 the tide predictions the forecast uses.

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

The streaming job finds the same gaps as they happen and writes them as events to `data/serving/gap_events/` (replay: `data/serving/replay/gap_events/`), with the columns above except `known_spot`. A vessel that stays silent gets a row with an empty `resumed_ts` when its alert time passes, and a second row with `resumed_ts` filled when it reports again; the latest row per `mmsi` and `last_ts` is current. The feed-outage rule and the shutdown-spot label are applied when the events are read, from the reports per minute the stream writes to `minute_counts/` next to them (`minute`, the minute's start in UTC; `reports`; minutes without reports are absent).

## Table 5. Shutdown spots (`make gaps`, stored in `data/models/shutdown_spots.parquet`)

One row per grid cell (0.002° on a side, about 220 m north-south by 170 m east-west) where at least 2 vessels had a signal gap of an hour or more that ended within 200 m of where it started: berths and docks where vessels routinely switch AIS off. Learned from the gaps in Table 4 and drawn as gray rings on the dashboard maps.

| Column             | Type    | Description                                                        |
| :----------------- | :------ | :----------------------------------------------------------------- |
| `lat`, `lon`       | decimal | Center of the grid cell.                                           |
| `vessels`          | integer | Distinct vessels that went silent there.                           |
| `silences`         | integer | Number of such gaps.                                               |
| `median_silence_h` | decimal | Median length of those gaps, in hours.                             |

## Table 6. Gate crossings (`make gates`, stored in `data/crossings/`)

One row per crossing: two consecutive reports of a vessel, at most 30 minutes apart, whose straight track crosses a gate, a line across a harbor entrance drawn on the dashboard maps (`gates` in `config.yaml`). Built from the cleaned historical data (Table 1).

| Column                                      | Type      | Description                                                                 |
| :------------------------------------------ | :-------- | :-------------------------------------------------------------------------- |
| `mmsi`, `name`, `vessel_type`, `lat`, `lon` |           | The vessel and its position just after crossing, as in Table 1.             |
| `gate`                                      | text      | `sea_entrance`, `narrows`, `east_river`, or `hudson`.                       |
| `direction`                                 | text      | `in` (toward the harbor) or `out`.                                          |
| `ts`                                        | timestamp | Time of the report just after the crossing (UTC).                           |
| `date`                                      | date      | UTC date of `ts`; the Parquet files are partitioned by it.                  |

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

`make gates SOURCE=live` writes the same table from the live history to `data/live/crossings_hourly.parquet` (and its crossings to `data/live/crossings/`), with only the hours complete by the newest report. `make score-live` scores the forecast on it; training never reads it.

## Table 8. Ship lanes (`make offroute`, stored in `data/models/ship_lanes.parquet`)

One row per grid cell (0.005° on a side, about 560 m north-south by 420 m east-west) where a cargo ship or tanker moved at 2 knots or more during the training days (before 2024-08-19), in that cell or one of its 8 neighbours. Cells not in the table had none.

| Column  | Type    | Description                                                                                       |
| :------ | :------ | :------------------------------------------------------------------------------------------------ |
| `cy`, `cx` | integer | The cell: latitude and longitude divided by 0.005, rounded down.                               |
| `ships` | integer | The most distinct cargo ships and tankers under way in the cell or any of its 8 neighbours.       |

## Table 9. Off-route reports (`make offroute`, stored in `data/offroute/`)

One row per position report of a cargo ship or tanker under way (2 knots or more) in a cell with no ships in Table 8: the columns of Table 1 plus `lane_ships` (0). The batch job flags the test days (2024-08-19 on); the streaming job writes the same rows for the live feed to `data/serving/offroute/` (replay: `data/serving/replay/offroute/`). Flagged reports of one ship at most 30 minutes apart are one alert.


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

## Table 11. Tide predictions (`make tides`, stored in `data/tides/`)

NOAA's astronomical tide predictions for Sandy Hook, NJ (station 8531680), at the sea entrance gate, for the years in `tides.years` in `config.yaml`. They are published years ahead, so the day-ahead forecast may use them without leakage (`forecast.tides`). `hourly.parquet` holds one row per hour; `high_low.parquet` one row per high or low water. From them, each forecast bin gets the mean predicted level over the bin and the sine and cosine of where its middle falls in the cycle since the previous high water.

| Column     | Type      | Description                                                                   |
| :--------- | :-------- | :---------------------------------------------------------------------------- |
| `ts`       | timestamp | Time of the prediction (UTC): the hour, or the high or low water.              |
| `height_m` | decimal   | Predicted water level in meters above mean lower low water (MLLW).             |
| `type`     | text      | `high_low.parquet` only: `H` for high water, `L` for low water.                |
