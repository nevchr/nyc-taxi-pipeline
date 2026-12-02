# NYC Taxi Pipeline

**9,554,542 accepted trips across January–March 2024**, summarized into 240,900 hourly pickup-zone rows. The pipeline reconciles all 9,554,778 source records, including 236 rejected rows that can be traced back to the original Parquet files.

**NYC TLC monthly Parquet → validation → DuckDB → hourly pickup-zone analytics**

One row of `hourly_pickup_zone` represents all accepted trips that started in one taxi zone during one observed New York clock hour. For example, this query ranks pickup zones at 8 a.m. on February 1 by trip count.

```sql
SELECT pickup_hour, pickup_zone_id, trip_count, fare_sum_usd
FROM hourly_pickup_zone
WHERE pickup_hour = TIMESTAMP '2024-02-01 08:00:00'
ORDER BY trip_count DESC, pickup_zone_id
LIMIT 3;
```

| Pickup hour | Pickup zone ID | Trips | Metered fares (USD) |
| --- | ---: | ---: | ---: |
| 2024-02-01 08:00 | 236 | 403 | 5,536.17 |
| 2024-02-01 08:00 | 237 | 262 | 3,192.55 |
| 2024-02-01 08:00 | 186 | 255 | 3,392.12 |

The reject index stores the source month, zero-based Parquet row position and first failing rule. For example, row 248 of February's file was rejected as `pickup_outside_month`. Its pickup timestamp was January 31 at 23:59:53. The source filename and checksum in the load audit identify the exact bytes behind that decision.

## Quick start with tiny fixtures

Use Python 3.11 or later and run commands from the repository root. The pinned dependencies include DuckDB and pytest. Internet access is needed for the initial installation. The fixtures generate their own three Parquet files and zone lookup in a temporary directory.

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python -m pytest -q -s tests/test_pipeline.py::test_three_month_demo
.\.venv\Scripts\python -m pytest -q
```

On macOS or Linux, create the environment with `python3 -m venv .venv` and use `.venv/bin/python` in the remaining commands. The first test runs the same demo as the real warehouse and prints its checks. Each fixture month starts with 11 records, accepts 5 and rejects 6. February still has 5 trips after each replacement. The last command runs the full offline suite, including a corrected February fixture that changes the count from 5 to 6 and a simulated failure after replacement writes.

## Reproduce the full-data demo

The first uncached run downloads 160.4 MB of official TLC Parquet. Use the same environment to build the warehouse and query it.

```powershell
.\.venv\Scripts\python -m taxi demo
.\.venv\Scripts\python -m taxi query --file examples/busiest_zones.sql
.\.venv\Scripts\python -m taxi query --file examples/hour_of_day.sql
```

The demo ingests January, February and March, ingests February **a second time**, then **rebuilds only February** from its cached file. It compares all three months after each replacement. This is the verification output from the real files.

```text
ingest verified for 2024-02. Trips 3,007,504 -> 3,007,504. All content hashes match. Other months retain their publication IDs.
rebuild verified for 2024-02. Trips 3,007,504 -> 3,007,504. All content hashes match. Other months retain their publication IDs.
```

For an individual month, `ingest` fetches a missing raw file and `rebuild` requires the verified local copy. These commands repeat the February steps manually against an existing three-month warehouse.

```powershell
.\.venv\Scripts\python -m taxi ingest 2024-02
.\.venv\Scripts\python -m taxi ingest 2024-02
.\.venv\Scripts\python -m taxi rebuild 2024-02
.\.venv\Scripts\python -m taxi query --sql "SELECT source_month, sum(trip_count) AS trips FROM hourly_pickup_zone GROUP BY source_month ORDER BY source_month"
```

## Sources and publication

1. **Pin and cache.** The [source manifest](sources.json) identifies each file by URL, filename and SHA-256. Downloads take their final name in `data/raw/` only after verification. Cached files and the bundled lookup are checked on every load.
2. **Validate and aggregate.** DuckDB checks input types, timestamps and both zone joins. It classifies each row, groups accepted trips by hour and pickup zone, then checks row counts against the Parquet footer and checks hourly fare observations and sums against the accepted rows. [Classification SQL](taxi/sql/classify.sql) · [Aggregation SQL](taxi/sql/aggregate.sql)
3. **Publish atomically.** The loader replaces one month's hourly rows, reject index and publication pointer in a single transaction. If a replacement fails validation or a write fails partway through, the previous publication remains queryable. A separate audit update records the failure, error and any measured counts. [Loader](taxi/pipeline.py)

The raw files, local warehouse (`data/taxi.duckdb`) and generated demo output stay under the ignored `data/` directory. To choose a different location, put `--data-dir PATH` **before** the subcommand and use the same path for queries.

**Attribution.** The New York City Taxi and Limousine Commission publishes the yellow taxi trip files and the [265-row zone lookup](reference/taxi_zone_lookup.csv). The repository preserves the lookup's original bytes. NYC Open Data identifies TLC as the source of the taxi zones and permits unrestricted use of its open data. [TLC trip records and lookup](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) · [NYC Taxi Zones](https://data.cityofnewyork.us/d/8meu-9t5y) · [NYC Open Data reuse FAQ](https://www.nyc.gov/opendata/get-started/FAQs)

## Warehouse schema

| Table | Grain and fields |
| --- | --- |
| `hourly_pickup_zone` | Primary key `(pickup_hour, pickup_zone_id)`. `pickup_hour` is a timezone-naive timestamp truncated to the hour. `pickup_zone_id` is an integer lookup key. `source_month` is the matching `YYYY-MM` string. `trip_count` counts all accepted source rows in the group. |
| `taxi_zones` | One row per `location_id`, with `borough`, `zone` and `service_zone` from TLC. Join on the ID because zone labels can repeat. |
| `rejected_trips` | Primary key `(source_month, source_row)` and one `reason`. `source_row` is the zero-based physical row position in the pinned Parquet. DuckDB exposes it as `file_row_number` in `read_parquet(..., file_row_number = true)`. |
| `published_months` | One row per currently published `source_month` pointing to its successful `run_id`. Join to `load_runs` when reporting current counts. |
| `load_runs` | One UUID per attempt. Records month, operation, source filename and URL, expected source and lookup hashes, start and finish times, status, source/accepted/rejected/flagged/hourly row counts and error text. Failed checks retain any counts already measured. Unmeasured counts are NULL. |

The **fare metrics** use USD. Each accepted row contributes independently to two measures. `fare_amount` is the metered fare. `total_amount` is TLC's reported passenger charge, including recorded extras and tips but excluding cash tips. The two measures overlap and should be analyzed separately. [TLC yellow trip data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)

| Columns in `hourly_pickup_zone` | Calculation |
| --- | --- |
| `fare_count`, `fare_sum_usd` | Count and sum of usable `fare_amount` values. |
| `total_count`, `total_sum_usd` | Count and sum of usable `total_amount` values. |
| `flagged_count` | Accepted trips with at least one of the four flags below. Each trip contributes at most one. |

The loader casts each amount to `DECIMAL(18,2)` before aggregation and stores sums as `DECIMAL(38,2)`. Zero and signed values contribute to their respective counts and sums. A missing, non-finite or unrepresentable amount contributes to neither the count nor the sum for that measure. A group with zero observations has a NULL sum. For a weighted mean across groups, use `sum(fare_sum_usd) / nullif(sum(fare_count), 0)`. The same formula applies to the total columns. [Full SQL schema](taxi/sql/schema.sql)

## Quality rules

**Fail the load** on an unreadable or checksum-mismatched file, a missing required column, an incompatible type or failed reconciliation. Pickup and drop-off datetimes must be timezone-naive DuckDB timestamps (s, ms, µs or ns). Both location IDs must be integer types up to 64 bits. Both amounts must be integer, floating-point or decimal. Extra source columns are allowed. The lookup must contain unique positive integer IDs and nonblank labels. Once published, its IDs and labels must agree with the stored dimension on every load.

**Reject a row** at the first matching condition in this order. Each rejection has exactly one reason, even if several fields fail.

| Reason | Condition |
| --- | --- |
| `invalid_pickup` | Pickup is missing or infinite. |
| `pickup_outside_month` | Pickup is before the manifest month or at/after the start of the next month. |
| `invalid_dropoff` | Drop-off is missing or infinite. |
| `dropoff_before_pickup` | Drop-off precedes pickup on the source clock. A drop-off in the next month is valid when it follows pickup. |
| `unmatched_pickup_zone` | Pickup zone is missing or absent from the lookup. |
| `unmatched_dropoff_zone` | Drop-off zone is missing or absent from the lookup. |

**Flag and keep** accepted rows under the following conditions. Counters overlap, so use `flagged_count` for the number of affected trips.

| Counter | Condition |
| --- | --- |
| `unusual_duration_count` | Zero duration or more than 24 hours between the source timestamps. |
| `special_zone_count` | Either endpoint is TLC's 264 (Unknown) or 265 (Outside of NYC). |
| `negative_amount_count` | Either cent-rounded amount is negative. Signed values remain in sums, allowing adjustments to affect the reported totals. |
| `missing_amount_count` | Either amount is missing or cannot be represented at the selected decimal precision. The other usable measure still contributes. |

## Verified results

The demo ingests all three files, takes a snapshot, ingests February again, takes a second snapshot, then rebuilds February and checks a third snapshot. Each comparison covers the trip count and SHA-256 of **all columns** in the ordered hourly and rejected rows for every month. It also requires a fresh February publication ID and unchanged January and March publication IDs. A failed comparison exits with an error.

| Source month | Source rows | Accepted trips | Rejected | Accepted with flags | Hourly zone rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| January 2024 | 2,964,624 | 2,964,550 | 74 | 68,694 | 77,523 |
| February 2024 | 3,007,526 | 3,007,504 | 22 | 69,327 | 74,372 |
| March 2024 | 3,582,628 | 3,582,488 | 140 | 93,508 | 89,005 |
| **Total** | **9,554,778** | **9,554,542** | **236** | **231,529** | **240,900** |

February had **3,007,504** trips on the initial load, repeat ingest and offline rebuild. All three February publications had hourly SHA-256 `c3f53ced12ab591247b56af0745bfdb8f4a7f2742febb2c8757a61f42682614d`. Both checks passed for January and March. Across the quarter, 180 records had drop-off before pickup and 56 had pickup outside the source month. Accepted rides contributed **$175,085,514.70** in metered fares and **$256,685,264.71** in passenger charges.

Both example queries ran on the published database. [Busiest zones](examples/busiest_zones.sql) returned Midtown Center first with 453,819 pickups and a $15.55 mean metered fare. [Manhattan by hour of day](examples/hour_of_day.sql) returned 24 clock hours. The busiest was 18:00 with 631,020 pickups across the three months.

**12 pytest cases passed.** The offline suite uses tiny Parquet files and a local CSV in temporary directories. It covers repeat ingestion, identical rides, decimal sums and empty fare samples, reject precedence, a cross-month drop-off, invalid schemas, all-rejected input, a broken download, duplicate lookup keys, an offline cache miss and a changed February source. An injected exception after replacement writes checks that both data and publication identity roll back.

## Interpretation and operating limits

- The records have no reliable trip ID. Every accepted source row counts, including identical-looking rides. A file position identifies a record only within those exact file bytes.
- Hours use the supplied New York wall-clock times. The source lacks a UTC offset, so repeated fall-back hours would share a bucket and durations across clock changes are approximate. Only hour/zone pairs with accepted trips appear. Aggregate or join to a calendar and zone grid if a report needs empty hours.
- The quarter covers the pinned vendor submissions. Row checks cannot establish whether every reported trip or charge was accurate, and out-of-month pickups are excluded from this dataset. [TLC source notes](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- Run one writer at a time and close separate database clients before loading. If a writer terminates before committing, DuckDB recovers the last committed publication. The next loader marks the unfinished audit row `interrupted`. For a revised source, preserve the prior raw bytes under their existing filename and give the new pin a distinct filename. A changed zone dimension requires a separate database and rebuild of all months.
