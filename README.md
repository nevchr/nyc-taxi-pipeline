# NYC yellow taxi hourly pickups

A local DuckDB warehouse for January–March 2024. Its main table, `hourly_pickup_zone`, has one row per **observed pickup hour and pickup taxi zone**, with trip counts, fare sums, fare observation counts and quality flags. The three official Parquet files contain **9,554,778 records**. The published table accounts for **9,554,542 accepted trips** in **240,900 hourly zone rows**. The other **236 records** can be traced to their positions in the raw files.

## Run it

Use Python 3.11 or later and run commands from the repository root. Verification used Python 3.13.14, DuckDB 1.4.4 and pytest 9.0.2 on Windows. The first uncached load downloads the requested Parquet file. The three files occupy 160.4 MB in total.

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python -m pytest -q
.\.venv\Scripts\python -m taxi demo
.\.venv\Scripts\python -m taxi query --file examples/busiest_zones.sql
.\.venv\Scripts\python -m taxi query --file examples/hour_of_day.sql
```

On macOS or Linux, create the environment with `python3 -m venv .venv` and use `.venv/bin/python` in place of `.\.venv\Scripts\python` in the remaining commands.

These commands load February, rebuild it from the cache and query the published trip counts.

```powershell
.\.venv\Scripts\python -m taxi ingest 2024-02
.\.venv\Scripts\python -m taxi rebuild 2024-02
.\.venv\Scripts\python -m taxi query --sql "SELECT source_month, sum(trip_count) AS trips FROM hourly_pickup_zone GROUP BY source_month ORDER BY source_month"
```

`ingest` downloads a missing raw file, verifies it and computes the full month. `rebuild` performs the same transformation entirely offline and requires the cached file. Both commands replace only the requested publication. `query` opens the database read-only and displays up to 40 rows. Use `ORDER BY` and `LIMIT` to select a sample.

## Sources and data flow

1. [sources.json](sources.json) pins a URL, filename and SHA-256 for each monthly file and the zone CSV. The repository includes the [265-row zone lookup](reference/taxi_zone_lookup.csv). All four inputs come from the [NYC Taxi and Limousine Commission trip records catalog](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
2. Python writes a download to a temporary file in `data/raw/`. Only a matching checksum allows the file to take its final name. Each load also verifies cached bytes and the bundled CSV. A checksum mismatch stops the run and preserves the existing files. To repair a damaged cache entry, move that file aside and run `ingest` again.
3. DuckDB validates the lookup, checks the Parquet schema, joins both trip endpoints against the lookup and assigns each source row one outcome. SQL groups accepted rows by pickup hour and zone. The raw Parquet stays intact. [Row classification](taxi/sql/classify.sql) · [Hourly aggregation](taxi/sql/aggregate.sql)
4. Before publication, the loader checks that accepted plus rejected equals the file footer's independent row count, at least one trip is accepted, and hourly trip counts, fare observations and dollar sums reconcile to the accepted rows. It then replaces the target month's hourly rows, reject index and publication pointer inside one transaction. The success audit commits with them. An error rolls the transaction back and records a failed attempt separately.

The database lives at `data/taxi.duckdb`. Git ignores the data directory, database files, Parquet and the virtual environment. Use the global option before the subcommand to choose another directory, for example `python -m taxi --data-dir D:\taxi-data demo`. Use the same directory for later queries. For a checkout in a synced folder, this option can place the database and raw files outside that folder.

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

**11 pytest cases passed.** The offline suite uses tiny Parquet files and a local CSV in temporary directories. It covers repeat ingestion, identical rides, decimal sums and empty fare samples, reject precedence, a cross-month drop-off, invalid schemas, all-rejected input, a broken download, duplicate lookup keys, an offline cache miss and a changed February source. An injected exception after replacement writes checks that both data and publication identity roll back.

## Interpretation and operating limits

- The records have no reliable trip ID. Every accepted source row counts, including identical-looking rides. A file position identifies a record only within those exact file bytes.
- Hours use the supplied New York wall-clock times. The source lacks a UTC offset, so repeated fall-back hours would share a bucket and durations across clock changes are approximate. Only hour/zone pairs with accepted trips appear. Aggregate or join to a calendar and zone grid if a report needs empty hours.
- The quarter covers the pinned vendor submissions. Row checks cannot establish whether every reported trip or charge was accurate, and out-of-month pickups are excluded from this dataset. [TLC source notes](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- Run one writer at a time and close separate database clients before loading. If a writer terminates before committing, DuckDB recovers the last committed publication. The next loader marks the unfinished audit row `interrupted`. For a revised source, preserve the prior raw bytes under their existing filename and give the new pin a distinct filename. A changed zone dimension requires a separate database and rebuild of all months.
