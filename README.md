# wiki-stream-analytics

A learning portfolio project. It reads live Wikipedia edits from the Wikimedia EventStreams service and runs a streaming path and a daily batch path on one laptop with Docker Compose.

In the streaming path, events reach ClickHouse and a Grafana dashboard within seconds. In the batch path, a raw archive in S3-compatible storage is processed once a day by PySpark. Airflow runs the batch job and compares its result with the streaming data.

This is a study project, not a production system. All numbers below come from runs on my laptop.

## Architecture

```mermaid
flowchart LR
    W[Wikimedia<br/>EventStreams SSE] --> P[producer<br/>Python]
    P --> K[(Kafka<br/>wiki.recentchange<br/>3 partitions)]
    K -->|Kafka engine + MVs| CH[(ClickHouse)]
    CH --> G[Grafana<br/>dashboard + alert]
    K --> A[archiver<br/>Python]
    A -->|Parquet| S3[(SeaweedFS<br/>S3 API)]
    S3 --> S[PySpark<br/>daily job]
    S --> CH
    AF[Airflow] -.->|runs daily| C[check_archive]
    AF -.-> S
    AF -.-> V[verify]
```

| Path | Flow | Latency |
|---|---|---|
| Streaming | producer → Kafka → ClickHouse (Kafka engine, materialized views) → Grafana | seconds |
| Batch | Kafka → archiver → Parquet in S3 → Spark → `daily_wiki_stats` in ClickHouse | once a day |

Kafka keeps data for 24 hours. The Parquet archive is the long-term source of truth.

## Tech stack

Python 3.13 · Apache Kafka 4.4 (KRaft, no ZooKeeper) · ClickHouse 26.8 · Grafana 13.4 · SeaweedFS 4.57 (S3 API) · Apache Spark 4.3 (PySpark, local mode) · Apache Airflow 3.3 · Docker Compose · GitHub Actions · pytest · ruff

## Dashboard

![Grafana dashboard](docs/grafana-dashboard.png)

Panels: edits per minute (humans vs bots), data freshness, top-10 wikis. An alert fires when the newest event is older than 120 seconds, or when ClickHouse does not answer.

## Data model

ClickHouse tables (database `wiki`, all times in UTC):

| Table | Engine | Grain | Notes |
|---|---|---|---|
| `kafka_recentchange` | Kafka | — | Reads the topic; a materialized view moves rows to `events_raw` |
| `events_raw` | MergeTree | one Kafka message | Raw JSON plus partition/offset, used for reconciliation; TTL 7 days |
| `events` | ReplacingMergeTree | one event (`meta_id`) | Parsed fields; duplicates from the source collapse on merge |
| `edits_per_minute` | AggregatingMergeTree | minute × wiki × type × bot | `uniqExactState(meta_id)`, so duplicates do not inflate counts |
| `daily_wiki_stats` | MergeTree, `PARTITION BY day` | day × wiki | Written by Spark; one partition per day |

Archive layout (bucket `wiki-archive`):

```
recentchange/dt=YYYY-MM-DD/hour=HH/part-p{partition}-o{first offset, 12 digits}.parquet
```

Each file holds one Kafka partition: up to 10,000 events or 10 minutes. Columns: `meta_id`, `event_time`, `wiki`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `raw` (the original JSON).

## Key design decisions

1. Partition key = wiki domain. Events of one wiki stay in order. The cost is skew: partitions get about 18 / 38 / 44 % of traffic. I kept it, because one consumer reads all partitions with zero lag. I would revisit it with several consumers and a growing lag on one partition.
2. The Kafka producer is idempotent, with zstd compression and 100 ms linger. Retries do not create duplicates in Kafka. On shutdown the producer flushes its queue (SIGINT in compose), so a stop does not lose messages: 9,450 of 9,450 were confirmed.
3. The archiver commits offsets only after the file is written (at-least-once). If it crashes between the write and the commit, it re-reads the same messages.
4. Archive keys are deterministic. The file name comes from the partition and the first offset. A re-read after a crash overwrites the same object instead of creating a duplicate file.
5. The archiver uses crash-only error handling. An S3 error stops the process; Docker restarts it, and it resumes from the last committed offset. Empty or non-UTF-8 messages are skipped, because otherwise the process would crash on the same offset forever.
6. Both paths deduplicate by `meta_id`. Wikimedia sometimes sends the same event twice, and at-least-once archiving can repeat events. Streaming uses ReplacingMergeTree / `uniqExact`; batch uses Spark `dropDuplicates`.
7. The daily load is idempotent: `DROP PARTITION` for the day, then insert. Re-running a day gives the same result (tested: two runs, one load). An empty day fails before the drop, so earlier results are not erased by a broken archive.
8. Airflow starts containers with DockerOperator instead of installing Spark into the Airflow image. Spark (Java, Python 3.10) and Airflow keep separate dependencies.
9. Every container has an explicit memory limit, sized at about 1.5–2× the measured usage, so one service cannot starve the others.

## Data quality

The daily DAG `wiki_daily_stats` runs at 00:30 UTC for the previous day:

```
check_archive  →  daily_stats (Spark)  →  verify
```

- `check_archive` runs before Spark. For each Kafka partition it checks that the archive has no gaps in offsets. It also checks that the archiver has already written events from after midnight, so the tail of the day is not still in its buffer. If the archive is not finished yet, a retry after 15 minutes usually passes.
- `verify` runs after Spark. It compares Spark's total for the day with the number of unique events that the streaming path stored in ClickHouse. A mismatch fails the run without retry, because the data will not fix itself.

These checks come from a real loss. The stack was switched off for more than 24 hours, and Kafka retention deleted 9 messages that the archiver had not read yet. On restart the consumer's offset no longer existed, so it reset silently (`auto.offset.reset=earliest`) and skipped those 9 events. Nothing failed at the time. A reconciliation later showed exactly −9 for that day: archive 121,381 vs stream 121,390.

A separate retention issue was found during the same investigation. Kafka deletes a whole log segment only when its newest record is older than the retention time, and by default a segment rolls once a week. Old data could therefore stay for up to 7 days instead of 24 hours. Setting `log.roll.hours=1` fixed it.

## Results (measured)

| What | Value |
|---|---|
| Input rate | ~27–34 events/s; ~1.3 KB per event as raw JSON |
| End-to-end reconciliation | producer delivered = Kafka offset growth = `events_raw` = `events` (2,261 / 2,091 / 6,120 in three checks) |
| Dashboard | ~1,950 edits/min, bots ≈ 40 % |
| Archive size | ~181 bytes per event in Parquet + zstd, about 7× smaller than raw JSON |
| One full day (2026-12-23) | 1,636,365 unique events from 536 wikis; archive = stream, difference 0 |
| DAG run time | ~90 s for one day (check + Spark + verify) |
| Memory (idle) | Kafka ~370 MiB, ClickHouse ~150–500 MiB, Grafana ~300 MiB, SeaweedFS ~120–200 MiB, archiver ~40–250 MiB, producer ~30 MiB, Airflow ~1.2 GiB; Spark peak ~1.2 GiB with a 1 GB heap |

## How to run

You need Git and Docker Desktop with about 10 GB of memory for Docker.

```bash
git clone https://github.com/Goffread/wiki-stream-analytics.git && cd wiki-stream-analytics
cp .env.example .env      # set your own passwords and a contact in WIKI_USER_AGENT
docker compose up -d --build
docker compose ps         # wait until services are healthy
```

| Service | Address |
|---|---|
| Grafana | http://127.0.0.1:3000 (user `admin`, password from `.env`) |
| Airflow | http://127.0.0.1:8088 (no login, local only) |
| ClickHouse HTTP | http://127.0.0.1:8123 |

In Airflow, unpause `wiki_daily_stats`. New DAGs start paused. To process one day by hand:

```bash
docker compose --profile batch build spark
docker compose run --rm spark 2026-12-23
```

To stop without losing buffered events, stop the producer first. The archiver then writes everything it has read before it stops:

```bash
docker compose stop producer && docker compose down
```

## Testing and CI

27 unit tests (pytest) cover event parsing, SSE reading, archive file building and keys, and gap detection in the archive check. They need no Kafka or S3.

GitHub Actions runs two jobs. `lint-test` runs ruff and pytest. `compose-schema` validates the compose file, starts Kafka and ClickHouse, and applies every SQL file to an empty database. CI checks code and schema, not data.

## Limitations

- One broker, one replica, one archiver instance. Rebalancing between several archivers is not handled.
- `Last-Event-ID` is kept in memory. After a producer restart, the stream resumes from "now", and events in between are lost.
- `check_archive` looks only at the window from the day before to the day after. A gap that spans a long downtime is outside that window. It is caught by `verify`, which compares with the stream, but not by the gap check.
- Archive folders `dt=/hour=` use Kafka time, not event time. Spark reads three days and filters by `event_time`.
- Airflow runs as `standalone` with SQLite and no login. It has access to the Docker socket, which means full control of Docker on the host. This is fine on a personal laptop, but not on a shared server.
- The Grafana alert has no contact point (no notifications are sent).

## Data source

Events come from the public [Wikimedia EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service) service (`recentchange` stream). Wikimedia describes it as intended for small-scale external tools. The producer sends a descriptive `User-Agent` and drops `canary` test events, as the documentation asks. The repository contains no Wikimedia data; the archive exists only in a local Docker volume. The EventStreams documentation does not state a separate license for the stream data. Wikipedia content itself is published under CC BY-SA.
