# flink-coldchain-alerts

[![CI](https://github.com/iam-kira/flink-coldchain-alerts/actions/workflows/ci.yml/badge.svg)](https://github.com/iam-kira/flink-coldchain-alerts/actions/workflows/ci.yml)

A **stateful Apache Flink streaming job** that raises alerts on cold-chain freezer
telemetry: it flags a device that **trends warm** (N consecutive readings over a
threshold) and a device that **goes silent** (no reading for a gap), reading from
Kafka and writing JSON alerts back to Kafka.

Self-contained: `docker compose up` brings a single-broker Kafka, a Flink cluster, and
a synthetic sensor producer. No external services.

> **Verified:** `BreachLogicTest` — **3 tests, 0 failures** — runs via Surefire in CI on
> JDK 17, and the shaded fat jar builds, on every push.

## Architecture

```mermaid
flowchart LR
    P["sensor producer"] -->|JSON| K1[("Kafka<br/>telemetry")]
    K1 --> F
    subgraph F["Flink job · event-time + watermarks"]
      BD["BreachDetector<br/>keyed ValueState"]
      SD["SilenceDetector<br/>event-time timers"]
    end
    BD --> K2[("Kafka<br/>alerts")]
    SD --> K2
    F -. late events .-> L["side output → logs"]
```

## The Flink concepts it demonstrates
- **Event time + watermarks** — timestamps come from the sensor's `ts`, with a 5 s
  bounded-out-of-orderness watermark assigned *on the source* (per Kafka partition);
  `withIdleness` stops an idle partition from stalling the job's watermark.
- **Keyed state** — `BreachDetector` keeps a per-device consecutive-count in
  `ValueState`, so it survives checkpoints and restarts.
- **Timers** — `SilenceDetector` arms an event-time timer per device and cancels it on
  each new reading; the timer firing *is* the silence signal.
- **Late data** — readings behind the watermark go to a side output, not the counter.
- **Fault tolerance** — checkpointing every 10 s snapshots Kafka offsets + operator state.

## Run it
```bash
# 1. build the fat jar (no local JDK needed — uses Maven in Docker)
docker run --rm -v "$PWD/job":/src -w /src maven:3.9-eclipse-temurin-17 mvn -q -B package

# 2. bring up Kafka + Flink + the producer
docker compose up -d

# 3. submit the job (jar is mounted at /jars)
docker exec cc-jobmanager ./bin/flink run -d /jars/alert-job.jar

# 4. watch alerts
docker exec cc-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic alerts --from-beginning
```
Flink UI: http://localhost:8081.

## Reading order (to understand it end to end)
1. `job/src/main/java/coldchain/BreachLogic.java` + `BreachLogicTest.java` — the pure,
   tested decision logic (**start here**)
2. `BreachDetector.java` — how that logic is wired into Flink keyed state + late-data side output
3. `SilenceDetector.java` — event-time timers
4. `AlertJob.java` — source, watermarks, keyBy, sink wiring

## Exactly-once (opt-in, and a real gotcha)
The sink ships as `AT_LEAST_ONCE` so it runs on the first try. To make it
`EXACTLY_ONCE`, set the delivery guarantee and a `setTransactionalIdPrefix(...)` — and
raise the broker's `transaction.max.timeout.ms` above Flink's `transaction.timeout.ms`,
or the first checkpoint fails with a transaction-timeout error. That conflict (a Flink
default vs a broker default) is the classic exactly-once-to-Kafka interview question.

## Failure drills worth running (and writing up)
- Kill the TaskManager (`docker kill cc-taskmanager`), restart it; confirm the breach
  counter resumes from the last checkpoint — no missed or double alerts.
- Stop the producer for > 30 s; confirm a `silent` alert fires per device.
- Produce a reading with an old `ts`; confirm it lands in the late side output.

## CI
`.github/workflows/ci.yml` (JDK 17) runs `mvn test` — Surefire executes `BreachLogicTest`
and prints the results — then `mvn package` builds the shaded fat jar, on every push.

## Related projects
Part of a small cold-chain data platform — each repo is self-contained:
- **flink-coldchain-alerts** — real-time breach & silence alerts (Flink streaming) *(this repo)*
- **[coldchain-warehouse](https://github.com/iam-kira/coldchain-warehouse)** — batch models & tests (Airflow + dbt, Snowflake-ready)
- **[coldchain-assistant](https://github.com/iam-kira/coldchain-assistant)** — natural-language interface over the data (DuckDB + optional LLM)
- **[dag-doctor](https://github.com/iam-kira/dag-doctor)** — MCP server that triages pipeline failures (agentic tooling)
