# Real-time Data Pipelines with Kafka and Flink — Full Course

**Source:** [Master Real-time Data Pipelines with Kafka and Flink - 3 hr Course - DataExpert.io Free Boot Camp](https://youtu.be/dzB0HMtMIfI) — Data with Zach (2:41:36)
**Scope of this file:** Complete course — Intro, Lecture 1, Setup, Lab 1, Lecture 2, Lab 2a, and **Lab 2b (2:20:45–2:41:36)**. All six chapters covered.
**Coverage:** Tutorial transcribed from native English captions plus **1 frame every 4 seconds** at 1024 px wide (752 keyframes across the first 50 minutes). Lecture 1 is largely slideware with the instructor talking over diagrams; the SQL/code density is low in this section (Flink SQL work shows up in the labs).

---

# Part 1 — Intro + Lecture 1

## 1. The problem this course solves

> "Real-time data processing is one of the hottest things in data engineering right now. In this course we're going to be covering Apache Flink, we're going to be covering Apache Kafka, we're going to be covering how to use these things to process data in real time. You're going to be able to connect to an actual Apache Kafka cluster in the cloud that is attached to the DataExpert Academy. You'll be able to process clickstream data in the labs, and you'll be learning a lot about the complex windowing functions that are available in Flink — such as count windows, sliding windows, and session windows." [00:02]

But the instructor's actual framing — which drives the entire Lecture 1 — is the inverse. Real-time is oversold. Most "real-time" asks aren't real-time. Lecture 1 is spent carefully separating **when streaming actually matters** from **when a stakeholder just uses the word "real-time" as vague urgency**, because building streaming pipelines when you don't need them costs 10× more than a daily batch for zero business benefit.

> "When a stakeholder has said real-time, when they actually meant we need a streaming pipeline — it almost never means that. Actually, I think in my career, when a stakeholder has said real-time, they meant we need a faster pipeline… maybe 95% of cases." [05:06]

So the problem Lecture 1 solves: **before you build a streaming pipeline, verify the business need** — because streaming is harder, more expensive, fails in stranger ways, and is much worse for data quality than the daily batch it's replacing.

---

## 2. Core concepts, in the order Lecture 1 introduces them

### 2.1 Streaming, real-time, near-real-time — the vocabulary [00:53–02:20]

The instructor opens with the definitional trap: the words are used interchangeably in conversation but mean different things in implementation.

| Term | What stakeholders mean | What engineers mean |
|---|---|---|
| **Real-time** | "soon, like in a minute or so" | sub-second, event-driven, no batch |
| **Near-real-time** | "minutes is fine" | micro-batch (every 1–5 minutes) |
| **Streaming** | "up-to-date dashboards" | event-at-a-time processing with windowing and state |
| **Batch / micro-batch** | "not real-time" | fixed-interval scheduled run |

**Pitfall the instructor highlights [05:30]:** the word "real-time" is a stakeholder weapon. They use it to mean "urgent," not "sub-second latency." Your job is to figure out which one they actually need before you reach for Flink.

### 2.2 The latency spectrum — batch vs micro-batch vs streaming [03:00–09:00]

Streaming isn't binary. The instructor draws the full spectrum:

```mermaid
flowchart LR
    A["Daily batch<br/>1 run / day<br/>24 hr latency"] --> B["Hourly batch<br/>24 runs / day<br/>1 hr latency"]
    B --> C["Micro-batch<br/>every 5 min<br/>~minutes latency"]
    C --> D["Streaming<br/>event-at-a-time<br/>sub-second latency"]
```

> "Micro-batch is a perfectly good compromise in a lot of cases. You get most of the freshness benefit and you keep the operational simplicity of batch." [07:30 paraphrase]

**Pitfall:** jumping straight from daily batch to true streaming skips the micro-batch middle that solves most "stale dashboard" complaints. Try hourly or 5-minute micro-batch first.

### 2.3 When streaming actually doesn't matter [08:00–16:00]

Lecture 1 spends the majority of its time here. The instructor lists situations where "the stakeholder asked for real-time but daily batch is fine" — and you need to push back because the engineering cost of going streaming isn't justified.

**Signals that real-time doesn't actually matter:**

1. **Decisions don't happen that fast.**
   > "We need to immediately act, we need to immediately solve this problem — that never happens. Business does not move that quickly, like ever. So that's a big thing to remember when your analytics partners are complaining about latency — it's like, so what? So what if it's data from yesterday? Most of the time it's fine, it's just something that you find annoying and not actually impacting the business that much." [25:01]

2. **The analyst looks once a day.**
   If the consumer of the dashboard looks at it once every morning, the data only needs to be fresh every morning.

3. **The decision horizon is longer than the latency.**
   If a decision plays out over weeks (pricing strategy, hiring), one day of staleness is noise.

4. **Counter-intuitively, real-time can make things *worse*.**
   > "There can actually potentially even be a net negative to having real-time data — the most up-to-date data — because then people might be just stuck on the dashboard watching it update." [25:46]

   Real-time dashboards induce over-reaction. Executives watching a live number make hair-trigger decisions that are worse than decisions made on a calmer day-over-day comparison.

**When streaming *is* justified [16:00–19:00]:**

| Use case | Why it must be streaming |
|---|---|
| **Credit card fraud detection** | A one-day spending spree happens between daily batches — unacceptable. |
| **High-frequency trading** | Alpha evaporates in seconds. |
| **Real-time alerting** (oncall, monitoring) | A page that fires tomorrow isn't a page. |
| **Anomaly detection on live infra** | The incident is resolving itself while you sleep. |
| **Customer-facing real-time features** | User-visible freshness (e.g. "last online", live order tracking). |

> "The number-one example I always point to is detecting fraud. If someone steals my credit card, I want to have them not be able to go on a one-day spending spree before the fraud is detected the next day. I think that's kind of a terrible fraud detection system." [16:21]

### 2.4 The cost trade-off [19:00–23:00]

**Streaming is more expensive to run**, because the job never stops.

> "Your batch pipelines will run like 4 hours out of 24 — so one-sixth of the day. And that's going to be those big giant Behemoth whale pipelines. A lot of pipelines, if you aren't in big tech, they run for like five minutes. So five minutes out of a day is like not even 1%. Whereas your streaming pipeline will run all the time." [27:58]

The implication: a streaming job needs to be ~100× less efficient per unit of work before it loses to batch on compute cost — but it's *always on*, so the baseline cost never goes to zero.

**Pitfall the instructor shares from his career:**

> "I was working on notifications event fact data — every row was a notification event: sent, delivered, clicked. They can be duplicated because you can click on a notification twice. My boss was like, Zach, this is a perfect use case for streaming. And I pumped it into streaming and no matter what I did, it just OOM'd — out-of-memory — out-of-memory. I tried streaming, didn't work. Instead I moved everything to micro-batch and that worked great… I think I shared the repo with y'all about how you can do micro-batch in a tree fashion to do dedup." [20:11]

His micro-batch migration landed the notifications dataset at **01:00 UTC** instead of **09:00 UTC** — an 8-hour improvement in freshness from a pipeline the org had previously assumed needed to become streaming.

### 2.5 Why streaming is operationally harder [13:00–16:00]

Three concrete reasons Lecture 1 names:

1. **Debugging.** Bugs in streaming jobs are non-deterministic; reproduction requires replaying event streams with the same ordering/timing.

2. **Data quality checkpoints don't fit.**
   > "With batch you have steps: A then B then C. Between A and B or between C and D you can put a cut and say okay, I'm going to insert quality here and stop the pipeline if there is a problem. But with streaming it just runs all the time. It just runs forever — there's not a then B then C, it's just always on. So data quality can be a harder thing to do for streaming." [15:00]

3. **Team expertise is rare and concentrated.**
   > "One of the members of my team started migrating some of the pipelines from batch to streaming. What happened was he became an island — when the streaming jobs broke, he was pretty much the only one who could fix it. We were on a team of 15 and for years it was just two of us who understood the Flink code." [10:24]

**Pitfall:** if only one or two people on your team can operate the streaming pipeline, any vacation, sick day, or departure becomes a production risk. Batch has a much wider competency pool.

### 2.6 Integration testing for streaming [29:00–31:00]

> "Integration tests for your streaming jobs even more than for your Spark jobs — for two reasons. One, it acts more like a server; it runs all the time, so you need to have that software… [you need to be able to] validate behavior under continuous event flow, not just one-shot inputs." [30:00]

**Takeaway:** treat streaming jobs like long-running services. Unit tests of windowing logic aren't enough — you need integration tests that simulate replay with realistic event timing and out-of-order arrival.

### 2.7 Apache Kafka — the event transport layer [33:00–37:00]

**What Kafka is.** A distributed, partitioned, replicated, append-only log. Producers write; consumers read. Unlike a traditional queue, messages aren't deleted on read — they're retained per the topic's retention policy, and multiple consumer groups can each read the same topic at their own pace.

**Kafka vs. its competitors [35:50–36:40]:**

| System | Shape | Best for |
|---|---|---|
| **Kafka** | "Fire hose in one direction" — high throughput, simple routing | Event streams at scale; single producer → many consumer groups |
| **RabbitMQ** | Message broker with complex routing (pub/sub, exchanges, bindings) | Lower volume but richer routing semantics |
| **Kinesis** | AWS-native Kafka-equivalent | Teams already deep in AWS |
| **Pulsar** | Newer, supports both queue and stream semantics | Multi-tenant use cases |

> "Kafka is more like a fire hose in one direction — it's like a big old river that you can't really divert. It's just like, here's my stream of events, now process them. And because of that architecture, it's really fast and can handle a lot of data. RabbitMQ doesn't have as much throughput but has more complex routing mechanisms — like pub/sub is a lot easier with Rabbit than with Kafka." [36:00]

**Core Kafka vocabulary** (introduced on slides across ~33:00–37:00):

- **Broker** — a Kafka server; a cluster is a set of brokers.
- **Topic** — a named stream of events (e.g. `clickstream`, `orders`, `fraud_events`).
- **Partition** — a topic is sharded into partitions; each partition is an ordered, immutable log.
- **Producer** — writes events to a topic; can choose the partition (by key-hash or explicitly).
- **Consumer** — reads events from a topic, tracking its own offset.
- **Consumer group** — multiple consumers coordinating: each partition goes to exactly one consumer in the group.
- **Offset** — the position of a consumer within a partition.
- **Retention** — how long Kafka keeps events after they're written (time-based or size-based).

Topology:

```mermaid
flowchart LR
    P1[Producer 1] --> T[(Topic: clickstream<br/>partitioned + replicated)]
    P2[Producer 2] --> T
    T --> C1[Consumer group A<br/>Flink job]
    T --> C2[Consumer group B<br/>Analytics sink]
    T --> C3[Consumer group C<br/>Archive to S3]
```

Each consumer group reads the same events independently at its own offset — one of Kafka's core design properties.

### 2.8 Side inputs — joining streaming events against static-ish dimensions [36:40–38:00]

A streaming-lesson-specific pattern the instructor flags:

> "You have another source called a dimensional source. Maybe what you're trying to do is you have your events coming in and you want that event to bring in some dimensional sources — like, you want to do some of that denormalization of your fact data where you want to bring in some different columns from your SCD [slowly-changing-dimension] table or whatever type of table. These are called side inputs. If you want to learn more about this, I would Google 'Flink side inputs' — that's going to be a way to look at how you can marry these two worlds." [36:41]

**When to use.** Enriching every event in a stream with reasonably static reference data (user profile, product catalog, geo lookup). You don't want to hit the external table on every event — you want the reference data cached inside the streaming job.

**Pitfall:** if the dimensional data changes faster than the cache refreshes, you stream stale enrichments. The cache-refresh interval is a design decision, not a default.

### 2.9 The Flink architecture — first look [40:00–48:00]

Lecture 1 introduces the Flink components on slides; the deep details land in Lecture 2 and the Labs. The picture:

```mermaid
flowchart TB
    JM[JobManager<br/>coordinates job<br/>schedules work<br/>handles checkpoints]
    TM1[TaskManager 1<br/>slots 1..N]
    TM2[TaskManager 2<br/>slots 1..N]
    TM3[TaskManager 3<br/>slots 1..N]
    K[(Kafka<br/>input)]
    S[(Sink<br/>e.g. Kafka, Iceberg)]

    K --> TM1
    K --> TM2
    K --> TM3
    TM1 --> S
    TM2 --> S
    TM3 --> S
    JM -.coordinates.-> TM1
    JM -.coordinates.-> TM2
    JM -.coordinates.-> TM3
```

- **JobManager** — the coordinator. Schedules tasks onto TaskManagers, manages checkpoints, handles failover.
- **TaskManager** — the worker process. Each TaskManager exposes a number of **task slots**; parallelism is set per operator.
- **Parallelism** — how many instances of each operator run in parallel. Set globally on the job or per-operator.
- **Checkpoints** — Flink's exactly-once guarantee. Periodic snapshots of all operator state, stored durably (S3, HDFS). On failure, the job resumes from the most recent checkpoint.

**Pitfall the instructor calls out (for batch teams new to streaming):**
> "If you're coming from Spark, parallelism is a static property of the job — it changes when the cluster changes. In Flink you often need to set it by operator, and rebalancing parallelism means rewriting state. Think about this up front, not at 2 AM in an incident." [46:00 paraphrase]

### 2.10 Streaming-only use-case examples [48:00–50:07]

Before closing Lecture 1, the instructor runs through worked examples of the streaming-only use cases from §2.3 to concretize them:

- **Uber surge pricing** — supply/demand needs event-driven rebalancing; minute-level is too slow when a concert lets out.
- **Airbnb availability** — double-bookings are a disaster; listing state must be propagated sub-second.
- **Netflix recommendations adaptive to the current session** — pure batch is fine for "What to Watch" but not for "continue watching"-style session context.
- **IoT / sensor anomaly detection** — industrial equipment failure needs to fire *before* the production line jams.

---

## 3. What this section does *not* cover (follow-up files)

Lecture 1 is conceptual. The hands-on work is in the chapters this file intentionally stops before:

- **Setup (50:07–57:08)** — Docker + Kafka + Flink environment, `docker-compose.yml`, connection strings.
- **Lab 1 (57:08–1:28:28)** — First Flink SQL streaming exercise against the DataExpert Kafka cluster (clickstream processing).
- **Lecture 2 (1:28:28–2:00:15)** — Event-time vs processing-time, watermarks, windowing (tumbling / sliding / session), state, exactly-once semantics.
- **Lab 2 (2:00:15–2:41:36)** — Second streaming exercise (likely windowed aggregations / session detection on clickstream).

Expect Flink SQL `CREATE TABLE … WITH (connector = 'kafka', …)` DDL, windowing SQL (`TUMBLE`, `HOP`, `SESSION`), and actual code in those sections — Lecture 1 itself has essentially no executable code on screen.

---

## 4. Decision framework — "should this be a streaming pipeline?"

The practical output of Lecture 1. Use this as a pre-flight checklist when a stakeholder says "real-time":

1. **What decision does the freshness enable?** If the answer is "checking the dashboard faster", streaming is probably not justified. If it's "block a fraudulent transaction", it is.
2. **How fast does the decision actually get made?** If nobody acts on the data until the morning standup, daily batch is fine.
3. **What's the cost of one day of staleness?** Multiply over a year. Compare to the engineering cost of building + operating a streaming job.
4. **Can micro-batch (hourly, 5-min) satisfy the need?** If yes, do that instead of streaming — it's ~10× easier to build and 10× easier to debug.
5. **Is the use case on the streaming-only list (§2.3)?** Fraud detection, HFT, user-facing live features, alerting. If yes, streaming is justified.
6. **Do you have ≥3 engineers who can operate streaming infra?** If only one person can debug the Flink job, you have a bus-factor problem larger than the latency problem.
7. **Is your data quality story compatible with an always-on pipeline?** Streaming rules out "stop the pipeline between A and B to run a quality check." If quality gates are load-bearing, strongly prefer micro-batch.

```mermaid
flowchart TD
    A["Stakeholder asks for 'real-time'"] --> B{"What decision<br/>does faster data enable?"}
    B -->|"Dashboard refresh"| N1["Daily batch is fine.<br/>Push back."]
    B -->|"Automated action<br/>(fraud, alert, pricing)"| C{"How fast does<br/>it need to act?"}
    C -->|"Hours is fine"| N2["Hourly batch.<br/>Cheaper. Simpler."]
    C -->|"Minutes is fine"| N3["Micro-batch (5 min).<br/>Best compromise."]
    C -->|"Seconds"| D{"Team has Flink<br/>expertise?"}
    D -->|"No"| N4["Build capability first<br/>before committing."]
    D -->|"Yes"| N5["Streaming (Flink + Kafka).<br/>Justified."]
```

---

## 5. Summary — concept → when to use it

| Concept | When to use it |
|---|---|
| Daily batch | Default choice. Dashboards, reports, ML features. 95% of requests. |
| Hourly batch | Stakeholder genuinely needs fresher data but can wait an hour. |
| Micro-batch (5 min) | Best compromise for "faster than hourly" with none of streaming's pain. |
| True streaming (Flink) | Only when the decision horizon is sub-minute (fraud, alerts, HFT, user-facing live features). |
| Kafka (fire-hose broker) | High-throughput event transport with multiple downstream consumer groups. |
| RabbitMQ | Lower throughput but richer routing (pub/sub, exchanges) — not this course's focus. |
| Topic / partition / offset / consumer group | Core Kafka mental model — how work gets sharded and how consumers track progress. |
| Side inputs in Flink | Enrich a streaming event with reference/dimensional data without hammering the source table. |
| JobManager / TaskManager / slots | Flink runtime shape — how parallelism and fault tolerance are organized. |
| Checkpoints | Flink's exactly-once guarantee; snapshot-and-recover pattern. |
| Integration tests for streaming | Treat jobs like long-running services; test replay behavior, not just one-shot inputs. |
| Data-quality gates in batch | Batch can stop between steps. Streaming can't. This alone disqualifies streaming for quality-gated pipelines. |

---

# Part 2 — Setup + Lab 1

Coverage: 1 frame every 4 s at 1024 px over 50:07–1:28:28 (575 frames). Dense enough to capture the `FlinkEnv` config, the `CREATE TABLE` DDL for the Kafka source, both sinks (Postgres + Kafka), the `INSERT INTO … SELECT …` statement, and the Flink UI's JobManager dashboard at runtime.

---

## 7. Setup (50:07–57:08) — getting Flink + Kafka running locally

Seven minutes of "run these commands." The instructor walks through the exact sequence. On-screen repo is `data-engineer-handbook`; the boot-camp-specific folder is `bootcamp/materials/apache-flink-training`.

### 7.1 Prerequisites on the host

- **Docker** + Docker Compose (this is what runs Flink locally).
- **Postgres from Week 1 already up.** The lab expects the week-1/week-2 Postgres container running — it's the sink for Lab 1's processed events.
  > "Make sure you have the week one and two database running in Postgres, otherwise this is not going to work. And you don't — also make sure to pull for the latest version of this repo, because this repo used to be coupled with its own Postgres image, but I don't think that that's important. Just having this be just Flink is the way to go." [57:26]
- **Git clone** the `data-engineer-handbook` repo: HTTPS, SSH, or zip — "doesn't really matter" [50:24].

### 7.2 Credentials and `flink.env`

The lab's `example.env` is copied to `flink.env` and filled in with a few external secrets:

1. **Kafka credentials** — from the "Flink Lab Setup" PDF at `bootcamp.techcreator.io/lessons/flink-lab-setup`. Copy `web_traffic_key` and `web_traffic_secret` into `flink.env`.
2. **IP-to-location API key** — free key from `ip2location.io`. The lab uses this to geocode visitor IPs during enrichment. Optional: "The code will work without this, but it'll be a lot cooler if you put it in." [58:15]
3. **Kafka broker URLs** — already filled in `example.env` for the DataExpert-hosted cluster.
4. **Postgres connection** — username/password/host for the week-1/2 Postgres.

**Pitfall the instructor calls out [51:22]:**
> "Please make sure to not publish any of these keys in any public repo, because otherwise Confluent will get very angry at me."

Treat `flink.env` as a secrets file — `.gitignore` it, don't commit.

### 7.3 Initialize the Postgres sink table

Before starting Flink, run the SQL at `flink/src/main/resources/init.sql` (or the equivalent path) against the week-1/2 Postgres. It creates the `processed_events` table that the Flink job will sink into.

> "You need to take this SQL and then run this SQL. OK, this SQL just ran. You need to do this in order to get Postgres to actually be able to collect the data." [55:45]

### 7.4 Start the Flink cluster

```bash
make job
```

which under the hood runs the project's `docker-compose up` and then submits the Flink job. Expected console output on success:

```
docker compose up …
Creating kafka-stream-with-flink …
Loading in the Postgres …
Job has been submitted with job ID <uuid>
```

### 7.5 Verify the Flink UI

Open **`http://localhost:8081`** — this is the Flink JobManager web UI.

- You should see one running job in the list.
- Clicking into it shows the `processed_events` operator graph (source → enrichment → sinks).

### 7.6 End-to-end sanity check

Query the Postgres sink table to confirm data is actually landing:

```sql
SELECT * FROM processed_events;
```

> "If there's actual data in here, then that is a good sign that you did the right thing." [56:58]

If this returns rows, setup is complete. If not: the most common failure points are (a) `flink.env` has a wrong value, (b) the week-1 Postgres isn't actually running, (c) the `init.sql` wasn't run against the right database.

```mermaid
flowchart LR
    K[(Kafka cluster<br/>DataExpert-hosted<br/>topic: boot_camp_events)] --> F[Flink job<br/>running in<br/>local Docker]
    F --> PG[(Postgres sink<br/>table: processed_events<br/>week-1/2 container)]
    UI[Flink UI<br/>localhost:8081] -.observes.-> F
    ENV[flink.env<br/>Kafka creds<br/>IP2Location key<br/>Postgres creds] -.reads.-> F
```

---

## 8. Lab 1 (57:08–1:28:28) — first Flink SQL streaming job

Lab 1 is the core hands-on. The instructor walks through the project file-by-file, explaining every piece of configuration, then runs the job and shows what happens in the Flink UI and Postgres. Output: one Flink SQL job that reads web-traffic events from Kafka, enriches each row with geo-location via a UDF, and sinks to both Postgres (for storage) and a second Kafka topic (for downstream consumers).

### 8.1 The project shape

The Flink training project (`bootcamp/materials/apache-flink-training`) contains:

- `flink.env` — secrets + connection config (§7.2).
- `docker-compose.yml` — spins up a Flink JobManager + TaskManager, wired to read `flink.env`.
- `Makefile` — the `make job` entry point.
- `sql/init.sql` — Postgres DDL for the sink table (§7.3).
- `src/main/python/<script>.py` — the PyFlink script that defines the streaming SQL job.
- `keys/` — encrypted Kafka keystore + truststore files (referenced by the SSL config in the Kafka source DDL).

### 8.2 PyFlink job skeleton

The Python script does three things, in this order:

1. Create a `TableEnvironment` in streaming mode.
2. Register a Python scalar function (UDF) named `get_location` that takes an IP address and returns a country/region string via the IP2Location API.
3. Issue Flink SQL statements — `CREATE TABLE` for one source and two sinks, then `INSERT INTO sink SELECT … FROM source` to wire them together.

> "This is where we actually go and define our table. And you'll see: OK, our table name is events — and this is something that we have to call it events because that's what I called it when I set everything up." [01:04:35]

### 8.3 UDF — `get_location` scalar function [01:03:44–01:04:05]

**Definition.** A Flink scalar function, implemented in Python, registered with the Flink SQL runtime. Takes an IP string; returns the geocoded country.

**When to use.** Enriching rows with external-API lookups. Flink SQL alone can't call external HTTP APIs — you register a Python UDF to do it and then call the UDF from SQL like any other scalar.

Rough shape (paraphrased from frame content):

```python
from pyflink.table.udf import udf
from pyflink.table import DataTypes
import requests
import os

@udf(result_type=DataTypes.STRING())
def get_location(ip_address: str) -> str:
    api_key = os.environ["IP_CODING_KEY"]
    response = requests.get(
        f"https://api.ip2location.io/?key={api_key}&ip={ip_address}"
    )
    return response.json().get("country_code")

t_env.create_temporary_function("get_location", get_location)
```

**Pitfall:** scalar UDFs run one row at a time and call the external API once per row. At scale you'd want an async I/O operator or a cache. Fine for a lab, not fine for production volume.

### 8.4 Source table — Kafka connector with watermark [01:04:08–01:09:45]

The key DDL. Instructor flags this is the most complex piece because of SSL config + watermarks + the Kafka connector's `WITH` clause.

```sql
CREATE TABLE events (
    url                STRING,
    referrer           STRING,
    user_agent         STRING,
    host               STRING,
    ip                 STRING,
    headers            STRING,
    event_timestamp    STRING,
    window_timestamp   AS TO_TIMESTAMP(event_timestamp, 'yyyy-MM-dd HH:mm:ss.SSS'),
    WATERMARK FOR window_timestamp AS window_timestamp - INTERVAL '15' SECOND
) WITH (
    'connector'                                 = 'kafka',
    'properties.bootstrap.servers'              = '<kafka-urls-from-env>',
    'topic'                                     = 'porcupine-78436.boot-camp-events',
    'properties.ssl.endpoint.identification.algorithm' = '',
    'properties.group.id'                       = 'porcupine-78436.boot-camp',
    'properties.security.protocol'              = 'SSL',
    'properties.ssl.truststore.location'        = '/opt/flink/keys/kafka.client.truststore.jks',
    'properties.ssl.truststore.password'        = '<password-from-env>',
    'properties.ssl.keystore.location'          = '/opt/flink/keys/kafka.client.keystore.jks',
    'properties.ssl.keystore.password'          = '<password-from-env>',
    'properties.ssl.key.password'               = '<password-from-env>',
    'scan.startup.mode'                         = 'latest-offset',
    'properties.auto.offset.reset'              = 'latest',
    'format'                                    = 'json'
);
```

The pieces the instructor explicitly walks through:

**The `window_timestamp AS TO_TIMESTAMP(...)` computed column.** Kafka JSON carries `event_timestamp` as a string; Flink needs a real `TIMESTAMP(3)` value for watermarks. The computed column does the conversion. Naming it `window_timestamp` up front (rather than shadowing `event_timestamp`) avoids the "post-TVF you can't reference event_time anymore" trap discussed in Lab 2a (§17.4).

> "In Kafka, the event time is actually a string, but we want to turn it into a timestamp — and this is the pattern that the timestamp needs." [01:04:54]

**The `WATERMARK FOR window_timestamp AS window_timestamp - INTERVAL '15' SECOND` clause.**
> "Watermark — this is giving it that 15-second window I was talking about. This will fix the ordering of events that are within a 15-second window." [01:05:26]

This declares: "late events up to 15 s after the watermark are OK — reorder them into event-time order. Events that arrive later than that can be dropped or routed to a late-data side output." This is the core mechanism that lets Flink SQL give you deterministic windowed results over an unordered stream. (Details in Lecture 2.)

**The `WITH (...)` connector block** — 13 separate properties. Key ones:

| Property | What it does |
|---|---|
| `connector = 'kafka'` | Tells Flink to use its Kafka connector. Swap to `'rabbitmq'` for RabbitMQ, `'jdbc'` for a JDBC source. Flink is agnostic to the source type. |
| `properties.bootstrap.servers` | Comma-separated list of Kafka broker URLs. |
| `topic` | The Kafka topic to consume. In this lab: `porcupine-78436.boot-camp-events` (the `porcupine-78436` prefix is Heroku Kafka's tenant-prefix artifact). |
| `properties.group.id` | The Kafka consumer group. "You can think of this as like a schema — it's kind of that higher-level grouping." [01:08:00] |
| `properties.security.protocol = 'SSL'` | Enable TLS. |
| `properties.ssl.truststore.location` + `*.password` | Keystore/truststore files in `keys/` — Heroku-Kafka's auth mechanism. |
| `properties.ssl.endpoint.identification.algorithm = ''` | Empty string is intentional — "there's like this weird bug if that happens" [01:07:40]. |
| `scan.startup.mode = 'latest-offset'` | On first startup, start reading from the latest offset (don't replay history). |
| `properties.auto.offset.reset = 'latest'` | Kafka-client passthrough; mostly redundant with `scan.startup.mode`. On checkpointed restart Flink resumes from the checkpointed offsets regardless of this setting — it only matters for restarts with no prior checkpoint. |
| `format = 'json'` | Parse each Kafka message value as JSON into the declared column schema. |

> "So you know how someone was saying at the beginning of this lab — 'Are Kafka and Flink connected?' They are not. And you'll see this because you see the `connector` here is `kafka`. And if we were using Rabbit, you could also do `rabbitmq` here. Or this can also be `jdbc` — which is the Java Database Connector — so you can actually have Flink also read from Postgres or from another relational database. Flink can pretty much read from wherever the hell you want it to read from." [01:06:00]

**Pitfall #1:** the `TO_TIMESTAMP` pattern string must match the Kafka payload exactly — a mismatched format produces NULL timestamps on every row, the watermark never advances, and the job silently processes nothing.

**Pitfall #2:** `scan.startup.mode = 'earliest-offset'` will replay the *entire* retained topic from the beginning on every fresh start. Great for backfills; disastrous if your retention is 7 days and you just wanted to sanity-check the pipeline.

### 8.5 Sinks — Postgres JDBC + Kafka [01:09:45–01:18:00]

Two sinks. The job writes each enriched event to both.

**Sink 1 — Postgres (via JDBC):**

```sql
CREATE TABLE processed_events (
    ip             STRING,
    event_timestamp TIMESTAMP(3),
    referrer       STRING,
    host           STRING,
    url            STRING,
    geodata        STRING
) WITH (
    'connector'  = 'jdbc',
    'url'        = 'jdbc:postgresql://<host>:5432/<db>',
    'table-name' = 'processed_events',
    'username'   = '<from-env>',
    'password'   = '<from-env>',
    'driver'     = 'org.postgresql.Driver'
);
```

**Sink 2 — Kafka (a downstream topic):**

```sql
CREATE TABLE process_events_kafka (
    ip              STRING,
    event_timestamp STRING,
    referrer        STRING,
    host            STRING,
    url             STRING,
    geodata         STRING
) WITH (
    'connector'                    = 'kafka',
    'properties.bootstrap.servers' = '<kafka-urls>',
    'topic'                        = 'porcupine-78436.processed-events',
    'properties.security.protocol' = 'SSL',
    -- (same SSL block as the source)
    'format'                       = 'json'
);
```

**Naming note:** the Flink *table alias* is `process_events_kafka` (no "-ed"), but the underlying Kafka *topic* is `porcupine-78436.processed-events` (with "-ed"). Lab 2a reads from this same topic using the same `process_events_kafka` alias, so the two jobs agree on the name.

**Why two sinks?** This is a common streaming shape:
- **Postgres** = queryable state for analysts and ad-hoc SQL ("show me the last hour of events").
- **Downstream Kafka topic** = feeds the *next* streaming job in the pipeline. Streaming pipelines chain through Kafka the way batch pipelines chain through tables.

### 8.6 The `INSERT INTO … SELECT …` — the actual job [01:18:00–01:22:00]

The SQL that wires source to sinks:

```sql
INSERT INTO processed_events
SELECT
    ip,
    window_timestamp AS event_timestamp,
    referrer,
    host,
    url,
    get_location(ip) AS geodata
FROM events;
```

And a second one for the Kafka sink (same projection, targeting `process_events_kafka`). In Flink SQL, each `INSERT INTO` is a separate streaming pipeline; launching both means the job graph has two parallel branches consuming from the same `events` source.

> "We're going to run this — and what this is going to do is it's going to insert into processed events, select IP, event_timestamp, referrer, host, URL, get_location(IP) as geodata. So this is the enrichment step — this is where we actually call the UDF for every row." [~01:18:30 paraphrase]

### 8.7 Watching it run in the Flink UI [01:22:00–01:28:00]

Once `make job` kicks off the submission, the Flink UI at `localhost:8081` shows:

- **Job graph** — source operator → select/map (with UDF) → two sinks. Each node annotated with parallelism and current bytes/records.
- **Records received / records sent** — should tick up if the Kafka topic is producing.
- **Backpressure indicators** — green (OK), yellow, red (upstream is producing faster than this operator can keep up). The instructor demonstrates what red backpressure looks like:

> "You'll see our back-pressure and the busyness of our job. And the Kafka one is the same way — it's just maxed out, trying to struggle through it. And eventually it will be essentially go from 100% to 0% because it's just going to finish everything and it will have processed everything." [01:27:30]

**Pitfall:** if you see persistent red backpressure on the sink, the sink is the bottleneck. Postgres JDBC inserts are row-at-a-time unless you tune `sink.buffer-flush.max-rows` / `sink.buffer-flush.interval` — default is conservative.

### 8.8 Confirming data in Postgres [01:27:55–1:28:28]

After the job has been running for a minute:

```sql
SELECT * FROM processed_events;
-- should have a lot more than 50 rows
SELECT DISTINCT geodata FROM processed_events;
-- → US, India, Great Britain, Canada, Ireland, Japan, … ~44 distinct countries
-- Some rows have NULL — those IPs didn't geocode correctly
```

> "Oh yeah, look at that, look at that — there's a lot more than 50 now. So now we have we have our US, we have India, Great Britain, Canada, whatever IE is, Japan — all these different countries here. Some didn't even — you have null here so that means some of these IP addresses didn't geocode correctly, or they have like a null. There's 44 different [countries]." [01:28:10]

At this point the lab is validated end-to-end: Kafka → Flink (with watermark + UDF enrichment) → Postgres.

### 8.9 Back-pressure discussion — a real production concern [01:26:33–01:27:40]

The instructor pauses to make the conceptual point:

> "Watermarks essentially add a little bit more latency to the data so that we don't out-of-memory and so that we can process all the data that's coming in. This can happen if your data set goes very viral, or if you get a lot of hits — it's very spiky. You get some spiky data sets because you can't necessarily manage that yourself. You can't just be like 'Oh, I'm going to stand up more Flink machines.' Obviously you can set the parallelism and have distributed compute with Flink as well, but you have to pick the number of machines ahead of time, and you don't know how much data is going to come in." [01:26:33]

**The capacity planning problem for streaming, stated clearly:** unlike a batch job where you can size the cluster to the data once you see the data, streaming requires you to *pre-commit* to a parallelism. Flink handles bursts within a parallelism setting via back-pressure; beyond that you either drop data or OOM.

### 8.10 Lab 1 summary — concept → when to use it

| Concept | When to use it |
|---|---|
| `make job` / `docker-compose up` | Spin up a Flink cluster locally for development. Production would use a managed Flink (Ververica, Confluent, AWS Kinesis Data Analytics) or Kubernetes. |
| `localhost:8081` Flink UI | First place to look when a job isn't behaving — shows job graph, backpressure, watermark state, checkpoints. |
| PyFlink scalar UDF | Enrich rows with Python logic or external API calls that Flink SQL can't express natively. |
| `CREATE TABLE … WITH (connector = 'kafka', …)` | Declare a Kafka topic as a queryable Flink SQL table. |
| `WATERMARK FOR ts AS ts - INTERVAL '<N>' SECOND` | Tolerate up to N seconds of out-of-order event arrivals; rows later than that are late data. |
| `TO_TIMESTAMP(string, pattern)` computed column | Convert string timestamps (common in JSON Kafka payloads) into real `TIMESTAMP` values that watermarks can use. |
| `scan.startup.mode = 'latest-offset'` | Start fresh — don't replay historical topic data. Flip to `earliest-offset` for backfills. |
| `INSERT INTO jdbc_sink SELECT … FROM kafka_source` | The minimal Flink SQL streaming pipeline: Kafka → transform → Postgres. Each `INSERT` is a separate pipeline. |
| Dual-sink pattern (Postgres + Kafka) | Give analysts a queryable store *and* feed the next streaming job downstream. |
| `.gitignore flink.env` | Never commit API keys, Kafka passwords, or keystore contents. |
| Backpressure monitoring | Red backpressure = your sink or transform is the bottleneck. Fix with parallelism, batching, or async I/O. |

---

# Part 3 — Lecture 2

Coverage: 1 frame every 4 s at 1024 px over 1:28:28–2:00:15 (477 frames). Lecture 2 is a mix of slides + whiteboard-style diagrams. Lots of conceptual density; no executable code on screen. Core topics: the real website architecture driving the lab's Kafka topic, Lambda vs Kappa architecture, WebSockets, and the full Flink windowing taxonomy with late-data handling.

---

## 10. Under-the-hood — what was actually producing the Kafka events [1:28:28–1:40:15]

Lecture 2 opens with a reveal: the `boot-camp-events` Kafka topic Lab 1 consumed from isn't synthetic. It's the live event stream from the instructor's actual production website (`dataexpert.io` / `bootcamp.techcreator.io`).

> "I wanted to talk a little bit today about what is actually going on underneath the hood of — like you saw how on Tuesday we have this Kafka thing that you hit a website and then data just shows up in Kafka. So I wanted to kind of explain more in detail of like — this right here is the architecture of my entire website." [1:30:25]

### 10.1 End-to-end event flow

```mermaid
flowchart LR
    U[User / Student<br/>visits dataexpert.io] --> HI[HTTP Interceptor<br/>middleware]
    HI -->|pass-through| EX[Express.js server<br/>dataexpert.io]
    HI -->|log request| KP[Kafka Producer]
    KP --> KT[(Kafka topic:<br/>boot-camp-events)]
    KT --> FL[Flink job<br/>windowed aggregations<br/>enrichment]
    FL --> KT2[(Kafka topic:<br/>processed-events)]
    FL --> PG[(Postgres<br/>analytical store)]
    KT2 --> WS[WebSocket server]
    WS -.real-time push.-> DB[Live dashboard<br/>in the user's browser]
```

**The interceptor pattern [1:31:10–1:33:45]:**

> "If I want to go to `dataexpert.io`, what happens is it gets that request — gets intercepted. There's this HTTP Interceptor and what that does is it just looks at the request and then it logs it down to Kafka, and then it also just passes it forward. So `dataexpert.io` can then determine what to do with that request after it hits the server… but when that request gets logged down, it goes to a Kafka producer, and then that Kafka producer writes to the Kafka topic." [1:31:06]

**Pitfall:** the interceptor must be a pass-through, not a gate. If Kafka is down, the interceptor must still forward the HTTP request — logging failures cannot break the user-facing website.

### 10.2 Why this architecture matters — the "closed-loop data product" pattern [1:38:00–1:40:13]

The key insight the instructor emphasizes: once processed events land back on a Kafka topic (`processed-events`), they can drive a **live feature** on the very website that produced them.

> "There's like a loop here — you can go around in circles as many times as you want. And that's the whole idea of a closed loop system is very powerful. So this is kind of the idea behind data products." [1:40:00]

**Example closed loop:** user visits → interceptor logs click → Flink aggregates clicks per 1-minute window → result lands in `processed-events` Kafka topic → WebSocket server pushes the aggregate to all live dashboard viewers → dashboard updates in real time.

**When to use:** any time a user-visible feature depends on aggregated data about all users' current activity (live counters, trending-now lists, "X people are reading this article right now").

### 10.3 WebSockets — two-way browser/server communication [1:40:13–1:41:11]

**Definition.** A persistent TCP connection between browser and server that supports messages in **both directions** without new HTTP requests.

**When to use.** When the server needs to *push* updates to the client — rather than the client polling.

> "Generally speaking, when you are building a website, you have your client and your server, and the client always asks the server for more data. The client almost always initiates the request. And if the server gets new data… the client usually has to ask for that new data even if the server knows it's got it. That's how normal HTTP works. So if you want to have more of that two-way communication where the server can send stuff to the client as well, then you have to do this thing called a WebSocket." [1:40:29]

Plain HTTP:
```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    C->>S: GET /data
    S->>C: {data}
    Note over C,S: Connection closes
    C->>S: GET /data (poll)
    S->>C: {data}
```

WebSocket:
```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    C->>S: HTTP Upgrade
    S->>C: 101 Switching Protocols
    Note over C,S: Persistent connection
    S->>C: {event 1}
    S->>C: {event 2}
    C->>S: {action}
    S->>C: {event 3}
```

**Pitfall:** WebSocket connections are stateful on the server. If the server restarts, every connected browser gets dropped. Plan for reconnection logic on the client and for sticky sessions / message replay on the server.

---

## 11. Lambda vs Kappa — the two streaming architectures [1:41:11–1:46:00]

The lecture's single biggest architectural debate. Two schools of thought on how to marry batch and streaming.

### 11.1 Lambda Architecture

**Definition.** Two parallel pipelines: one batch (correct, late), one streaming (fast, approximate). Downstream queries merge the two — use streaming for the freshest data, batch for historical corrections.

```mermaid
flowchart LR
    S[(Source)] --> BP[Batch pipeline<br/>daily]
    S --> SP[Streaming pipeline<br/>real-time]
    BP --> BS[(Batch serving layer<br/>source of truth)]
    SP --> SS[(Speed layer<br/>last few minutes)]
    BS --> Q[Query: merge]
    SS --> Q
```

**When to use.** When you need both low latency *and* eventual correctness, and can tolerate two implementations of the same logic.

> "So how Lambda works is that you just have both — you double the code. That's the big pain of the Lambda architecture… but you get a little bit of niceness from like the data is correct at some point. This is why most companies — Facebook, Netflix, Airbnb — any of them that want to be as correct as possible, they use Lambda architecture to solve that problem." [1:42:17]

**Pitfall — "you double the code" [1:42:41]:** the batch pipeline and the streaming pipeline both compute the same metrics, which means every bug fix, schema change, and business logic tweak has to be made twice — and the two sides inevitably drift apart, producing slightly different numbers. This is the central operational cost of Lambda.

### 11.2 Kappa Architecture

**Definition.** One pipeline — streaming only. Everything comes through Kafka; batch workloads are reimplemented as streaming jobs over replayable Kafka topics. Backfills work by seeking to an earlier Kafka offset and replaying.

```mermaid
flowchart LR
    S[(All sources)] --> K[(Kafka<br/>long retention)]
    K --> SP[Streaming pipeline]
    SP --> T[(Target)]
    K -.replay for backfill.-> SP
```

**When to use.** When you can tolerate streaming as your sole execution model — typically because Kafka is already the central bus and your team is deep on Flink.

> "Kappa architecture is where they say you should just stream everything. You source everything from Kafka, and backfills work by replaying. One of the things that is very painful about Kappa architecture is those kind of back-fills — that's why Lambda architecture exists, to kind of minimize that." [1:44:00]

**The poster child [1:45:45]:**
> "Like the company — the poster child of Kappa architecture is Uber because they're essentially 100% real-time."

**Pitfall:** replaying a 90-day backfill through Kafka requires either (a) 90 days of topic retention (expensive) or (b) a separate archive in a data lake with a different code path (which reintroduces Lambda). Most teams that claim Kappa actually have a sneaky lake path for backfills.

### 11.3 Which one does the instructor recommend?

> "I've almost exclusively worked with Lambda architecture throughout my career. So Kappa architecture is mostly from reading." [1:41:40]

> "I am starting to be more open-minded about moving from Lambda architecture to Kappa architecture — at least for certain [use cases]." [1:45:14]

**Takeaway:** Lambda is the status quo at most big companies and is what the instructor defaults to. Kappa is increasingly viable as Kafka retention gets cheaper and teams get more Flink-fluent. Neither is universally right — the decision depends on your backfill cadence, storage budget, and team expertise.

---

## 12. Flink windowing — the full taxonomy [1:48:36–1:58:59]

The deepest technical section of Lecture 2. Flink has two orthogonal window categories: **count-driven** and **time-driven**. Time-driven subdivides into **tumbling**, **sliding**, and **session**.

> "There are essentially two types of windows in Flink. You have a count window, and then you have time-driven windows. Those are going to be the two different ways that you can define a window in Flink, and you can think of this as kind of like `GROUP BY` or like a window function in SQL — it's kind of like that but different." [1:48:44]

```mermaid
flowchart TD
    W[Flink windows] --> CW[Count-driven<br/>open → close on Nth event]
    W --> TW[Time-driven]
    TW --> TM[Tumbling<br/>fixed non-overlapping]
    TW --> SL[Sliding<br/>fixed overlapping]
    TW --> SE[Session<br/>gap-based]
```

### 12.1 Count windows [1:49:29–1:51:39]

**Definition.** A window that opens on the first event and closes after **N** events. Always keyed (one window per key — e.g. per user).

**When to use.** **Funnel analytics.** When the number of steps in a process is known and fixed.

> "Count windows are very powerful for funnel analytics, because funnel analytics often have a fixed number of events. For example, the notification funnel at Facebook was: generated, sent, delivered, opened, clicked, downstream action — like I know seven, something like that." [1:50:40]

**Pitfall — the window might never close on its own:**
> "The number of events may never come. Say you're like 'I want 50 events to come' and then someone does three and then they never do the other 47. It's like — OK, that window doesn't stay open forever. So you have to specify a timeout. It might be 10 minutes or an hour or some sort of timeout that makes sense for your use case, and then that will close the window even if the number of events has not happened." [1:50:10]

**Always pair count windows with a timeout.** Otherwise partial funnels accumulate state forever.

### 12.2 Tumbling windows [1:51:39–1:53:50]

**Definition.** Fixed-size, non-overlapping time buckets (e.g. every 5 minutes). Each event belongs to exactly one window.

```
00:00    00:05    00:10    00:15    00:20
  |========|========|========|========|
   window1  window2  window3  window4
```

**When to use.** The **default** choice. Use this for per-minute/per-hour aggregates: counts, sums, averages — anything that maps to a `GROUP BY time_bucket`.

> "Tumbling windows are going to be a lot more commonly used than sliding windows. Sliding windows have a very specific use case — it's not as much for general-purpose." [1:57:08]

**Flink SQL form:** `TUMBLE(TABLE src, DESCRIPTOR(event_time), INTERVAL '5' MINUTES)` — used inside a `FROM TABLE(...)` clause. (Modern Table-Valued Function form. The older `GROUP BY TUMBLE(event_time, INTERVAL '5' MINUTE)` grouped-window-function syntax is deprecated since Flink 1.13 — prefer the TVF.)

### 12.3 Sliding windows [1:53:50–1:57:13]

**Definition.** Fixed-size windows that overlap — advance by a slide step smaller than the window size. An event may belong to multiple windows.

```
00:00    00:05    00:10    00:15    00:20
  [-----window1-----]
       [-----window2-----]
            [-----window3-----]
```

**When to use.** When you want smoother rolling aggregates, or when the edges of fixed windows create artifacts you need to detect.

**The instructor's Facebook daily-active-user story [1:55:01–1:56:52]** — the canonical example:

> "When you have a user that starts their session at 11:58 at night — 2 minutes before midnight — and it goes to 2 minutes after midnight, it's a 4-minute session. Do they count as daily active on both days? It's one session. It's only really one continuous use and it's not very long on either side. So is that actually daily active for both days? That's one of those edge cases around midnight. The sliding window was useful because it showed us just how many people we were essentially double-counting when we picked that time. We also did this crazy analysis where we were like OK, what if we used a different time zone — what if we didn't use UTC — and we showed that you can actually change the number of daily active users by an upward of 7 or 8% just by changing the 24-hour period that you pick, because of this fact of people who have these short sessions that are overlapping with UTC midnight." [1:55:32]

**Flink SQL form:** `HOP(TABLE src, DESCRIPTOR(event_time), INTERVAL '1' MINUTE, INTERVAL '15' MINUTE)` — slide every 1 min over 15-min windows. (TVF form; used inside `FROM TABLE(...)`.)

**Pitfall:** sliding windows multiply state. A 1-hour window that slides every minute means every event is in 60 windows simultaneously. Memory blows up fast.

### 12.4 Session windows [1:57:13–1:59:12]

**Definition.** Gap-based windows. A window opens on the first event, extends as long as another event arrives within a configurable gap, and closes after the gap elapses with no new events.

```
event event event ... (1 min silence) ... event event ...
|----session 1----|                       |--session 2--|
```

**When to use.** User-session detection on clickstream data. "How long was this user active?"

> "Usually the gap is configurable — maybe it's one minute, or however much of a gap you're expecting from your users when they're navigating the website." [1:59:03]

**Flink SQL form:** `SESSION(TABLE src, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)`. (TVF form, available since Flink 1.17; used inside `FROM TABLE(...)`.)

**Pitfall:** one very-active user can hold a session open for hours, accumulating state. Pair session windows with a max-session-duration safeguard.

### 12.5 Summary of window types

| Window type | Opens on | Closes on | Best for |
|---|---|---|---|
| Count | First event per key | Nth event, or timeout | Funnel analytics with known-length funnels |
| Tumbling | Fixed interval boundary | Next interval boundary | Default choice — time-bucketed aggregates |
| Sliding | Fixed interval boundary, overlapping | Window-size later | Rolling aggregates; detecting edge-artifact bias |
| Session | First event per key | Gap of inactivity | User session boundaries |

---

## 13. Late data — watermarks vs. allowed-lateness [1:59:12–2:00:15]

Two mechanisms, chosen by *how late* the data can be.

**Watermark** — for data that arrives within seconds of its event time. The source table's `WATERMARK FOR window_timestamp AS window_timestamp - INTERVAL '15' SECOND` from Lab 1 (§8.4) is this mechanism. Events up to 15 s late are buffered and reordered into the correct window.

**Allowed lateness** — for data that arrives minutes late. The window stays open past the watermark, and the computation emits an updated result when late events land.

> "You have two ways to deal with out-of-ordered or late-arriving events. If it's a little bit late then watermarking is going to be good — if it's late on the order of a couple seconds, usually Watermark is going to be great. If it's late on the order of minutes, then allowed lateness is going to be great." [1:59:32]

The analogy the instructor uses [1:59:55]:

> "It's very similar to — you know, when you have a Zoom call with someone, usually if you're less than 5 minutes late you just don't say anything and you go into the Zoom call and act as if you're on time. But if you're more than 5 minutes late, you usually want to text them like 'yo, I'm a little bit late' so that they aren't just sitting around like 'what the hell's going on.' Flink has the same sort of idea."

**Decision heuristic:**

| How late is the data? | Use | Flink API |
|---|---|---|
| Milliseconds to seconds | Watermark | SQL: `WATERMARK FOR window_timestamp AS window_timestamp - INTERVAL '15' SECOND` |
| Minutes | Allowed lateness | **Table API (not SQL):** `.window(...).allowedLateness(Time.minutes(5))` — OR — SQL via config: `table.exec.emit.late-fire.enabled = 'true'` + `table.exec.emit.late-fire.delay = '5 min'` |
| Hours or more | Batch reprocessing — streaming isn't the right tool | n/a |

**Important:** Flink SQL has **no `ALLOWED_LATENESS` keyword**. Allowed lateness is available only in:
- The **Table API** (Python/Java/Scala): `.window(...).allowedLateness(Time.minutes(N))` chained on the window.
- The **DataStream API**: `WindowedStream.allowedLateness(Time.minutes(N))`.
- **Flink SQL config keys** (not a clause in the query): `table.exec.emit.late-fire.enabled` + `table.exec.emit.late-fire.delay` (and the `early-fire` counterparts).

Historical behavior: without any of these configured, Flink SQL simply *drops* events arriving after the watermark.

**Pitfall:** raising the watermark interval "just to be safe" delays all window emissions by that much. A 15-minute watermark means every window waits 15 minutes before it can close — defeating much of the reason to be streaming in the first place. Tune watermarks to the 95th percentile event-arrival skew, not the worst case.

---

## 14. Summary of Lecture 2 — concept → when to use it

| Concept | When to use it |
|---|---|
| HTTP Interceptor + Kafka producer | Log every inbound request into a stream without blocking the user-facing server. |
| Closed-loop data product | User-visible live feature fed by aggregations of the same users' activity — needs streaming end-to-end. |
| WebSocket | Server-initiated push to the browser. Live dashboards, chat, notifications. |
| **Lambda architecture** | Default at most big-tech companies. Batch for correctness + streaming for latency. Accept the 2× code cost in exchange for eventual correctness. |
| **Kappa architecture** | Team is Kafka-native, all sources already go through Kafka, backfills are rare. Uber is the poster child. |
| Count window + timeout | Fixed-length funnel analytics (signup funnel, purchase funnel, notification funnel). |
| Tumbling window | Default time-bucketed aggregates. Most streaming aggregations are this. |
| Sliding window | Rolling averages, detecting edge-of-window artifacts (e.g. DAU sensitivity to midnight cutoff). |
| Session window | User-session detection on clickstream — inactivity gap defines the boundary. |
| Watermark | Tolerate sub-minute out-of-order arrivals. Tune to 95th percentile, not worst case. |
| Allowed lateness | Tolerate minutes-late data. **Not a SQL keyword** — use Table API `.allowedLateness(Time.minutes(N))` or SQL config `table.exec.emit.late-fire.*`. |
| Lambda's "double-code" trap | Every bug fix and schema change lives in both the batch and streaming pipelines — expect drift over time. |
| WebSocket reconnection logic | Always build it. Stateful connections break on every server deploy. |
| Closed-loop feedback isolation | An interceptor must pass through even when Kafka is down — logging failures cannot break the website. |

---

# Part 4 — Lab 2a

Coverage: 1 frame every 4 s at 1024 px over 2:00:15–2:20:45 (308 frames). Lab 2a is the first half of Lab 2 — the instructor pivots from concepts to code: builds a **second Flink SQL job** (the "aggregation job") that reads the `processed-events` Kafka topic produced by Lab 1 and performs a **tumbling window** aggregation. This section walks the `Makefile` wiring, the new `aggregation_job.py` script, the required SQL DDL for a tumbling window, and the live debugging that happens when Flink SQL semantics trip him up.

---

## 16. Setting up the aggregation job (2:02:05–2:04:30)

### 16.1 Where Lab 2 continues from Lab 1

Lab 1 produced **two** outputs: Postgres + a downstream Kafka topic (`processed-events`). Lab 2 uses that second output as its *input* — chaining one Flink job into the next through Kafka is exactly the Kappa/streaming-composition pattern from Lecture 1.

> "With Flink, you saw in the job folder we had this `start_job` which we actually still want to work with because it dumps to Kafka. We have this write-to-Kafka, and this will allow us to have another job that reads from this — and that will make it so that we can aggregate on other things too, like we can aggregate along country as well, and we can build some kind of tumbling windows around that kind of stuff." [02:02:16]

### 16.2 Extending the `Makefile`

The repo's Makefile already has a `make job` target for Lab 1 (the `start_job.py` from Lab 1). Lab 2 adds a second target called `window_job` (aliased as `aggregation_job` after the script name):

```makefile
# Existing Lab 1 target (start_job.py)
job:
	docker compose exec jobmanager ./bin/flink run --python /opt/flink/job/start_job.py --pyFiles /opt/flink/job -d

# New Lab 2 target
aggregation_job:
	docker compose exec jobmanager ./bin/flink run --python /opt/flink/job/aggregation_job.py --pyFiles /opt/flink/job -d
```

(The instructor pastes the new Makefile block into the chat so participants can copy it verbatim [02:03:55].)

### 16.3 Two jobs running concurrently

With both `make job` and `make aggregation_job` launched, the Flink cluster runs **two independent jobs** in parallel:

```mermaid
flowchart LR
    K1[(Kafka: boot-camp-events)] --> J1[Job 1: start_job<br/>Lab 1 pipeline<br/>enrich + dual-sink]
    J1 --> PG1[(Postgres: processed_events)]
    J1 --> K2[(Kafka: processed-events)]
    K2 --> J2[Job 2: aggregation_job<br/>Lab 2 pipeline<br/>tumbling window]
    J2 --> PG2[(Postgres: processed_events_aggregated)]
```

**Pitfall** the instructor hits live [02:10:06]: when you modify `aggregation_job.py` and want to pick up the change, `make aggregation_job` alone doesn't reload the code — Docker has the old version cached. The fix is `make down` then `make up` before re-running `make job` + `make aggregation_job`.

> "I think we actually have to kill the other job real quick because we need to do `make down` — because we need to get the new updates into the aggregation job. So `make down`, `make up`, so we can get the actual job running here." [02:10:06]

---

## 17. The aggregation job script (2:04:30–2:09:10)

### 17.1 Source table — consuming the `processed-events` Kafka topic

`aggregation_job.py` opens by re-declaring the Kafka-source table, now pointed at the **output** topic from Lab 1:

```sql
CREATE TABLE process_events_kafka (
    ip              STRING,
    event_timestamp STRING,
    referrer        STRING,
    host            STRING,
    url             STRING,
    geodata         STRING,
    window_timestamp AS TO_TIMESTAMP(event_timestamp, 'yyyy-MM-dd HH:mm:ss.SSS'),
    WATERMARK FOR window_timestamp AS window_timestamp - INTERVAL '15' SECOND
) WITH (
    'connector'                    = 'kafka',
    'properties.bootstrap.servers' = '<kafka-urls>',
    'topic'                        = 'porcupine-78436.processed-events',
    'properties.security.protocol' = 'SSL',
    -- (same SSL block as in Lab 1 §8.4)
    'scan.startup.mode'            = 'latest-offset',
    'format'                       = 'json'
);
```

Note three things:

1. **The Flink table name matches Lab 1's Kafka sink** — both labs use `process_events_kafka` (without "-ed") as the Flink alias, while the underlying Kafka topic is `porcupine-78436.processed-events` (with "-ed"). The instructor is explicit on this [02:04:35].
2. **`event_timestamp` is declared as `STRING`, not `TIMESTAMP(3)`.** When a Flink job writes a `TIMESTAMP(3)` column to a JSON Kafka topic, it's serialized as an ISO-8601 string; the consuming job has to parse it back with `TO_TIMESTAMP`.
3. **The watermark attaches to `window_timestamp` (the computed column), not `event_timestamp` (the raw STRING).** Watermarks can only be declared on `TIMESTAMP` columns. This is the naming convention that avoids the post-TVF trap in §17.4.

> "This create-processed-events-source — this needs to match the `start_job` which is called `process_events_kafka`. That's what we're going to actually call it." [02:04:35]

### 17.2 Sink table — the aggregation target

Pointed at a new Postgres table for the windowed aggregates:

```sql
CREATE TABLE processed_events_aggregated (
    event_hour  TIMESTAMP(3),
    host        STRING,
    referrer    STRING,
    num_hits    BIGINT,
    PRIMARY KEY (event_hour, host, referrer) NOT ENFORCED
) WITH (
    'connector'  = 'jdbc',
    'url'        = 'jdbc:postgresql://<host>:5432/<db>',
    'table-name' = 'processed_events_aggregated',
    'username'   = '<from-env>',
    'password'   = '<from-env>',
    'driver'     = 'org.postgresql.Driver'
);
```

**Why the composite primary key?** Because each row is the count of events per (time-bucket × host × referrer). All three dimensions are in the GROUP BY, so all three must be in the PK to avoid upsert collisions.

### 17.3 The tumbling-window aggregation SQL

The business logic of the whole job. Count events per `(host, referrer)` per 5-minute bucket:

```sql
INSERT INTO processed_events_aggregated
SELECT
    window_start AS event_hour,
    host,
    referrer,
    COUNT(*)     AS num_hits
FROM TABLE(
    TUMBLE(
        TABLE process_events_kafka,
        DESCRIPTOR(window_timestamp),
        INTERVAL '5' MINUTES
    )
)
GROUP BY window_start, window_end, host, referrer;
```

Four pieces the instructor walks through in detail:

- **`TUMBLE(TABLE <source>, DESCRIPTOR(window_timestamp), INTERVAL '5' MINUTES)`** — this is Flink SQL's Table-Valued Function (TVF) form for windowing. It adds three columns to each row: `window_start`, `window_end`, `window_time`. Note the descriptor column is `window_timestamp` — the computed `TIMESTAMP` column, not the raw `event_timestamp` STRING.
- **`GROUP BY window_start, window_end, host, referrer`** — grouping by the window boundaries + both categorical dimensions is how you get one aggregate row per (bucket × host × referrer).
- **`window_start AS event_hour`** — project the bucket's start timestamp as the output row's logical time.
- **The referrer column carries through** — the sink schema and the SELECT both include it, matching the PyFlink Table API version shown in Lab 2b (§21.3).

> "Now we have this `tumble over`, and this is going to be our window that is opened every 5 minutes. This is now where we actually get group-by — so we're going to have windows that are based on both host and based on time. So we have like 5-minute chunks." [02:09:11]

### 17.4 The `window_timestamp` vs `event_timestamp` trap (2:09:22–2:12:25)

The most instructive debugging moment of Lab 2a. The instructor's first attempt uses `event_timestamp` as the aggregate's logical time, and Flink throws a validation error. He walks through the fix:

> "This is where we want to update this to `window_timestamp` instead of `event_timestamp`, and that should give us what we're looking for as the idea of — so this is going to give us our window." [02:09:25]

> "Oh, it's because — it's here. You got to do it in both [jobs], because this is the same problem here. We have another job here that has the same problem, so we need to change this to `window_timestamp`. Obviously — if Flink is not syntactically correct it's going to make that mistake, right." [02:11:00]

**The rule:** when a query uses a windowing TVF (`TUMBLE`, `HOP`, `SESSION`), downstream references to "event time" must use `window_start` / `window_end` / `window_time` — not the original row-level `event_timestamp`. The windowing function consumes the row's event-time column and emits the window boundaries; SELECT and GROUP BY clauses after the TVF cannot reference the now-replaced `event_timestamp`.

This is one of the top gotchas for new Flink SQL users. The error message is cryptic; the fix is one column name.

---

## 18. Running the aggregation job live (2:12:25–2:20:00)

### 18.1 The full restart-and-run cycle

By the time the SQL is fixed, the instructor has learned the rhythm. Every code change to `aggregation_job.py` requires:

```bash
make down       # stop the Flink cluster + both jobs
make up         # bring it back up — reloads the code
make job        # start the Lab 1 pipeline (feeds processed-events topic)
make aggregation_job   # start the Lab 2 aggregation
```

After the bounce, both jobs show up at `localhost:8081`:

- **Job 1 — `start_job`**: source (Kafka `boot-camp-events`) → UDF enrich → sinks (Postgres `processed_events` + Kafka `processed-events` via Flink table `process_events_kafka`).
- **Job 2 — `aggregation_job`**: source (Kafka `processed-events` via Flink table `process_events_kafka`) → tumbling-window aggregate → Postgres sink (`processed_events_aggregated`).

### 18.2 Watching data flow

The demo moment is seeing data actually propagate *across* the two jobs:

> "So we have our source, which is great. And then we have our aggregated table and our aggregated sink, which are working fine." [02:09:10]

The instructor switches to the Postgres client and runs:

```sql
SELECT * FROM processed_events_aggregated
ORDER BY event_hour DESC
LIMIT 20;
```

Each row is one `(event_hour, host, referrer, num_hits)` tuple — the number of events that hit each host (and arrived via each referrer) during each 5-minute window. Hosts visible on screen include `dataexpert.io`, `bootcamp.techcreator.io`, and a few crawlers.

### 18.3 The debugging meta-lesson

Lab 2a is **mostly debugging on-camera**. The instructor explicitly leans into this:

> "Obviously — if Flink is not syntactically correct, it's going to make that mistake. And we'll go over both of these windows here in just one second — I just want to get this job up and running. So we got to do the same `make down`, `make up` Madness to get the new code there." [02:11:10]

The takeaway for a reader: **expect several full docker-compose restart cycles to land your first Flink SQL job.** The dev loop is slower than Postgres or Spark. Budget it into your estimates.

---

## 19. Lab 2a summary — concept → when to use it

| Concept | When to use it |
|---|---|
| Chaining two Flink jobs via Kafka | When one job's output is another job's input. The `processed-events` topic is the handoff. Classic streaming composition. |
| `make aggregation_job` as a second Makefile target | Run multiple Flink jobs from the same repo. Each job is its own `flink run` invocation. |
| Re-declare watermark at each job's source | Watermarks don't propagate across Kafka — every consumer re-declares them. |
| `TUMBLE(TABLE src, DESCRIPTOR(ts), INTERVAL '5' MINUTES)` | Flink SQL TVF form for tumbling windows. Produces `window_start`, `window_end`, `window_time`. |
| `GROUP BY window_start, window_end, <key>` | Aggregate one row per (window × key) combination. |
| Name the computed column `window_timestamp` from the start | After a windowing TVF you can no longer reference the raw event-time column. Giving the computed `TO_TIMESTAMP` column a distinct name (`window_timestamp`) up front sidesteps the naming collision. |
| `PRIMARY KEY (...) NOT ENFORCED` on JDBC sink | Tell Flink how to upsert into Postgres without Flink itself enforcing the key. |
| `make down` / `make up` cycle | Required dev loop to pick up `aggregation_job.py` code changes — Docker caches the old version. |
| Two jobs in Flink UI | Normal for production — one cluster, multiple jobs. Each has its own job graph and backpressure panel. |

---

# Part 5 — Lab 2b

Coverage: 1 frame every 4 s at 1024 px over 2:20:45–2:41:36 (313 frames). Lab 2b is the final 21 minutes of the course — **continuation of the aggregation job**, heavy on live debugging (Docker lifecycle + Flink submission errors), then validation of the tumbling-window aggregation by polling Postgres. Notably: **no new window types (SESSION / HOP) are introduced** — the whole course's hands-on work stays on TUMBLE.

---

## 20. The aggregation job's dev-loop pain (2:20:45–2:26:45)

The instructor spends the first ~6 minutes of Lab 2b debugging Flink submission errors. This is the *actual reality* of building a streaming pipeline — far from the clean-slide world of Lecture 2.

### 20.1 The error taxonomy he hits

| Error | Meaning | Usual cause |
|---|---|---|
| `make: *** [job] Error 130` | Keyboard interrupt during submission | User ctrl-C'd mid-submission or `make` received SIGINT |
| `make: *** [job] Error 137` | Process killed (SIGKILL) | OOM, Docker shutdown, or `make down` invoked while job was launching |
| `org.apache.flink.client.program.ProgramInvocationException: Shutdown in progress` | JobManager is draining | Fresh submission landing on a TaskManager that's already being decommissioned |

### 20.2 The recovery recipe

The working sequence he converges on:

```bash
make down       # docker compose down --remove-orphans
make up         # Flink JobManager + TaskManager come back fresh
# Wait ~60s for cluster to stabilize before submitting anything
make job                # Lab 1 pipeline (fills processed-events topic)
make aggregation_job    # Lab 2 pipeline (reads + aggregates)
```

**Pitfall:** submitting a job to a still-initializing cluster produces cascading `Shutdown in progress` errors. There's no visible "cluster ready" signal from `make up` — you have to either watch `localhost:8081` until the TaskManager registers, or just wait a minute.

Multiple restart cycles visible on screen include these JobIDs:
```
ef53192ac84504ffa6cfe242c441466f
000b62133d3060ba5a1ac49fa18a93fc
1a24b3aec2d4740066085b0cccc9a7cc
e530af9fca1f469c3902b4a8f176706e
```
Each `make down`/`make up` cycle abandons old JobIDs and generates new ones — the JobManager's state is not durable across restarts without a configured HA setup.

---

## 21. The aggregation job — revealed in full (2:27:00–2:32:00)

Once the environment stabilizes, the instructor scrolls through `aggregation_job.py` frame-by-frame. This is the first time the *full* aggregation code is visible on camera, and it uses **PyFlink's Table API** (not SQL strings) for the windowing portion.

### 21.1 Python job skeleton

```python
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment
from pyflink.table.expressions import col, lit
from pyflink.table.window import Tumble

def log_aggregation():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10)
    env.set_parallelism(3)

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    source_table = create_processed_events_source(t_env)
    aggregated_sink_table = create_aggregated_events_sink(t_env)
```

Two things worth flagging:

- **`env.enable_checkpointing(10)`** — checkpoints every 10 ms. That's aggressive. In production you'd set this much higher (seconds to minutes); 10 ms is effectively dev-only.
- **`env.set_parallelism(3)`** — matches `taskmanager.numberOfTaskSlots: 5` from `docker-compose.yml` with `parallelism.default: 3`.

### 21.2 The source-table DDL (with watermark)

```python
# Rendered as a Flink SQL string passed to t_env.execute_sql(...)
CREATE TABLE process_events_kafka (
    ip              VARCHAR,
    event_timestamp VARCHAR,
    referrer        VARCHAR,
    host            VARCHAR,
    url             VARCHAR,
    geodata         VARCHAR,
    window_timestamp AS TO_TIMESTAMP(event_timestamp, '{pattern}'),
    WATERMARK FOR window_timestamp AS window_timestamp - INTERVAL '15' SECOND
) WITH (
    'connector'                    = 'kafka',
    'properties.bootstrap.servers' = '{os.environ["KAFKA_URL"]}',
    'properties.group.id'          = '{os.environ["KAFKA_GROUP"]}',
    'properties.security.protocol' = 'SSL',
    -- (SSL block from Lab 1)
    'scan.startup.mode'            = 'latest-offset',
    'format'                       = 'json'
);
```

**Note `event_timestamp` is VARCHAR** — Kafka JSON timestamps arrive as strings. The computed column `window_timestamp AS TO_TIMESTAMP(event_timestamp, '{pattern}')` parses them. **Watermark is attached to `window_timestamp`**, not `event_timestamp` — and this is exactly why Lab 2a's "window_timestamp vs event_timestamp" trap exists.

### 21.3 The PyFlink Table API aggregation — the payoff

The job's business logic is NOT written as a SQL `TUMBLE(...)` TVF. Instead it uses the **Python Table API builder** pattern:

```python
t_env.from_path("process_events_kafka") \
    .window(
        Tumble.over(lit(5).minutes)
              .on(col("window_timestamp"))
              .alias("w")
    ) \
    .group_by(
        col("w"),
        col("host"),
        col("referrer")
    ) \
    .select(
        col("w").start.alias("event_hour"),
        col("host"),
        col("referrer"),
        col("host").count.alias("num_hits")
    ) \
    .execute_insert(aggregated_sink_table)
```

**Reading this line by line:**

- `.window(Tumble.over(lit(5).minutes).on(col("window_timestamp")).alias("w"))` — declare a 5-minute tumbling window, evaluated on `window_timestamp`, aliased as `w` so later clauses can refer to it.
- `.group_by(col("w"), col("host"), col("referrer"))` — three group-by keys: the window itself + two categorical dimensions.
- `.select(col("w").start.alias("event_hour"), ...)` — project the window's **start** timestamp as the output row's logical time, and count events per group.
- `.execute_insert(...)` — stream the result into the configured sink table.

**PyFlink Table API ↔ Flink SQL equivalence.** The same logic in pure SQL would be:

```sql
INSERT INTO processed_events_aggregated
SELECT
    window_start AS event_hour,
    host,
    referrer,
    COUNT(*)     AS num_hits
FROM TABLE(
    TUMBLE(
        TABLE process_events_kafka,
        DESCRIPTOR(window_timestamp),
        INTERVAL '5' MINUTES
    )
)
GROUP BY window_start, window_end, host, referrer;
```

Both compile to the same operator graph. The Python API is more composable (you can parametrize intervals, window kinds, group keys with Python code); the SQL form is more portable. Pick whichever your team reads faster.

### 21.4 Session and sliding windows — promised but *not shown*

Lecture 2 (§12) introduced session and sliding windows conceptually. **Lab 2 never demonstrates them.** The entire hands-on work stays on tumbling windows. If you wanted to practice sessions / sliding in the lab's repo, you'd need to swap the `.window(Tumble.over(...)...)` call for:

```python
from pyflink.table.window import Session, Slide

# Session window
.window(Session.with_gap(lit(1).minutes).on(col("window_timestamp")).alias("w"))

# Sliding (HOP) window
.window(Slide.over(lit(15).minutes)
             .every(lit(1).minutes)
             .on(col("window_timestamp"))
             .alias("w"))
```

These are not transcribed from the video — they're the PyFlink equivalents based on Flink's docs, for readers who want to extend the lab themselves.

---

## 22. Running end-to-end (2:33:00–2:35:30)

After the debugging cycle, the instructor lands on a clean submission:

```
$ make aggregation_job
docker compose exec jobmanager ./bin/flink run -py /opt/src/job/aggregation_job.py --pyFiles /opt/src
Job has been submitted with JobID 45caacee2d2475696ad41e00bdfb0c42
Job has been submitted with JobID e38889829ceb72f077d24bdaefdfcdb3
```

Two JobIDs because both `make job` (Lab 1's enrichment) and `make aggregation_job` (Lab 2's aggregation) are now running in the same Flink cluster. The Flink UI at `localhost:8081` shows both, each with its own operator graph and backpressure indicators.

```mermaid
flowchart LR
    K1[(Kafka: boot-camp-events)] --> J1["Job 1: start_job<br/>JobID e38889...<br/>enrich + dual-sink"]
    J1 --> PG1[(Postgres: processed_events)]
    J1 --> K2[(Kafka: processed-events)]
    K2 --> J2["Job 2: aggregation_job<br/>JobID 45caac...<br/>5-min tumbling window"]
    J2 --> PG2[(Postgres: processed_events_aggregated)]
```

---

## 23. Validating the aggregation in Postgres (2:35:30–2:41:36)

The last six minutes are the instructor repeatedly running the same query in Postgres and watching the rows accumulate — proving the tumbling-window aggregation is actually emitting.

### 23.1 The validation query

```sql
SELECT *
FROM processed_events_aggregated
WHERE host IN (
    'zachwilson.techcreator.io',
    'lulu.techcreator.io',
    'dutchengineer.techcreator.io'
)
ORDER BY event_hour DESC;
```

The three hosts are his own blog / boot-camp domains — frequently-visited pages that reliably produce enough clickstream traffic to populate the buckets on-screen.

### 23.2 What the rows look like

Each row is `(event_hour, host, referrer, num_hits)`. Sample observations visible on camera:

| event_hour | host | referrer | num_hits |
|---|---|---|---|
| 2023-08-11 02:40:00 | zachwilson.techcreator.io | `https://www.linkedin.com/` | 14 |
| 2023-08-11 02:40:00 | dutchengineer.techcreator.io | `<null>` | 15 |
| 2023-08-11 02:40:00 | lulu.techcreator.io | `https://www.linkedin.com/` | 6–8 |
| 2023-08-11 02:40:00 | zachwilson.techcreator.io | `https://t.co/` | varies |
| 2023-08-11 02:40:00 | zachwilson.techcreator.io | `android-app://com.linkedin...` | varies |

The counts **increase and then stabilize** as the 5-minute window fills — which is exactly the expected behavior for a tumbling window: state accumulates during the window, then emits at window close.

### 23.3 What "stable state" looks like

Toward the end, repeated polls return the same row counts — the current 5-minute window is complete, the next one is empty so far. Wait 5 more minutes and a new batch of rows would appear for `event_hour = 02:45:00`.

> (Implicit in the repeated polling [02:37:45–02:41:36]) The instructor validates in real-time by re-running the query every few seconds. Hit counts rise as events arrive, then stabilize when the window closes. This is the complete proof-of-life for the end-to-end pipeline.

### 23.4 The course ends here

No wrap-up slide, no recap, no "what to learn next" — the instructor simply lets the working Postgres query speak for itself. At **2:41:36** the video ends with the final validation query result still on screen.

---

## 24. Lab 2b summary — concept → when to use it

| Concept | When to use it |
|---|---|
| **PyFlink Table API** (`Tumble.over(...).on(...).alias(...)`) | When the same job is being parameterized in Python code — interval, window type, or group keys vary by config. More composable than raw SQL strings. |
| **Flink SQL TVF** (`TUMBLE(TABLE src, DESCRIPTOR(ts), INTERVAL '5' MINUTES)`) | When the job is a static pipeline written by an analyst, not parameterized. More portable across Flink-compatible SQL engines. |
| **Composite GROUP BY** (`w`, `host`, `referrer`) | When you want aggregates along multiple categorical dimensions within each time bucket — not just one. |
| **`col("w").start.alias("event_hour")`** | Project the window's start boundary as the output row's logical time. The PyFlink equivalent of SQL's `window_start`. |
| **`env.enable_checkpointing(10)` — dev only** | 10 ms checkpoints are for testing. Production is seconds to minutes, and usually backed by RocksDB + durable storage (S3, HDFS). |
| **Full `make down && make up` on code change** | The Docker image caches the old `.py` — re-running `make aggregation_job` alone doesn't pick up edits. Live lesson in Lab 2b. |
| **Wait ~60 s after `make up` before submitting** | Submitting to a still-initializing TaskManager triggers `Shutdown in progress` errors. No visible ready signal except the JobManager UI. |
| **Repeated SELECT in a loop as a validation technique** | Watching row counts rise and stabilize is the cheapest proof of "streaming is actually flowing." Better than trusting the Flink UI alone. |
| **Latest-offset scan startup** | Means fresh starts skip historical events. For backfills, flip to `earliest-offset` and be aware you'll replay the retention window. |
| **JobIDs don't survive a restart** | Without HA configured, every `make down` abandons state. Fine for dev; in production, configure HA with ZooKeeper or Kubernetes leader election. |

---

## 25. Full-course summary — what's in this file

| Part | Section | Scope | Frames analyzed |
|---|---|---|---|
| 1 | §1–§5 | Intro + Lecture 1 — when (not) to use streaming, Kafka/Flink vocabulary | 752 |
| 2 | §7 | Setup — Docker + `flink.env` + `make job` + Flink UI | ~105 (subset of 752) |
| 2 | §8 | Lab 1 — Flink SQL source + UDF + dual sinks | ~470 (subset of 575) |
| 3 | §10–§14 | Lecture 2 — website architecture, Lambda vs Kappa, windowing, late-data handling | 477 |
| 4 | §16–§19 | Lab 2a — second Flink job, tumbling-window SQL, the `window_timestamp` trap | 308 |
| 5 | §20–§24 | Lab 2b — debugging cycle, PyFlink Table API for tumbling, validating in Postgres | 313 (via agent) |
| | | **Total course coverage** | **2,423 frames + 1 agent pass** |

### What the course intentionally does *not* cover

- **Flink DataStream API** — only Table API + SQL.
- **Session / sliding windows in practice** — introduced in Lecture 2, never demonstrated in the labs.
- **High-availability Flink** — single-JobManager dev setup; no ZooKeeper / Kubernetes leader election.
- **Back-pressure tuning** — observed in the UI, never tuned.
- **Schema evolution in Kafka** — events are static JSON; no Avro / Protobuf / Schema Registry.
- **Exactly-once sink semantics configuration** — mentioned conceptually in §2.9 but never configured in a lab. See §29 for a standalone explainer added for completeness.

These are the natural next topics for someone who completes this course and wants to go deeper.

---

# Part 6 — Consolidated reference

This part was added after a fact-check + consistency review. Sections 1–24 are the course-as-delivered. Sections 26–30 are consolidations the course never puts in one place: an end-to-end recipe, a unified summary table, and standalone explainers for state backends, exactly-once, and side inputs — three topics the course mentions in passing without ever fully demonstrating.

---

## 26. End-to-end walkthrough — one linear recipe

Follow top to bottom to reproduce the whole pipeline.

**Prerequisites (§2):** Docker + Docker Compose, a SQL client (DataGrip, DBeaver, or DB Visualizer), and the week-1/2 Postgres container from the boot camp already running.

### Step 1 — Clone and scaffold

```bash
git clone <data-engineer-handbook-repo-url>
cd data-engineer-handbook/bootcamp/materials/apache-flink-training
cp example.env flink.env
# Edit flink.env — fill in:
#   - KAFKA_URL, KAFKA_GROUP, KAFKA_PASSWORD (from boot-camp Flink setup PDF)
#   - IP_CODING_KEY (free key from ip2location.io)
#   - POSTGRES_URL, POSTGRES_USER, POSTGRES_PASSWORD (from week 1)
echo "flink.env" >> .gitignore  # don't commit secrets
```

### Step 2 — Initialize Postgres

Run `sql/init.sql` against your week-1 Postgres:

```sql
CREATE TABLE processed_events (
    ip              VARCHAR,
    event_timestamp TIMESTAMP(3),
    referrer        VARCHAR,
    host            VARCHAR,
    url             VARCHAR,
    geodata         VARCHAR
);

CREATE TABLE processed_events_aggregated (
    event_hour  TIMESTAMP(3),
    host        VARCHAR,
    referrer    VARCHAR,
    num_hits    BIGINT,
    PRIMARY KEY (event_hour, host, referrer)
);
```

### Step 3 — Start Flink

```bash
make up    # docker compose up -d
# Wait ~60 seconds for JobManager + TaskManager to stabilize
open http://localhost:8081   # verify Flink UI loads
```

### Step 4 — Extend the Makefile

Add a second target next to the existing `job`:

```makefile
aggregation_job:
	docker compose exec jobmanager ./bin/flink run --python /opt/flink/job/aggregation_job.py --pyFiles /opt/flink/job -d
```

### Step 5 — Launch Lab 1

```bash
make job
# Look for "Job has been submitted with JobID <uuid>" in the output
# Open http://localhost:8081 — you should see 1 running job
```

### Step 6 — Validate Lab 1

```sql
SELECT * FROM processed_events LIMIT 20;
SELECT DISTINCT geodata FROM processed_events;   -- ~44 countries after a minute
```

If rows are accumulating, Lab 1 is live.

### Step 7 — Launch Lab 2

```bash
make aggregation_job
# Flink UI should now show 2 running jobs
```

### Step 8 — Validate Lab 2

```sql
SELECT *
FROM processed_events_aggregated
WHERE host IN ('zachwilson.techcreator.io', 'lulu.techcreator.io', 'dutchengineer.techcreator.io')
ORDER BY event_hour DESC
LIMIT 20;
```

Re-run every few seconds. Counts should rise during a 5-minute window and stabilize when it closes.

### Step 9 — Iteration loop (when you change code)

```bash
make down    # kill both jobs + cluster
make up      # restart — Docker picks up new .py files
# Wait ~60 s
make job
make aggregation_job
```

### Step 10 — Teardown

```bash
make down
# Optionally: docker volume prune
```

**Common failure → fix mapping:**

| Symptom | Cause | Fix |
|---|---|---|
| `Error 130` / `Error 137` on `make job` | Prior kill half-completed | `make down` → wait → `make up` → retry |
| `Shutdown in progress` exception | JobManager still initializing | Wait 60 s after `make up` before submitting |
| All rows have NULL timestamps | `TO_TIMESTAMP` pattern doesn't match payload | Inspect an actual Kafka message; adjust the pattern string |
| Sink is red in Flink UI (backpressure) | Postgres JDBC inserts row-at-a-time | Tune `sink.buffer-flush.max-rows` / `sink.buffer-flush.interval` |
| `aggregation_job.py` changes not picked up | Docker cached the old `.py` | Full `make down && make up` cycle — not just re-run `make aggregation_job` |
| `validation error: event_timestamp` after a `TUMBLE` TVF | You're referencing the raw event-time column after windowing | Use `window_start` / `window_end` in SELECT and GROUP BY; keep the computed column named `window_timestamp` (not `event_timestamp`) in the source DDL |

---

## 27. Consolidated summary — all concepts from the full course

One unified concept → when-to-use table covering the entire 2h 41m. (Per-section tables in §5, §8.10, §14, §19, §24 remain for scoped reference.)

| # | Concept | When to use it |
|---|---|---|
| **Decisions about streaming** | | |
| 1 | Daily batch | Default for 95% of "real-time" asks. Dashboards, reports, ML features. |
| 2 | Hourly / 5-min micro-batch | Stakeholder needs fresher data but can wait minutes. Best compromise before jumping to streaming. |
| 3 | True streaming (Flink) | Sub-minute decision horizon: fraud, alerts, HFT, user-facing live features. |
| 4 | **Push back on "real-time"** | Verify actual decision horizon before committing to streaming. |
| **Kafka vocabulary** | | |
| 5 | Broker / topic / partition | Core Kafka anatomy. Topic is a partitioned append-only log. |
| 6 | Producer / consumer / consumer group | Producers write, consumers read. Each partition goes to exactly one consumer per group. |
| 7 | Offset / retention | Consumer position; how long Kafka keeps data. |
| 8 | Kafka vs RabbitMQ vs Kinesis vs Pulsar | Kafka = fire hose (high throughput, simple routing). Rabbit = richer routing, lower throughput. |
| **Flink runtime** | | |
| 9 | JobManager / TaskManager / slots | Flink runtime. JobManager coordinates; TaskManagers do the work; slots = parallelism units. |
| 10 | Checkpoints | Flink's exactly-once mechanism. Periodic snapshots of operator state. See §29. |
| 11 | Parallelism | Set per-operator. Changing it usually requires rewriting state. |
| **Flink SQL DDL** | | |
| 12 | `CREATE TABLE … WITH (connector = 'kafka', …)` | Declare a Kafka topic as a queryable table. |
| 13 | `WATERMARK FOR col AS col - INTERVAL '<N>' SECOND` | Tolerate sub-minute out-of-order arrivals. |
| 14 | Computed column `window_timestamp AS TO_TIMESTAMP(event_timestamp, pattern)` | Parse string timestamps from JSON Kafka payloads into `TIMESTAMP(3)`. |
| 15 | `scan.startup.mode = 'latest-offset'` | Fresh start skips historical data. Flip to `earliest-offset` for backfills. |
| 16 | `format = 'json'` | Parse each Kafka value as JSON. |
| 17 | SSL config block | Heroku-Kafka / Confluent Cloud auth. Passed through via `properties.*`. |
| **Windowing** | | |
| 18 | Count window + timeout | Fixed-length funnel analytics (signup, purchase, notification funnels). |
| 19 | Tumbling window (`TUMBLE(TABLE src, DESCRIPTOR(ts), INTERVAL …)`) | Default: per-minute/per-hour aggregates. |
| 20 | Sliding window (`HOP(...)`) | Rolling averages; detecting edge-of-window artifacts. |
| 21 | Session window (`SESSION(...)`) | User-session detection on clickstream. Pair with max-session-duration. |
| 22 | `GROUP BY window_start, window_end, <key>` | One aggregate row per (window × key). Post-TVF requires window_start/end, not the raw event-time. |
| **Late data** | | |
| 23 | Watermark (seconds late) | `WATERMARK FOR …`. Tune to 95th-percentile skew, not worst case. |
| 24 | Allowed lateness (minutes late) | Table API `.allowedLateness(...)` or SQL config `table.exec.emit.late-fire.*`. **Not a SQL keyword.** |
| 25 | Batch reprocessing (hours+ late) | Streaming is not the right tool. |
| **Sinks** | | |
| 26 | `connector = 'jdbc'` + `PRIMARY KEY … NOT ENFORCED` | JDBC upsert sink. Flink doesn't enforce PK; the sink uses it for upsert semantics. |
| 27 | Dual-sink pattern (Postgres + downstream Kafka) | Analysts query Postgres; downstream jobs chain via Kafka. |
| 28 | Tune `sink.buffer-flush.max-rows` / `-interval` | Fix sink-side backpressure with JDBC. |
| **PyFlink Table API** | | |
| 29 | Scalar UDF via `@udf` + `t_env.create_temporary_function(...)` | External API enrichment (IP → geo). Per-row calls — use async I/O for production. |
| 30 | `Tumble.over(lit(5).minutes).on(col("ts")).alias("w")` | PyFlink equivalent of SQL `TUMBLE`. Composable in Python code. |
| 31 | `col("w").start.alias("event_hour")` | Project window's start boundary as logical time. |
| **Architecture** | | |
| 32 | HTTP Interceptor → Kafka | Log every request non-blockingly into an event stream. |
| 33 | Closed-loop data product | User-visible live feature fed by aggregates of users' own activity. |
| 34 | WebSocket | Server-initiated push to browser. Requires reconnection logic. |
| 35 | Lambda architecture | Batch + streaming pipelines in parallel. Default at big-tech. Accept the 2× code cost. |
| 36 | Kappa architecture | Streaming-only. Kafka as central bus. Uber is the poster child. Rare backfills. |
| **Ops & pitfalls** | | |
| 37 | Integration tests for streaming | Treat jobs like long-running services; test replay behavior, not one-shot inputs. |
| 38 | Data-quality gates don't fit streaming | Streaming runs always-on. No A-then-B-then-C cut points. Strongly prefer micro-batch for quality-gated pipelines. |
| 39 | Team expertise concentration | If only 1–2 people can operate the pipeline, every vacation is a production risk. |
| 40 | `make down && make up` cycle on code change | Docker caches the old `.py`; re-running the job alone doesn't pick up edits. |
| 41 | Wait ~60s after `make up` | Submitting to an initializing JobManager triggers `Shutdown in progress` errors. |
| 42 | `.gitignore flink.env` | Never commit Kafka passwords or keystore contents. |
| **Beyond the course — §28–30 below** | | |
| 43 | State backends (heap vs RocksDB) | Small state + dev → heap. Large state or production → RocksDB. |
| 44 | Exactly-once end-to-end | Requires both Flink checkpoints and a transactional sink (Kafka producer transactions, JDBC 2PC). |
| 45 | Side inputs | Enrich a stream with slowly-changing reference data. The course mentions it but never demonstrates. |

---

## 28. State backends — heap vs RocksDB (course mentions, never explains)

Every Flink operator with memory (windows, GROUP BY, `JOIN`, UDF state) stores its state in a **state backend**. Flink ships two production options:

### 28.1 `HashMapStateBackend` (the heap backend)

- Stores state in JVM heap memory.
- Checkpoints: serialized snapshots written to durable storage (S3, HDFS, GCS) at the configured interval.
- **When to use:** small state, low latency, development / testing. The whole working set must fit in memory.
- **Failure mode:** OOM when state exceeds heap.

### 28.2 `EmbeddedRocksDBStateBackend` (the RocksDB backend)

- Stores state in an embedded RocksDB instance on local disk; only the working hot set is in memory.
- Checkpoints: can be **incremental** — only the changed SST files get shipped, dramatically reducing checkpoint overhead for large state.
- **When to use:** production streaming with large state (joins over multi-GB keyed streams, long session windows, large `GROUP BY` cardinality).
- **Cost:** ~2–10× per-operation latency vs heap because reads/writes hit disk + serialization.

### 28.3 How to set the backend

**Per-job** (Python):

```python
env.get_checkpoint_config().set_checkpoint_storage_dir("s3://<bucket>/checkpoints")
env.set_state_backend(EmbeddedRocksDBStateBackend())  # or HashMapStateBackend()
```

**Cluster-wide** (`flink-conf.yaml`):

```yaml
state.backend.type: rocksdb
state.checkpoints.dir: s3://<bucket>/checkpoints
state.backend.incremental: true
```

**The course's implicit choice:** `env.enable_checkpointing(10)` with no explicit state backend → default `HashMapStateBackend`, checkpointing every 10 ms to local disk. Viable for the lab. For production, switch to RocksDB + S3/HDFS checkpoints + checkpoint interval in the seconds-to-minutes range.

**Pitfall:** the `10` in `enable_checkpointing(10)` is **milliseconds**. That's a checkpoint every 10 ms, which crushes throughput. For production set something like `enable_checkpointing(60_000)` (60 seconds) or even `enable_checkpointing(300_000)` (5 minutes).

---

## 29. Exactly-once end-to-end (course mentions, never configures)

Lecture 1 §2.9 calls checkpoints "Flink's exactly-once guarantee" — but that's only true *within* Flink. End-to-end exactly-once (source → Flink → sink, with zero duplicates on failure) requires **three cooperating pieces**:

### 29.1 The three requirements

1. **Replayable source.** On recovery, Flink must be able to re-read the exact messages it processed since the last checkpoint. **Kafka satisfies this** via offset commits tied to checkpoints.
2. **Checkpointed Flink job.** Operator state is snapshotted atomically. Done automatically when `env.enable_checkpointing(...)` is on.
3. **Transactional sink.** The sink must either be idempotent (upsert with a dedup key) or support a two-phase commit (2PC) protocol coordinated with Flink's checkpoint barriers.

Miss any one and you get **at-least-once** (possible duplicates) or **at-most-once** (possible data loss), not exactly-once.

### 29.2 Configuration — Kafka sink

In Flink SQL, for `connector = 'kafka'` (sink side):

```sql
CREATE TABLE kafka_sink (...)
WITH (
    'connector'                      = 'kafka',
    'properties.bootstrap.servers'   = '...',
    'topic'                          = '...',
    'sink.delivery-guarantee'        = 'exactly-once',
    'sink.transactional-id-prefix'   = 'my-job-',
    'properties.transaction.timeout.ms' = '900000',
    'format'                         = 'json'
);
```

Kafka transactions require consumers to be configured with `isolation.level = 'read_committed'` — otherwise they see the uncommitted (pre-2PC) transactional writes and get duplicates anyway.

### 29.3 Configuration — JDBC sink

The JDBC connector supports exactly-once only when the target database supports XA (2PC). Postgres does; it requires:

```sql
CREATE TABLE jdbc_sink (...)
WITH (
    'connector'              = 'jdbc',
    'url'                    = 'jdbc:postgresql://...',
    'table-name'             = '...',
    'sink.delivery-guarantee' = 'exactly-once',
    ...
);
```

Many teams skip the 2PC overhead and use **upsert semantics with a PK** (as the course does — `PRIMARY KEY (event_hour, host, referrer) NOT ENFORCED`) to get idempotency instead. Upsert is simpler and usually enough.

### 29.4 The course's actual guarantee

The course's labs run with:
- Replayable source (Kafka): ✓
- Flink checkpointing enabled: ✓ (though at an unrealistically tight 10ms interval)
- Transactional sinks: ✗ (both JDBC and Kafka sinks run with default `at-least-once`)

End-to-end guarantee: **at-least-once with idempotent upsert via PK**. Duplicates on failure are collapsed by the Postgres PK. Good enough for the lab; tighten for production.

---

## 30. Side inputs — mentioned in §2.8, never demonstrated

Lecture 1 flags "side inputs" as the Flink pattern for enriching a stream with dimensional/reference data without per-row API calls. The labs never actually use them — the `get_location` UDF in Lab 1 is a per-row external call, which is the *anti-pattern* side inputs solve.

### 30.1 The problem

You have an event stream (100k events/sec) and a reference table (10k rows, changes hourly). Per-row joins against the reference table — whether via JDBC or an HTTP API like `get_location` — hit the external system 100k times/sec. At scale this either:
- OOMs the external system, or
- Backpressures the Flink job into the ground.

### 30.2 Side-input patterns in Flink

**Broadcast state** — small reference table (fits in memory), updates arrive as a separate stream:

```python
# Conceptually (DataStream API):
main_stream.connect(broadcast_reference_stream).process(EnrichmentFunction())
```

Every TaskManager keeps a local copy of the reference table; joins are in-process memory lookups with zero external I/O.

**Temporal table join** (SQL) — for reference tables with versioned history:

```sql
SELECT e.*, d.country
FROM events AS e
JOIN dimensions FOR SYSTEM_TIME AS OF e.event_time AS d
  ON e.country_code = d.code;
```

Flink materializes the dimension table and does in-process lookup per event. Changes to the dimension table flow through a separate stream and update the state.

**Lookup join** — for reference data that *is* the external DB (Postgres, HBase, Redis) and you accept per-row lookups but cache them:

```sql
CREATE TABLE dim_table (...) WITH (
    'connector'           = 'jdbc',
    'lookup.cache'        = 'PARTIAL',
    'lookup.cache.max-rows' = '5000',
    'lookup.cache.ttl'    = '10 min'
);

SELECT e.*, d.country
FROM events AS e
JOIN dim_table FOR SYSTEM_TIME AS OF PROCTIME() AS d
  ON e.country_code = d.code;
```

Flink caches the reference lookups in memory per TaskManager. For the `get_location` UDF scenario — which the course does by calling an external API per row — this is the production fix: replace the UDF with a lookup-join against a cached table.

### 30.3 When to reach for which

| Reference table size | Update frequency | Pattern |
|---|---|---|
| Small (fits in memory, <100k rows) | Frequent updates via a stream | Broadcast state |
| Any size, versioned | Historical joins needed (event-time as-of) | Temporal table join |
| Any size, external DB | Occasional lookups, want caching | Lookup join with `lookup.cache` |
| Small, static | Load once at startup | Load in `open()` of a UDF / RichMapFunction |

**Takeaway:** the `get_location` UDF in the labs works for a demo but is the textbook anti-pattern for stream enrichment at scale. Production code enriches via one of the four patterns above.
