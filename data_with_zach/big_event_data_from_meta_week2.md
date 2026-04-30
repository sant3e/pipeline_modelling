# Fact Data Modeling — Big Event Data from Meta, Week 2

*Source:* [How Meta Models Big Volume Event Data — DataExpert.io Free Boot Camp Week 2](https://www.youtube.com/watch?v=DQefW9sNmw0) by Zach Wilson (~3h 52m).

*Scope:* Week 2 covers fact-side modelling — Day 1 fundamentals, Day 2 the fact↔dimension blurry line and the `datelist_int` structure, Day 3 shuffle minimization and reduced facts.

---

## 1. The problem fact data modelling solves

> "Fact data is the biggest data that you'll ever work with in data engineering." [0:00:07]
>
> "When I worked at Netflix there was some fact data I worked on that was 2 petabytes a day." [0:00:10]

Fact data is every event a user can generate. Facebook has ~2 billion users and each does roughly 1–2 thousand events per day, so you reach trillions of rows daily. The instructor's thesis:

> "When you're modeling your fact data you got to be very careful because the volume can cause your Cloud bills to go up a lot." [0:00:32]

Fact data modelling is the discipline of shaping those trillion-row event streams so they remain trustworthy, cheap, and fast to analyse — usually by trading away some granularity in exchange for compression that still answers the question you're about to ask.

> "This [fact data modelling] lecture is a lot of like Kimble data modeling." [0:00:54]

---

## 2. Core concepts

### 2.1 What is a fact?

**Definition.**
> "A fact is truth, something that happened, something that occurred — like some sort of evidence. A user logs into an app, you Venmo someone $30, you run a mile on your Fitbit." [0:03:42]

Facts should ideally be **atomic** — the lowest granularity that cannot be meaningfully decomposed. A mile is suspect because it decomposes into steps; a step is closer to atomic.

**Key property — facts don't change.**
> "It's like I took this step at this time — it's not like I can go back and change that. That's one of the beautiful things." [0:05:09]

**When to use.** Model at the atomic grain whenever you can afford to store it, so analysts can aggregate up rather than be stuck with a pre-aggregation that threw away detail.

**Pitfall.** Facts can be modelled at multiple granularities. A "Burning Man party" event is really an aggregation of the atomic events inside it — at that point it starts behaving like a dimension. Pick the grain deliberately.

---

### 2.2 Why fact data is harder than dimensional data

- **Volume.** Typically 10–100× the corresponding dimension table; at the extreme, 10 000 steps/day vs. 1 user row.
- **Context is mandatory.** A raw notification-sent event in isolation is worthless; chained with clicked→purchased it becomes a conversion funnel, which is the entire Google/Facebook business model.

  > "If you have those three facts together then you can have a $50 billion business, because that's all that Google and Facebook are — conversion funnels." [0:08:49]
- **Duplicates are endemic.** Two sources:
  1. Logger bugs that double-fire on a single click (a data-quality problem).
  2. Genuine repeat actions — e.g. clicking the same notification at hour 1 and again at hour 7. Both are real, but counting both inflates click-through rate above 100 %.

  > "One of the most challenging parts of working with fact data is this kind of deduplication step." [0:11:39]

---

### 2.3 Normalized vs. denormalized facts

**One-line definition.** A *normalized* fact carries IDs for its actors; a *denormalized* fact inlines selected dimension values (country, device, age band) so queries can skip the join.

**When to use.**
- **Normalized, small scale.** Removes duplication, keeps integrity high, lets you restate dimensions without rewriting facts.
- **Denormalized, very large scale.** When the join is too expensive to do at query time (see 2.4 below), you inline the needed attributes at log time and pay the storage cost.

> "Sometimes denormalization is actually the solution to large scale problems and not the cause of large scale problems." [0:33:14]

**Pitfall.** If you denormalize a field that changes over time, you freeze whatever its value was at log time. That's fine for "device used" but wrong for anything you'd expect to restate.

---

### 2.4 Worked example — Netflix network-logs pipeline

The biggest pipeline the instructor ever worked on: every network request Netflix received, ~2 PB/day. Purpose: map the microservice call graph so that when one app was compromised, the team knew which others it had talked to.

**First version (normalized, ~ipv4 era).** Small IP-address dimension table (all Netflix microservice IPs) broadcast-joined onto the raw request stream. Worked because the dim side was small enough (< ~5–6 GB) for Spark's broadcast join.

> "A broadcast join in Spark — the only way it works is if one side of the join is small." [0:28:07]

**What broke.** Upgrading to IPv6 ballooned the IP dim above the broadcast-join limit. A shuffle-join attempt blew the cost up 10×.

**The denormalization fix.** Stop joining — have every app log *its own app name* on every request via an installed **sidecar proxy**.

```mermaid
flowchart LR
    A["App 1"] --> SP1["sidecar proxy (app name)"]
    A2["App 2"] --> SP2["sidecar proxy (app name)"]
    A3["App 3..."] --> SP3["sidecar proxy (app name)"]
    SP1 --> LOG[(network-request fact)]
    SP2 --> LOG
    SP3 --> LOG
```

After the fix, the fact row contained both IP and app name — the join disappeared.

**Pitfall the instructor calls out.** The real work wasn't writing SQL, it was 3 000 conversations with app owners to get them to install the proxy.

> "A lot of the times the impact that you have as a data engineer is not writing a pipeline and it's not optimizing a pipeline — it's actually going upstream and solving the problem at the source." [0:31:30]

---

### 2.5 Raw logs vs. fact data

These are not the same thing — they are "inextricably linked, almost married" [0:14:42], but distinct:

| Aspect | Raw logs | Fact data |
|---|---|---|
| Owner | Software engineers (who care about keeping servers up) | Data engineers |
| Schema | Ugly, whatever the online system emits | Clean, curated |
| Quality guarantees | None | Dedup, not-null on key fields, enforced types |
| Retention | Short | Longer |
| Trust | Low | Should be an order of magnitude higher |

> "One of the biggest things that you can do as a data engineer is being able to convert those raw logs into highly trusted fact data." [0:16:07]

---

### 2.6 The Who / Where / When / What / How framing

Every well-modelled fact row answers five questions:

- **Who** — modelled as IDs (user ID, device ID, surface ID).
- **Where** — two flavours: *physical* (country, city) and *in-app* (homepage, profile page, specific button).
- **When** — almost always a timestamp. **Must be UTC**, even on client-side logging.
  > "Client-side logging happens most of the time in the time zone that the client is in, which is bad… you want to make sure in the client app that they are logging things in UTC, not whatever the client time zone is." [0:21:20]
- **What** — the event itself (sent/delivered/clicked/converted), ideally atomic.
- **How** — methodology (iPhone, Android, web). Often bleeds into Where.

**Pitfall.** *Who* and *How* blur — a Tesla car ID could be either. The instructor leans toward *Who* when there's ownership, *How* when there's only passive use.

---

### 2.7 Quality guarantees every fact table needs

- **No duplicates** after the dedup step.
- **Not-null on `what` and `when`** — without them the row is unanalyzable.
- **Not-null on `who`** too.
- **Smaller than raw logs.** Drop debugging columns the online engineer needed but analysts don't.
- **No raw-JSON blob columns.** Parse them on the way in.

  > "Fact data should parse out hard-to-understand columns… your analysts are going to be so sad if you just like give them the raw logs and say parse the JSON yourself. That's literally your job as a data engineer." [0:24:57]
- **Complex types are OK when they earn their keep** — e.g. an `ARRAY<STRING>` of experiment IDs on notifications made conversion slicing trivial. Just don't dump whole JSON blobs.

---

### 2.8 Logging contracts and conformance

Schema drift between online systems and the analytics pipeline is the quiet killer. The Airbnb pattern:

- Online was Ruby, Dev was Scala; neither could import the other's libraries.
- Shared definitions lived in a **Thrift schema** — language-agnostic IDL for both data structures and functions. Data engineers mostly used the schema half.
- When the Ruby team added a column, the Scala tests broke *before* merge, forcing a conversation before production could drift.

> "If you don't have this shared schema and this shared way of talking about things, those things are destined to drift and they will slowly fall apart from each other." [0:37:22]

---

### 2.9 Reducing high-volume fact data

Three techniques the instructor uses before resorting to more compute:

**Sampling.** For directional metrics, a 1% sample is often indistinguishable from the full scan and costs 100× less storage and compute. Works because of the **law of large numbers**: ~30 data points per bucket is enough for a Gaussian approximation.

> "Sampling works because of this concept called the law of large numbers — as you have more and more examples it approaches more of a Gaussian distribution." [0:39:30]

**Pitfall — don't sample needle-in-haystack problems.** Security questions, fraud, rare-event detection — sampling will miss the thing you're trying to find.

**Bucketing.** Pre-shuffle the data by a high-cardinality integer (typically user ID) on write, using `hash(key) % N_buckets`. Then `GROUP BY user_id` or joins on `user_id` operate within a bucket and skip the shuffle.

- **Sorted-merge bucket (SMB) joins** eliminate shuffle entirely — if both sides are bucketed on the same key and sorted, Spark zips through them.
- "Not quite as powerful in Spark as it was in Hive" today, but still in use at Airbnb.

**Retention.**
> "I noticed for fact data in big Tech — the whales, any fact data tables greater than 100 terabytes, had very short retention, usually like a week, maybe two weeks." [0:42:31]

Rough heuristic the instructor used: tables > 100 TB get ~1–2 weeks; < 10 TB get kept as long as legal permits. Below that, efficiency doesn't win over the cost of the conversation.

> "That just-in-case rarely comes. Every time I hear 'just in case' — it's almost always a cop-out." [0:43:57]

---

### 2.10 Deduplication at high volume

Dedup lives on a latency/completeness axis:

**Streaming.** Hold every event ID you've seen in memory for a fixed window (say 15–30 min) and swallow repeats. Catches "a large majority" of duplicates cheaply. Breaks when your dedup window must span the whole day — the instructor tried streaming for six weeks on Facebook notifications (50 B rows/day, full-day window) and could not get the memory to behave.

**Hourly microbatch dedup** — the instructor's actual solution at Facebook, cutting notification dedup from a 9-hour query to "available one hour after midnight":

```mermaid
flowchart TB
  subgraph hourly_dedup[Step 1 - group-by within each hour]
    H0[hour 0] --> G0[group by product_id, event_type]
    H1[hour 1] --> G1[group by product_id, event_type]
    H2[hour 2] --> G2[group by product_id, event_type]
    HN[hour ...23] --> GN[group by product_id, event_type]
  end

  G0 --> P01[FULL OUTER JOIN hours 0-1]
  G1 --> P01
  G2 --> P23[FULL OUTER JOIN hours 2-3]
  GN --> P23

  P01 --> Q03[merge 0-3]
  P23 --> Q03
  Q03 --> R07[merge 0-7]
  R07 --> FINAL[daily deduped fact]
```

Two-step pattern:
1. **Step 1** — within each hour, `GROUP BY <grain keys>` to eliminate intra-hour duplicates.
2. **Step 2** — `FULL OUTER JOIN` adjacent hours pairwise, then keep merging up a binary tree (0∪1, 2∪3 → 0∪3, 4∪7 → 0∪7, …) until you have one deduped daily set.

**When to use.** Pick streaming for smaller volumes or shorter dedup windows; pick hourly microbatch when the dedup window must cover the whole day and/or memory pressure rules streaming out.

---

### 2.11 The blurry line between facts and dimensions (Day 2)

The instructor's canonical example is two near-identical-looking Facebook columns:

- `dim_is_active` — "was there any activity this day? (at least a minute in the app, or an engagement like a comment or share)". Built by rolling up fact events.
- `dim_is_activated` — "is the account currently in the activated state?" (user-toggled flag on the account object).

Both are columns on the user object, both `BOOLEAN`, but the first is an aggregation of facts and the second is pure state.

> "Dimensions and fact definitions — they do become blurry, and that's an important thing to remember." [1:35:23]

**When a column is really a dimension despite looking like a measure — Airbnb price.**
> "A host can go and change their settings (e.g. last-minute discount, early-bird discount). When they change their settings that will log an event, and that is a fact… But price is derived from all of the settings the host has set. Those settings are state. Since they're state, price is actually a dimension." [1:46:31]

**Rules of thumb:**

| Facts | Dimensions |
|---|---|
| Aggregated (sum / avg / count) | Grouped-on |
| Come from logs | Come from snapshots of state |
| Higher volume | Lower volume |
| `INSIDE` aggregation function | `OUTSIDE` the group-by |

**Pitfall — don't redefine a widely-used dimension lightly.**
> "At Airbnb I made a slight change to dim_is_available — from 'did a host set a rule that blocks this night' to 'can a trip be booked that contains this night'. Making that change was a two-year undertaking." [1:54:05]

**The same concept can be both a fact *and* a dimension at once.** The cleanest framing the instructor offers:

> "The state is the dimension, the action is the fact." [1:41:44]

Flipping `dim_is_activated` from false to true is an event with a timestamp (a fact); the resulting boolean column on the user object is a dimension. **Change-Data-Capture (CDC)** sits precisely on this line:

> "CDC is a great example of the extremely blurry line… you model a state change of a dimension as an event or as a fact, and then you can recreate your dimensions at any moment in time based on the stack of changes that have happened. CDC sits right in the middle between a fact and a dimension." [1:44:43]

---

### 2.12 Bucketization of fact-derived dimensions

When you aggregate a fact into a dimension column (e.g. "how many likes did user X give today?"), **bucket the result**. A raw count has too-high cardinality and produces groups-of-one, which fail the law-of-large-numbers threshold.

> "You very rarely, when you're doing these bucketizations, do you want to ever have only one entity in each bucket. That doesn't sit right with me." [1:37:18]

**Heuristic.** 5 buckets is the sweet spot, 10 is the max; slice by actual statistical breakpoints (quartiles, quintiles) rather than numbers pulled out of thin air. Real-world multi-column bucketizations (Airbnb superhost) look at ~3–4 criteria together: ratings, booking count, revenue.

**Pitfall — dimension definitions anchor the product.** Facebook's 5 000-friend cap and LinkedIn's 30 000-connection cap exist because loosening them is a one-way door you cannot reverse.

---

### 2.13 The `datelist_int` structure (Day 2 flagship concept)

**The problem.** "How many monthly active users do we have?" requires looking at 30 days of fact events per user. The naive approach — every day, `GROUP BY` the last 30 days — reprocesses 29 days of unchanged data. At 100 B rows/day that's 3 T rows per query.

**The idea.** Store each user's 30-day activity as a **single 32-bit integer**, where bit *i* (counting from the most significant bit) represents "active *i* days ago".

```
MSB                                                             LSB
 ┌─┐ ┌─┐ ┌─┐ ┌─┐ ┌─┐ ┌─┐ ┌─┐ ┌─┐ ┌─┐ ┌─┐ ... ┌─┐ ┌─┐ ┌─┐ ┌─┐ ┌─┐ ┌─┐
 │1│ │0│ │1│ │1│ │0│ │0│ │1│ │0│ │1│ │0│ ... │1│ │0│ │0│ │0│ │0│ │0│
 └─┘ └─┘ └─┘ └─┘ └─┘ └─┘ └─┘ └─┘ └─┘ └─┘ ... └─┘ └─┘ └─┘ └─┘ └─┘ └─┘
  ^today  ^2 days ago     ^6 days ago         ^26 days ago     ^31
```

> "The most recent data is first, and the oldest data is the last bit." [2:02:45]

**When to use.** Any fixed-window "was the entity active in the last N days" query, where N ≤ ~32 (or ≤ 64 if you use a `BIGINT`). Facebook ran these at 32 bits "because there are 30 days in a month and 32 bits in an integer — just enough."

**Why it works.**
- `BIT_COUNT(datelist) > 0` → monthly-active (at least one bit set).
- `BIT_COUNT(datelist & 0b11111110…0) > 0` → weekly-active (any of the last 7 days set).
- `BIT_COUNT(datelist & 0b10000000…0) > 0` → daily-active.
- Integers compress extraordinarily well.

**Pitfalls.**
- Postgres's `POW(...)` returns `DOUBLE` — you have to cast it to `BIGINT` *before* casting to `BIT(32)` or Postgres will complain.
- You cannot `ARRAY[NULL]::DATE[]` in Postgres — guard your `ARRAY_FILL` cases with `COALESCE`.

---

### 2.14 Shuffle minimization — which SQL keywords are cheap

This isn't "just about Spark" — it defines which fact-data structures give you cheap queries.

| Keyword | Shuffle cost |
|---|---|
| `SELECT` (no window fn) / `FROM` / `WHERE` | None — infinitely parallel |
| `GROUP BY` / `JOIN` / `HAVING` | One shuffle — all rows of a key must land on one machine |
| `ORDER BY` (global, no `PARTITION BY`) | Worst — global sort, single machine |
| `ORDER BY` inside a window fn with `PARTITION BY` | Same as `GROUP BY` |

> "If you have a query that is just SELECT, FROM and WHERE — importantly your select doesn't use a window function — that is considered a query that is infinitely scalable." [2:50:29]

> "Order by is the most painful and least parallelizable keyword in SQL." [2:56:33]

**When to use.** If you must use `ORDER BY`, do it after aggregation when row count is in the thousands. If you're grouping or joining by the same high-cardinality key repeatedly, bucket the table on that key on write — then the `GROUP BY` is shuffle-free.

**Spark specifics.** The shuffle's parallelism is governed by `spark.sql.shuffle.partitions` (default 200). A `GROUP BY user_id` hashes each key to `user_id % 200` and the 200 resulting partitions are the aggregation units — so increasing this knob lets you trade more machines for less per-partition skew.

---

### 2.15 Reduced facts (Day 3 flagship concept)

Three successive schema forms, each 30–100× smaller than the previous:

| Schema | Shape | Row/user/day | Good for |
|---|---|---|---|
| **Raw fact** | `(user_id, time, action, date, props...)` | 10–10 000+ | Narrow ad-hoc questions over days/weeks |
| **Daily aggregate** (metric repository) | `(user_id, metric_name, date, value)` — partitioned on `(date, metric_name)` | 1 per metric | Year-plus horizons, joinable with SCDs |
| **Reduced / array monthly** | `(user_id, month_start, metric_name, value[31])` | 1 per metric per month | 10-year backfills, whole-history analytics |

**Key distinction — the array form is NOT a monthly aggregate.**
> "This is not a monthly aggregate. That's the thing I hope y'all keep in mind — if it was a monthly aggregate this would be boring… The date is an index: 34 is how many likes user 3 gave on July 1st, then three is July 2nd." [2:14:48]

**When to use each.**
- Raw fact: when you need specific rows from a recent window.
- Daily aggregate: default analytics layer. Still joinable with daily-grain dimensions.
- Array monthly: when backfills take days and the answer only needs to be at daily grain.

**Partitioning detail on the daily aggregate.** The metric-repository table isn't just partitioned on `date` — it has a **sub-partition on `metric_name`** too:

> "Your partition on this table is actually not date — your partition is date and metric_name. You have a sub-partition on metric_name so that you can dump in all your metrics into this daily table." [3:11:03]

That's what lets one physical table host dozens of metrics without every query scanning all of them. Facebook's **Deltoid** — the experimentation framework that powers much of its A/B testing — is built on this exact schema.

**Impact at Facebook.** The instructor's own name for the tool built on top of the array schema is the **Long-Term Analysis Framework**:

> "A 10-year backfill would take about a week… once you got the data into this format, instead of taking a week it took a couple hours — three or four hours." [3:17:55]

It was loaded with 50 core metrics × 15 core dimensions and made decade-long "slow-burn" root-cause analyses tractable for the first time.

**Interaction with data governance.** At Facebook, anonymization after 90 days constrained analytical patterns — everyone defaulted to looking only at the last 90 days because older fact data was harder to use. Reduced facts sidestep that because pre-anonymization aggregates can retain more history safely.

**Pitfall the instructor calls out.** You lose the ability to join in dimensions that change mid-month without exploding the array back to daily rows — an unsolved problem he ran up against before leaving Facebook.

---

## 3. End-to-end example — build the reduced-fact array framework

This is the canonical Day 3 lab: start from raw `events`, produce a compressed per-user monthly array of a metric that can still be un-rolled back to daily granularity in a single query. Cumulation pattern identical to Day 2's `users_cumulated` — the same full-outer-join shape.

Assumes Postgres with an `events` table containing `user_id` and `event_time` (stored as text/varchar — the lab casts it).

### Step 1 — Create the array_metrics table

```sql
CREATE TABLE array_metrics (
    user_id       NUMERIC,
    month_start   DATE,
    metric_name   TEXT,
    metric_array  REAL[],
    PRIMARY KEY (user_id, month_start, metric_name)
);
```

`user_id` is `NUMERIC` because the values in `events` exceed `BIGINT` range. `metric_array` is `REAL[]` so the same table can hold integer counts or fractional metrics.

### Step 2 — Write the daily cumulate query

The query that runs on day *D* of the month. Three cases must be handled — first day of month, existing user continuing, new user arriving mid-month:

```sql
INSERT INTO array_metrics
WITH daily_aggregate AS (
    SELECT
        user_id,
        DATE(CAST(event_time AS TIMESTAMP)) AS date,
        COUNT(1) AS num_site_hits
    FROM events
    WHERE DATE(CAST(event_time AS TIMESTAMP)) = DATE '2023-01-01'
      AND user_id IS NOT NULL
    GROUP BY user_id, DATE(CAST(event_time AS TIMESTAMP))
),
yesterday_array AS (
    SELECT *
    FROM array_metrics
    WHERE month_start = DATE '2023-01-01'
)
SELECT
    COALESCE(da.user_id, ya.user_id) AS user_id,
    COALESCE(ya.month_start, DATE_TRUNC('month', da.date)::DATE) AS month_start,
    'site_hits' AS metric_name,
    CASE
        WHEN ya.metric_array IS NOT NULL THEN
            ya.metric_array || ARRAY[COALESCE(da.num_site_hits, 0)]
        WHEN ya.month_start IS NULL
             AND da.date = DATE_TRUNC('month', da.date)::DATE THEN
            -- brand-new user, first of month
            ARRAY[COALESCE(da.num_site_hits, 0)]
        ELSE
            -- brand-new user mid-month: pad with zeros up to today
            ARRAY_FILL(
                0::REAL,
                ARRAY[da.date - DATE_TRUNC('month', da.date)::DATE]
            ) || ARRAY[COALESCE(da.num_site_hits, 0)]
    END AS metric_array
FROM daily_aggregate da
FULL OUTER JOIN yesterday_array ya
    ON da.user_id = ya.user_id
ON CONFLICT (user_id, month_start, metric_name)
DO UPDATE SET metric_array = EXCLUDED.metric_array;
```

Three gotchas the lab burns on:

1. `DATE_TRUNC('month', ...)` returns a `TIMESTAMP`; cast to `DATE` or the column type mismatches.
2. `ARRAY[NULL]::REAL[]` fails — wrap `da.num_site_hits` in `COALESCE(..., 0)`.
3. `ya.month_start` is `NULL` for a brand-new user — you cannot use it inside `ARRAY_FILL`'s size expression. Use `DATE_TRUNC('month', da.date)::DATE` instead, which is always defined.

### Step 3 — Run it once per day for the month

```sql
-- change the two date literals each day; run 31 times
-- day 1: WHERE date = '2023-01-01' , WHERE month_start = '2023-01-01'
-- day 2: WHERE date = '2023-01-02' , WHERE month_start = '2023-01-01'
-- ...
-- day 31: WHERE date = '2023-01-31' , WHERE month_start = '2023-01-01'
```

In production this would be a parameterized Airflow/Python loop, but the pedagogical point is: the same query runs every day, and the `ON CONFLICT DO UPDATE` makes it idempotent.

After day *D*, every user in the current month has exactly *D* elements in their `metric_array`.

**Sanity check:**
```sql
SELECT CARDINALITY(metric_array), COUNT(1)
FROM array_metrics
WHERE month_start = DATE '2023-01-01'
GROUP BY 1;
```
Should collapse to one row with the current day-of-month as the cardinality.

### Step 4 — Expand back to daily granularity when analysts need it

The whole point of the array form is you can un-roll it to daily in a single query with no per-user shuffle:

```sql
WITH agg AS (
    SELECT
        metric_name,
        month_start,
        ARRAY[
            SUM(metric_array[1]),  SUM(metric_array[2]),  SUM(metric_array[3]),
            SUM(metric_array[4]),  SUM(metric_array[5]),  SUM(metric_array[6]),
            SUM(metric_array[7]),  SUM(metric_array[8]),  SUM(metric_array[9]),
            SUM(metric_array[10]), SUM(metric_array[11]), SUM(metric_array[12]),
            SUM(metric_array[13]), SUM(metric_array[14]), SUM(metric_array[15]),
            SUM(metric_array[16]), SUM(metric_array[17]), SUM(metric_array[18]),
            SUM(metric_array[19]), SUM(metric_array[20]), SUM(metric_array[21]),
            SUM(metric_array[22]), SUM(metric_array[23]), SUM(metric_array[24]),
            SUM(metric_array[25]), SUM(metric_array[26]), SUM(metric_array[27]),
            SUM(metric_array[28]), SUM(metric_array[29]), SUM(metric_array[30]),
            SUM(metric_array[31])
        ] AS summed_array
    FROM array_metrics
    GROUP BY metric_name, month_start
)
SELECT
    metric_name,
    month_start + (idx - 1) * INTERVAL '1 day' AS date,
    val AS value
FROM agg
CROSS JOIN UNNEST(summed_array) WITH ORDINALITY AS t(val, idx);
```

> "This explode here — we aren't… every user only has one record. So we can sum everyone up and it's very fast because we just sum them up in the array and we don't ever explode the array. We only explode the array after everything is aggregated." [3:50:22]

The instructor notes `GENERATE_SUBSCRIPTS` / a Python UDF would be cleaner than hardcoding 31 indices — but the above is what's on screen.

### Step 5 — Verify by comparing totals

A daily aggregate built the old way and the expanded reduced-fact query should agree:

```sql
-- Old way (full scan of events)
SELECT DATE(CAST(event_time AS TIMESTAMP)) AS date, COUNT(1) AS v
FROM events
WHERE event_time >= '2023-01-01' AND event_time < '2023-02-01'
  AND user_id IS NOT NULL
GROUP BY 1;

-- New way (from array_metrics, per Step 4)
```

If the per-date totals match, the reduced fact is faithful. At scale, the new way wins by 30–100×.

---

## 4. Summary table — concept → when to use it

| Concept | Use when |
|---|---|
| Normalized facts | Scale is small/medium; integrity and restate-ability matter more than query time |
| Denormalized facts | Join cost is prohibitive (≫ 10 TB, can't broadcast, can't bucket), inline dims at log time instead |
| Who / Where / When / What / How framing | Designing any new fact schema from scratch |
| Quality guarantees (dedup, not-null, parsed types) | Promoting raw logs → curated fact table |
| Thrift / shared schema | Logging is produced in one language and consumed in another — lock them to a shared contract |
| Sampling (1 %) | Directional / aggregate metrics; NEVER for needle-in-haystack (security, fraud) |
| Bucketing on write | You repeatedly `GROUP BY` or join on the same high-cardinality key |
| Sorted-merge bucket (SMB) join | Both sides bucketed and sorted on the join key — eliminates shuffle entirely |
| Short retention on whale tables | Table > ~100 TB, cost outweighs analytical ROI |
| Streaming dedup | Volume fits in memory and dedup window is short (< 30 min) |
| Hourly microbatch dedup (binary-tree merge) | Dedup window is the full day and streaming runs out of memory |
| Treating a state-derived numeric as a dimension | The value is computed from settings/state (e.g. Airbnb price), not an atomic logged event |
| Bucketization (5–10 buckets, from percentiles) | Turning a fact-aggregation column into a groupable dimension |
| `datelist_int` (32-bit activity mask) | Daily/weekly/monthly active-user questions on a ≤ 32-day window |
| Daily aggregate / metric repository | Year-plus analytics that still need to join daily dimensions |
| Reduced fact (monthly array) | Multi-year backfills and whole-history trend analysis where daily-grain dims are optional |
| `SELECT/FROM/WHERE` only | Infinitely parallel — structure your schema so common queries stay in this shape |
| Global `ORDER BY` after aggregation | Only when the post-aggregation row count is in the thousands |
