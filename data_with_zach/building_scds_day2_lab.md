# Building Slowly Changing Dimensions (SCDs) — Day 2 Lab

> Tutorial based on the DataExpert.io *Free Data Engineering Boot Camp* session
> **"Data Modeling — Building Slowly Changing Dimensions (SCDs) — Day 2 Lab"**
> (45:39 runtime, live-coded against Postgres).

---

## 1. What problem does this lab solve?

Dimensional data describes *things* (players, customers, products) rather than events. The values attached to those things drift over time — a player's scoring class moves from `bad` to `average` to `good`, they retire and come back, etc. A cumulative daily snapshot table captures every version, but most questions ("*what was he between 2000 and 2003?*") want the compacted, date-ranged history instead. That compacted form is a **Slowly Changing Dimension Type 2** table.

The instructor frames it this way:

> [00:19] "this time around we are going to be taking those data sets and converting them into slowly changing Dimension type two because remember slowly changing Dimension type two is the gold standard of all the slowly changing Dimension types it's the only one that is purely [idempotent]." — [00:24]

And why that matters:

> [04:34] "we're going to write the query that looks at all of history and creates one SCD record from all of history that's what we're going to do first and then after that we will ... take an existing SCD and then build on top of it incrementally because you can do it either way"

So the lab builds **two** production-grade patterns for materialising an SCD2 table from a cumulative daily fact:

1. **Full-history rebuild** — window-function pipeline that recomputes the whole SCD every day.
2. **Incremental build** — joins yesterday's SCD with today's snapshot and emits only what changed.

Prerequisites (stated in the intro): Postgres via Docker, the Day 1 lab's `players` cumulative table, and an `is_active` column added to it:

> [01:17] "we needed this is `is_active` column in the player table which just says whether or not the player is active in the current season"

---

## 2. Core concepts, in the order the lesson introduces them

### 2.1 SCD Type 2 (the "gold standard")

**One-line definition.** A dimension table where every stable span of attribute values is one row, bounded by `start_season` and `end_season`.

**When to use it.** Whenever a consumer needs to answer point-in-time questions ("*what was X's value on date D?*") but you also want the row count to stay manageable (one row per change, not one per day).

**Why the instructor keeps calling it "idempotent."** Running yesterday's build twice produces exactly the same output — there is no "append the delta" side-effect to mess up. That is the property that makes it safe to re-run in Airflow/dbt and to backfill.

> [00:30] "it's the only one that is purely [idempotent]"

**Pitfall.** If the attributes you're tracking can be `NULL`, naive `=` / `<>` comparisons will silently drop rows. See §2.12 (`IS DISTINCT FROM`).

---

### 2.2 The target table schema

The lab builds the DDL on-screen piece by piece. The final shape:

```sql
CREATE TABLE players_scd (
    player_name     TEXT,
    scoring_class   scoring_class,   -- enum: 'bad' | 'average' | 'good' | 'star'
    is_active       BOOLEAN,
    start_season    INTEGER,
    end_season      INTEGER,
    current_season  INTEGER,
    PRIMARY KEY (player_name, start_season)
);
```

Two things worth calling out from the slides:

- **Two tracked columns on purpose.** This is the whole point of SCD2 — you can close a row the moment *any* of the tracked attributes changes.
  > [02:49] "one of the things that's cool about SCD tables is that like you can actually track multiple columns at once"
- **`current_season` is the "date partition."**
  > [04:03] "in the big data world this current season you could think of as like the date partition of the data table"

**Pitfall — primary key.** The instructor first wrote `PRIMARY KEY (player_name, current_season)` and hit a duplicate-key error on insert. The fix:

> [20:00] "oh because there's a duplicate in the primary key ... the primary key is all three it's the start season end season and the player name ... I think it's actually just player name and start season" — [20:27]

A player has at most **one** row that starts in a given season, so `(player_name, start_season)` is the right uniqueness constraint.

---

### 2.3 Window function `LAG()` — "what was the value last season?"

**Definition.** `LAG(col, 1) OVER (PARTITION BY key ORDER BY time_col)` returns the previous row's `col` within the partition.

**When to use it.** Any time you want to detect a change at row N you need row N−1 in the same row for comparison. That's the whole engine of the full-history rebuild.

**Worked example from the slide:**

```sql
SELECT
    player_name,
    current_season,
    scoring_class,
    is_active,
    LAG(scoring_class, 1) OVER (
        PARTITION BY player_name ORDER BY current_season
    ) AS previous_scoring_class,
    LAG(is_active, 1) OVER (
        PARTITION BY player_name ORDER BY current_season
    ) AS previous_is_active
FROM players;
```

Running this with AC Green the instructor shows:

> [06:59] "here is AC Green 1996 he was bad and ... is active is true right his previous scoring class and previous is active these are both null ... because he didn't play in 1995 or there's no data for 1995 so that makes sense"

That first-row NULL is load-bearing — it means "this is the player's first season in the data set."

**Pitfall.** Empty table cells in the Postgres client render identically to `false`; the instructor points this out explicitly:

> [07:14] "when it's a line like this that means null if it's empty that means false"

Wrap everything so far in a CTE called `with_previous`:

```sql
WITH with_previous AS (
    SELECT
        player_name,
        current_season,
        scoring_class,
        is_active,
        LAG(scoring_class, 1) OVER (
            PARTITION BY player_name ORDER BY current_season
        ) AS previous_scoring_class,
        LAG(is_active, 1) OVER (
            PARTITION BY player_name ORDER BY current_season
        ) AS previous_is_active
    FROM players
)
SELECT * FROM with_previous;
```

---

### 2.4 Change indicator

**Definition.** A `0/1` flag marking the seasons where *any* tracked attribute differs from the previous season.

**When to use it.** Any time you need to partition a timeline into contiguous "same-value" runs. Change indicators are the building block for streak detection.

**First attempt (two indicators, one per column) — the instructor quickly abandons this:**

```sql
CASE WHEN scoring_class <> previous_scoring_class THEN 1 ELSE 0 END
    AS scoring_class_change_indicator,
CASE WHEN is_active <> previous_is_active THEN 1 ELSE 0 END
    AS is_active_change_indicator
```

**Why he combines them — the pitfall:**

> [10:42] "it gets complicated if we have two indicators like this in this pattern so what we actually want to do is combine these into one single indicator"

**Final combined version (inside CTE `with_indicators`):**

```sql
WITH with_indicators AS (
    SELECT *,
        CASE
            WHEN scoring_class <> previous_scoring_class THEN 1
            WHEN is_active    <> previous_is_active    THEN 1
            ELSE 0
        END AS change_indicator
    FROM with_previous
)
SELECT * FROM with_indicators;
```

Instructor running it on a noisy player:

> [09:12] "Aaron Brooks you see how like he went from bad to average and then he went from average to good ... so it looks like he changed two times like in back back to back Seasons"

---

### 2.5 Streak identifier (`SUM()` over an ordered partition)

**Definition.** A cumulative sum of `change_indicator` within a player's timeline — it increments by 1 every time the attributes change, giving every contiguous stable span a unique integer id.

**When to use it.** This is the canonical trick for collapsing "every day the value stayed the same" into one row. Once you have it, the span is `GROUP BY (key, streak_identifier)`.

```sql
WITH with_streaks AS (
    SELECT *,
        SUM(change_indicator) OVER (
            PARTITION BY player_name ORDER BY current_season
        ) AS streak_identifier
    FROM with_indicators
)
SELECT * FROM with_streaks;
```

Instructor walking through AC Green:

> [12:38] "you see how streak identifier — okay so he did change here ... he became inactive at this point so you see how his identifier changed to one and then it looks like he was just inactive for like the rest of the data set"

So AC Green yields two streaks: streak 0 (active, 1996 → 2000) and streak 1 (inactive, 2001 → 2022). Exactly what an SCD2 row looks like.

---

### 2.6 Collapsing streaks via aggregation

**Definition.** `GROUP BY (player_name, streak_identifier, scoring_class, is_active)` with `MIN(current_season) AS start_season, MAX(current_season) AS end_season` turns every streak into one row.

> [13:40] "we essentially can aggregate on this identifier right because if we do a Min and a Max on this identifier for the season that will collapse all of these rows"

**When to use it.** This is the *only* place the full-history rebuild actually reduces row count — everything above is a window function on the full data.

```sql
SELECT
    player_name,
    scoring_class,
    is_active,
    streak_identifier,
    MIN(current_season) AS start_season,
    MAX(current_season) AS end_season
FROM with_streaks
GROUP BY player_name, streak_identifier, is_active, scoring_class;
```

**Note on `streak_identifier` in the output.** You typically *group by* it but do *not* project it into the final SCD table — it's scaffolding, not a business column. The instructor leaves it in during the demo to aid the order-by.

> [15:43] "a lot of times like when people do this pattern they actually ... you Group by streak identifier but you don't include it in the data set"

---

### 2.7 Filtering the training window

**Definition.** Truncate the input to `current_season <= 2021` so that 2022 can be held out as the day for the incremental-build demo.

```sql
... FROM with_streaks
WHERE current_season <= 2021
GROUP BY ...
```

> [16:47] "I'm going to say where current season is less than or equal to 2021 just so that we can use 2022 in the incremental build of this"

---

### 2.8 `INSERT INTO` and the primary-key fix

**Worked example.**

```sql
INSERT INTO players_scd
SELECT
    player_name,
    scoring_class,
    is_active,
    start_season,
    end_season,
    2021 AS current_season
FROM (
    ... -- the full with_streaks aggregation from §2.6 + §2.7
) s;
```

**Pitfall.** As noted in §2.2, the first run fails with `duplicate key` because the original `PRIMARY KEY (player_name, current_season)` is wrong — *all* rows inserted in one run have the same `current_season = 2021`. Drop and recreate with `PRIMARY KEY (player_name, start_season)`.

---

### 2.9 Why the full-history rebuild can hurt — and why it often doesn't

**Definition.** The full rebuild scans every historical row every run and applies two stacked window functions before the one aggregation.

**When the instructor calls it out as expensive:**

> [21:56] "the big expensive parts of this query are these windows right like look how many times we have to slice this up ... you actually do window functions on the entire data set ... you never crunch the data down anywhere ... it's only at the very end when you do this big group buy that you end up actually shrinking the data volume at all"

**Pitfall — skew from "fast-changing" dimensions.** If one key produces many streaks, its partition is disproportionately large:

> [24:38] "if you have some people or some dimensions in your data set that are not as slowly changing as other ones then the problem here is that you get a lot of streaks for that specific user and then that blows up the cardinality of this"

**When to actually use it anyway.** Dimensional data is tiny relative to fact data:

> [25:25] "dimensional data really isn't that big ... even at Facebook when it's like billions it still isn't that big compared to like where the fact data goes ... the fact data is just like can be billions and trillions and just really really really large"

> [25:42] "that was one big thing that was different between Airbnb and Facebook ... this query probably wouldn't fly at Facebook because they have billions of users whereas at Airbnb there's like millions of users"

Rule of thumb from the video: millions of keys → window-function rebuild is fine; billions of keys → go incremental.

---

### 2.10 Incremental build — the three input CTEs

**Definition.** The incremental pattern splits yesterday's SCD and today's snapshot into three sets and recombines them. It never scans full history.

- **`last_season_scd`** — SCD rows still open at the cutover season.
- **`historical_scd`** — SCD rows already closed *before* the cutover — these are passed through unchanged.
- **`this_season_data`** — today's cumulative snapshot.

```sql
WITH last_season_scd AS (
    SELECT *
    FROM players_scd
    WHERE current_season = 2021
      AND end_season     = 2021
),
historical_scd AS (
    SELECT
        player_name, scoring_class, is_active, start_season, end_season
    FROM players_scd
    WHERE current_season = 2021
      AND end_season < 2021
),
this_season_data AS (
    SELECT *
    FROM players
    WHERE current_season = 2022
)
```

**Why `historical_scd` exists (mini-motivation).** Some players' stories are finished — Michael Jordan's 1996 row won't change in 2023:

> [27:38] "if someone has already like for example Michael Jordan he like retired in 1997 and then he came back in 2001 those records are never going to change even if something happens in 2023 there's nothing that can change those records because they have already started and ended"

**Pitfall — schema mismatch in the `UNION ALL`.** `historical_scd` initially selected `*` and pulled in `current_season`, which the other branches don't carry. The instructor fixes it by listing columns explicitly:

> [41:23] "historical SCD has ... current season in it ... we don't actually ever use current season in that table so what we can do here is we can just pop in player name scoring class is active start season end season"

---

### 2.11 Categorising records: unchanged / changed / new

**Definition.** A player from today's snapshot is in exactly one of three buckets:

- **Unchanged** — joined `last_season_scd` by name, tracked attributes equal. Extend the span by one season.
- **Changed** — joined `last_season_scd` by name, tracked attributes differ. Emit **two rows**: the closed old row + a new row starting this season.
- **New** — no match in `last_season_scd`. Emit one row starting and ending this season.

```mermaid
flowchart LR
    TS["this_season_data<br/>(today, current_season=2022)"] --> J["LEFT JOIN last_season_scd (LS)<br/>ON LS.player_name = TS.player_name"]
    J -->|"LS.* matches<br/>AND attrs equal"| U["unchanged_records<br/>(extend end_season)"]
    J -->|"LS.* matches<br/>AND attrs differ"| C["changed_records<br/>(close old + open new)"]
    J -->|"LS.player_name IS NULL"| N["new_records<br/>(brand new player)"]
```

---

### 2.11.1 `unchanged_records`

```sql
unchanged_records AS (
    SELECT
        ts.player_name,
        ts.scoring_class,
        ts.is_active,
        ls.start_season,
        ts.current_season AS end_season
    FROM this_season_data ts
    JOIN last_season_scd ls
      ON ls.player_name = ts.player_name
    WHERE ts.scoring_class = ls.scoring_class
      AND ts.is_active     = ls.is_active
)
```

> [31:50] "for the records that don't change we're just going to increase it by one"

Note this is an **inner** `JOIN`, not `LEFT JOIN` — new players must not leak into this bucket.

---

### 2.11.2 `changed_records` — the tricky one

For a changed player you need **two** output rows from **one** input row. The instructor's postgres-friendly solution:

1. Define a composite type so rows can be packed into an array.
2. Use `UNNEST(ARRAY[ROW(...)::scd_type, ROW(...)::scd_type])` to explode one pair into two rows.

```sql
CREATE TYPE scd_type AS (
    scoring_class scoring_class,
    is_active     BOOLEAN,
    start_season  INTEGER,
    end_season    INTEGER
);
```

> [36:00] "we actually have to create a type here cuz postgress is weird ... in spark and other places you don't have to worry about this cuz spark can just handle it"

```sql
changed_records AS (
    SELECT
        ts.player_name,
        UNNEST(ARRAY[
            ROW(
                ls.scoring_class,
                ls.is_active,
                ls.start_season,
                ls.end_season
            )::scd_type,
            ROW(
                ts.scoring_class,
                ts.is_active,
                ts.current_season,
                ts.current_season
            )::scd_type
        ]) AS records
    FROM this_season_data ts
    LEFT JOIN last_season_scd ls
      ON ls.player_name = ts.player_name
    WHERE (ts.scoring_class <> ls.scoring_class
        OR ts.is_active     <> ls.is_active)
)
```

Then flatten the composite back into columns:

```sql
unnested_changed_records AS (
    SELECT
        player_name,
        (records::scd_type).scoring_class AS scoring_class,
        (records::scd_type).is_active     AS is_active,
        (records::scd_type).start_season  AS start_season,
        (records::scd_type).end_season    AS end_season
    FROM changed_records
)
```

**Pitfall — `NULL` semantics in the `WHERE`.** This is the single biggest assumption in the lab and the instructor is explicit about it:

> [44:00] "my big assumption in this query that like we didn't even really talk about is the fact that I assume that is active and scoring class are essentially never null right because if they're if they ever get null or nullified or whatever then it kind of breaks this pattern ... null doesn't equal null right and like ... it would get filtered out here whenever you do a comparison like that"

> [44:41] "there's like another one there's like `IS DISTINCT FROM` and that's where like you can actually handle null in these cases"

If either tracked column can be `NULL`, rewrite the comparison:

```sql
WHERE ts.scoring_class IS DISTINCT FROM ls.scoring_class
   OR ts.is_active     IS DISTINCT FROM ls.is_active
```

---

### 2.11.3 `new_records`

```sql
new_records AS (
    SELECT
        ts.player_name,
        ts.scoring_class,
        ts.is_active,
        ts.current_season AS start_season,
        ts.current_season AS end_season
    FROM this_season_data ts
    LEFT JOIN last_season_scd ls
      ON ts.player_name = ls.player_name
    WHERE ls.player_name IS NULL
)
```

> [39:55] "left join last season SCD on ts.player_name equals ls.player_name and this is going to be where ls.player_name is null"

---

### 2.12 Final assembly — `UNION ALL`

```sql
SELECT * FROM historical_scd
UNION ALL SELECT * FROM unchanged_records
UNION ALL SELECT * FROM unnested_changed_records
UNION ALL SELECT * FROM new_records;
```

All four branches must project the same five columns in the same order: `player_name, scoring_class, is_active, start_season, end_season`.

---

### 2.13 Tradeoff: incremental is cheaper but sequential

> [42:07] "it's processing a lot less data because we're only processing the compacted 2021 records and then the 2022 records so this is probably processing like about 20 times less data"

> [45:24] "this query will work way faster but it also has a sequential problem right where because now we are depending on yesterday's data ... it makes it a little bit harder to like backfill"

The window-function version can regenerate any historical cutoff in parallel. The incremental version has to be replayed in order — if a middle day is bad, every day after it is wrong until you re-run them in sequence.

---

## 3. End-to-end lab — run this in order

### Pipeline overview

```mermaid
flowchart TD
    subgraph FullRebuild["Step A — Full-history rebuild (one-shot seed)"]
        P1[players] --> W1[with_previous<br/>LAG]
        W1 --> W2[with_indicators<br/>CASE WHEN change]
        W2 --> W3[with_streaks<br/>SUM OVER]
        W3 --> AGG[GROUP BY<br/>MIN/MAX seasons]
        AGG --> SEED[players_scd<br/>through 2021]
    end
    subgraph Incremental["Step B — Incremental for 2022"]
        SEED --> LS[last_season_scd<br/>end_season=2021]
        SEED --> HIST[historical_scd<br/>end_season&lt;2021]
        P2[players where<br/>current_season=2022] --> TS[this_season_data]
        LS --> UC[unchanged_records]
        TS --> UC
        LS --> CH[changed_records<br/>+ UNNEST]
        TS --> CH
        CH --> UN[unnested_changed_records]
        LS --> NR[new_records<br/>LEFT JOIN IS NULL]
        TS --> NR
        HIST --> U[UNION ALL]
        UC --> U
        UN --> U
        NR --> U
        U --> OUT[players_scd<br/>through 2022]
    end
```

### Step 1 — Prerequisites

Clone the boot-camp repo, bring up the Postgres container via Docker, and load the Day 1 cumulative `players` table with the `is_active` column added. Confirm it has rows back to 1996:

```sql
SELECT player_name, scoring_class, is_active, current_season
FROM players
WHERE current_season = 2022
LIMIT 5;
```

### Step 2 — Create the target table

```sql
CREATE TABLE players_scd (
    player_name     TEXT,
    scoring_class   scoring_class,
    is_active       BOOLEAN,
    start_season    INTEGER,
    end_season      INTEGER,
    current_season  INTEGER,
    PRIMARY KEY (player_name, start_season)
);
```

(If you first create it with the wrong primary key, `DROP TABLE players_scd;` and recreate.)

### Step 3 — Full-history rebuild through 2021

```sql
INSERT INTO players_scd
WITH with_previous AS (
    SELECT
        player_name,
        current_season,
        scoring_class,
        is_active,
        LAG(scoring_class, 1) OVER (
            PARTITION BY player_name ORDER BY current_season
        ) AS previous_scoring_class,
        LAG(is_active, 1) OVER (
            PARTITION BY player_name ORDER BY current_season
        ) AS previous_is_active
    FROM players
    WHERE current_season <= 2021
),
with_indicators AS (
    SELECT *,
        CASE
            WHEN scoring_class <> previous_scoring_class THEN 1
            WHEN is_active     <> previous_is_active     THEN 1
            ELSE 0
        END AS change_indicator
    FROM with_previous
),
with_streaks AS (
    SELECT *,
        SUM(change_indicator) OVER (
            PARTITION BY player_name ORDER BY current_season
        ) AS streak_identifier
    FROM with_indicators
)
SELECT
    player_name,
    scoring_class,
    is_active,
    MIN(current_season) AS start_season,
    MAX(current_season) AS end_season,
    2021 AS current_season
FROM with_streaks
GROUP BY player_name, streak_identifier, is_active, scoring_class;
```

### Step 4 — Sanity-check the seed

```sql
SELECT *
FROM players_scd
WHERE player_name = 'Michael Jordan'
ORDER BY start_season;
```

You should see his retirement break rendered as separate spans.

### Step 5 — Create the composite type (Postgres only)

```sql
CREATE TYPE scd_type AS (
    scoring_class scoring_class,
    is_active     BOOLEAN,
    start_season  INTEGER,
    end_season    INTEGER
);
```

### Step 6 — Incremental build for 2022

```sql
INSERT INTO players_scd
WITH last_season_scd AS (
    SELECT *
    FROM players_scd
    WHERE current_season = 2021
      AND end_season     = 2021
),
historical_scd AS (
    SELECT
        player_name, scoring_class, is_active, start_season, end_season
    FROM players_scd
    WHERE current_season = 2021
      AND end_season < 2021
),
this_season_data AS (
    SELECT *
    FROM players
    WHERE current_season = 2022
),
unchanged_records AS (
    SELECT
        ts.player_name,
        ts.scoring_class,
        ts.is_active,
        ls.start_season,
        ts.current_season AS end_season
    FROM this_season_data ts
    JOIN last_season_scd ls
      ON ls.player_name = ts.player_name
    WHERE ts.scoring_class = ls.scoring_class
      AND ts.is_active     = ls.is_active
),
changed_records AS (
    SELECT
        ts.player_name,
        UNNEST(ARRAY[
            ROW(
                ls.scoring_class,
                ls.is_active,
                ls.start_season,
                ls.end_season
            )::scd_type,
            ROW(
                ts.scoring_class,
                ts.is_active,
                ts.current_season,
                ts.current_season
            )::scd_type
        ]) AS records
    FROM this_season_data ts
    LEFT JOIN last_season_scd ls
      ON ls.player_name = ts.player_name
    WHERE (ts.scoring_class <> ls.scoring_class
        OR ts.is_active     <> ls.is_active)
),
unnested_changed_records AS (
    SELECT
        player_name,
        (records::scd_type).scoring_class AS scoring_class,
        (records::scd_type).is_active     AS is_active,
        (records::scd_type).start_season  AS start_season,
        (records::scd_type).end_season    AS end_season
    FROM changed_records
),
new_records AS (
    SELECT
        ts.player_name,
        ts.scoring_class,
        ts.is_active,
        ts.current_season AS start_season,
        ts.current_season AS end_season
    FROM this_season_data ts
    LEFT JOIN last_season_scd ls
      ON ts.player_name = ls.player_name
    WHERE ls.player_name IS NULL
)
SELECT player_name, scoring_class, is_active, start_season, end_season,
       2022 AS current_season
FROM (
    SELECT * FROM historical_scd
    UNION ALL SELECT * FROM unchanged_records
    UNION ALL SELECT * FROM unnested_changed_records
    UNION ALL SELECT * FROM new_records
) combined;
```

### Step 7 — Verify

Pick a player who changed in 2022:

```sql
SELECT *
FROM players_scd
WHERE player_name = 'Aaron Henry'
ORDER BY start_season;
```

You should see the old open row closed at 2021 and a new 2022 row opened.

### Step 8 — Harden for NULLs before production

Every `=` / `<>` on `scoring_class` or `is_active` in steps 3 and 6 should be switched to `IS [NOT] DISTINCT FROM` if either column is nullable.

---

## 4. Summary — concept to when-to-use

| Concept | When to use it |
|---|---|
| SCD Type 2 | Tracking point-in-time dimensional attributes while keeping row count bounded by change frequency. |
| Idempotent rebuild | Any pipeline step where replaying yesterday's run must not corrupt output (Airflow / dbt / backfills). |
| Track multiple columns | Any dimension where several attributes can change independently — close the row on *any* change. |
| `LAG()` window | Detecting row-over-row changes without a self-join; foundation of streak detection. |
| Change indicator (`CASE WHEN ... <> ...`) | Marking transition rows — step 1 of collapsing runs into spans. |
| Streak identifier (`SUM(flag) OVER (PARTITION BY key ORDER BY time)`) | Assigning a stable id to each contiguous same-value run, so you can `GROUP BY` it. |
| `GROUP BY ... MIN/MAX(time)` | Final collapse from "per-day" to "per-span." |
| Full-history rebuild | Dimensional datasets up to ~millions of keys; when simplicity, parallel backfill, and idempotence matter more than compute. |
| Incremental build | Billion-key dimensional tables where full rescan is too expensive — at the cost of a sequential dependency on yesterday's output. |
| `last_season_scd` / `historical_scd` split | Keeps closed rows out of the re-processing path — they are passed through untouched. |
| Inner `JOIN` for unchanged bucket | Excluding new players that have no `last_season_scd` match — they belong in `new_records`. |
| `CREATE TYPE` + `ARRAY[ROW(...)::type, ROW(...)::type]` + `UNNEST` | Emitting multiple rows per input row in Postgres (Spark can skip this ceremony). |
| `LEFT JOIN ... WHERE ls.player_name IS NULL` | Finding rows present in today's snapshot but absent in yesterday's dimension — i.e. new entities. |
| `UNION ALL` final assembly | Stitching the four branches (historical + unchanged + unnested_changed + new) back into one dimension. |
| `IS DISTINCT FROM` | Whenever any tracked attribute is nullable — plain `=` / `<>` drop `NULL`-vs-`NULL` matches silently. |
| Primary key `(entity, start_season)` | Correct uniqueness constraint for an SCD2 row; `(entity, current_season)` fails because all rebuild rows share one `current_season`. |
