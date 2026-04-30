# High-Performance Apache Spark

**Source:** [Advanced Apache Spark — DataExpert.io Free Boot Camp](https://youtu.be/JriG4d9o2Mk) — Data with Zach (70:16)
**Method:** Native English captions + tesseract OCR over **1054 sampled frames (1 every 4 seconds)** — 750 distinct slide-states. Slide bullet text reproduced verbatim. The second half (~34:00 onward) is live-coded in a Jupyter notebook running Scala; the code snippets below are reconstructed from the stable-state frames plus the instructor's spoken commentary.

## What this course covers

From the opening slide ([00:08]–[00:28]), verbatim:

> **Advanced Apache Spark**
> - Differences between Spark Server & Spark Notebooks
> - PySpark and Scala Spark usage scenarios
> - Implications of using UDFs
> - Is a PySpark UDFs are inferior to Scala Spark UDFs

The instructor's framing [00:05]:
> "We're going to be covering all the nitty-gritty details of Spark — like when should you use Spark server versus Spark notebooks, when should you use PySpark versus Scala Spark, what happens when you use UDFs, is a PySpark UDF worse than a Scala Spark UDF... then later on, Spark also has a ton of APIs that we need to cover — the DataFrame API, the Spark SQL API, the RDD API and the Dataset API — and we're going to go into great detail about each one and when you should pick which API depending on what job you're working on."

---

## 1. Spark Server vs. Spark Notebooks

### 1.1 The slide (verbatim, [01:00])

> **Spark Server vs Spark Notebook**
> - **Spark Server (how Airbnb does it)**
>   - Every run is fresh, things get uncached automatically
>   - Nice for testing
> - **Notebook (how Netflix does it)**
>   - Make sure to call `unpersist()`

### 1.2 When to use which

**Spark Server** — submit a compiled jar via `spark-submit`:
> "You have to submit your Spark job via the CLI... you pass it a Java class with a run method... you have to upload a jar and then that jar gets ran. That's literally how Airbnb does it." [01:10]

- **Upside:** Production-equivalent runs. "When I submit my job via dev, however it's going to run, it's going to run like that in production as well." [02:51]
- **Downside:** The jar upload is slow if you have many dependencies — "a couple minutes to upload the jar" [02:28].

**Notebooks** — long-lived `SparkSession` you iterate against:
> "With the notebook you just have one Spark session that stays live, and then you have to terminate it later. Whereas with the Spark server, the session will run when you submit the job and just run until it completes." [01:44]

- **Upside:** Fast iteration.
- **Downside** (important pitfall): **Dev ≠ prod because of stale caches.** "If you're running it a bunch of times and you're using caching, the notebook is not going to mirror what production is going to do." [02:32]

### 1.3 Databricks considerations slide (verbatim, [03:16])

> **Databricks consideration**
> - Considerations
>   - Databricks should be connected with Github
>   - PR review process for EVERY change
>   - CI/CD check

---

## 2. Caching & Temporary Views

### 2.1 The slide (verbatim, [05:36])

> **Caching and Temporary Views**
> - Temporary views
>   - ALWAYS GET RECOMPUTED UNLESS CACHED
> - Caching
>   - Storage Levels
>     - `MEMORY_ONLY`
>     - `DISK_ONLY`
>     - `MEMORY_AND_DISK` (the default)
>   - Caching really only is good if it fits into memory.
>   - Otherwise there's probably a staging table in your pipeline you're missing!
>   - In notebooks,
>     - Call `unpersist` when you're done otherwise the cached data will just hang out!

### 2.2 Three things the instructor stressed

1. **Temporary views don't cache.** Every `SELECT * FROM my_view` re-runs the full DAG unless you explicitly `.cache()` the underlying DataFrame [05:48].
2. **`DISK_ONLY` is an anti-pattern.** "If you're writing to disk, that's not the right way to go. Write to a staging table instead — then you can look at the data, and if the job fails halfway through you can see the intermediate steps." [56:49]
3. **Cache only helps on second use.** "Caching only really gives you a benefit in Spark when you are reusing stuff... the cached plan is actually *more* [expensive on first run] because caching is one more step." [55:08]

---

## 3. Caching vs. Broadcast

Slide at [11:20] (expanded at [13:00]), verbatim:

> **Caching vs Broadcast**
> - **Caching**
>   - Stores pre-computed values for re-use
>   - Stays partitioned
> - **Broadcast Join**
>   - Small data that gets cached and shipped in entirety to each executor

Key mechanical difference [11:35]:
- **Cache** — the dataset stays *partitioned*. "When a join happens it's still going to be in the partitioned-up dataset."
- **Broadcast** — the dataset is *shipped whole* to every executor. "Broadcast joins have to ship the whole dataset... you get one partition. The entire dataset needs to be pretty small — a couple gigabytes is probably the most you're going to work with."

### 3.1 Broadcast JOIN optimization (slide at [13:42])

> **Broadcast JOIN optimization**
> - Broadcast JOINs prevent Shuffle
> - **GOOD!**
> - The threshold is set
>   - `spark.sql.autoBroadcastJoinThreshold`
> - You can explicitly wrap a dataset with `broadcast(df)` too!

Why this matters [14:00]: A normal join triggers a shuffle, which in turn destroys sort order (kills run-length encoding — see §10) and is one of the most expensive ops in Spark. If one side of the join is small enough to broadcast, you skip the shuffle entirely.

**Two ways to trigger it:**
- **Implicit:** Spark auto-broadcasts when the planner sees one side is under `spark.sql.autoBroadcastJoinThreshold` (default 10 MB).
- **Explicit:** wrap the small side yourself:
  ```scala
  import org.apache.spark.sql.functions.broadcast
  big_df.join(broadcast(small_df), "key")
  ```

**Rule of thumb:** if one side fits in a few GB, prefer `broadcast(small_df).join(big_df, ...)`.

---

## 4. PySpark Quirks vs. Scala

Slide at [17:12]: **PySpark quirks vs Scala**

The core performance gap [17:20]:
- Every row moving through a Python UDF has to be **serialized** from the JVM to Python, processed, then **deserialized** back — every single row.
- Scala UDFs run in-JVM, so no cross-runtime serialization.
- **Apache Arrow optimizations** in recent Spark versions have closed most of this gap for vectorized ops, but not for row-at-a-time UDFs.

> "Python UDFs — you want to be a little bit careful there. And that's going to be one of like when people ask 'should you use PySpark or Scala Spark?' — most people when they write their Spark code don't use UDFs. It's very Niche. Like one in 100 pipelines use UDFs, it's very rare." [20:03]

**The instructor's recommendation** [22:08]:
> "Generally speaking I would say you want to learn PySpark. A much larger percent of the jobs are going to be using PySpark... because the performance considerations I'm talking about in terms of UDFs — most pipelines don't need UDFs."

---

## 5. UDFs

Slide at [19:40]. The two things Scala Spark gives you that PySpark doesn't [20:17]:
1. **More performant UDFs** (no JVM↔Python serialization).
2. **The Dataset API** (see §6).

---

## 6. DataFrame vs. Dataset vs. SparkSQL

Slide at [23:36]. Key callout: **Dataset is Scala only!** [23:40]

### 6.1 Differences

| API | Language | Schema | Null handling | Best for |
|---|---|---|---|---|
| **SparkSQL** | SQL string | Late (at plan time) | Returns null silently | Iterating quickly with data scientists. |
| **DataFrame** | PySpark or Scala | Late | Returns null silently | Long-haul pipelines in PySpark. |
| **Dataset** | Scala only | **Compile-time**, via case classes + `Option[T]` for nullable columns | Null-pointer exception at runtime if a non-nullable column has null → pipeline fails loudly | Long-haul pipelines in Scala Spark; test fixtures generation. |

### 6.2 The instructor's decision rule (transcript [27:25])

> "If you are building a pipeline and you're iterating on it quickly with data scientists — use Spark SQL. If you are building a pipeline for the long haul and you're using PySpark — use DataFrame. If you're building a pipeline for the long haul and you're using Scala Spark — use the Dataset API."

### 6.3 Why Dataset API matters for testing [25:01]

> "With the Dataset API you don't have to create any named tuples because those tuples already exist — they're an integral part of the pipeline. So your unit and integration tests can just use the schema that's part of the pipeline to generate the fake data. You have a tighter integration there."

---

## 7. Parquet + Run-Length Encoding (review)

Slide at [28:00], verbatim:
> **Parquet**
> - An amazing file format
>   - Run-length encoding allows for powerful compression
> - **Don't use global `.sort()`**
>   - Painful, slow, annoying
> - **Use `.sortWithinPartitions`**
>   - Parallelizable, gets you good distribution

Recap of the Day-1 material, but re-stressed here: Iceberg uses Parquet as its default format, and Parquet leans heavily on RLE. RLE only pays when duplicate values are *adjacent* — so **sort before writing** whenever a column has long value runs. [28:37]

**Key addition: how to sort.** Avoid global `df.sort(...)` — it forces a single-node sort and serializes the whole pipeline. Use `df.sortWithinPartitions(...)` instead — each executor sorts its own partition in parallel, and RLE still benefits because each partition's rows are locally sorted on disk.

---

## 8. Spark Tuning

### 8.1 Executor memory (slide at [30:00])

> **Spark Tuning — Executor Memory**
> Don't just set to 16 GBs and call it a day, wastes a lot

> "I've seen this happen so many times in big tech — people think 'my time is worth a lot; might as well make it a little bit more wasteful so I never have to troubleshoot.' I don't like that mentality. At least think about it so you don't just waste memory in the cloud." [30:22]

### 8.2 Driver memory

> "Only needs to be bumped up if you're calling `df.collect()` or you have a very complex job. Those are the two memory tunings." [31:00]

### 8.3 Shuffle partitions

**The default is 200.** Why? Unclear (even to the instructor). What matters is picking the right value for *your* job.

> "Aim for ~100 MBs per partition to get the right sized output datasets!" (slide at [31:12])

**Back-of-envelope:** `partitions = output_size / ~100-200 MB`.
> "If your output dataset is 20 gigs, 20 gigs / 100 MBs ≈ 200... err, 2000. Try 1000, 2000, 3000 — 50% lower and 50% higher — then look at job performance; one will usually be a clear winner given you pick such big differences." [32:48]

### 8.4 Adaptive Query Execution (AQE)

> "AQE saves so many lives and so much suffering and pain. AQE is really good for skewed datasets, but you don't just want to enable it on the off-chance — only once you're sure your dataset is skewed. Then Spark will make good work of the skew for you and you don't have to do anything else." [33:23]

---

## 9. Live demo — Dataset API in Scala

Everything from [34:00] on is in a Jupyter notebook with a Spark Iceberg kernel. The repo has Docker containers for Iceberg, MinIO, MC, and Spark-Iceberg [34:48]; access at `localhost:8888`.

### 9.1 Case classes with `Option[T]` for nullable columns

```scala
import org.apache.spark.sql.SparkSession
val sparkSession = SparkSession.builder.appName("Jupyter").getOrCreate()

// Option[T] signals "this column can be null"
case class Event(
    user_id:    Option[Integer],
    device_id:  Option[Integer],
    referrer:   Option[String],    // nullable
    host:       String,            // required
    url:        String,            // required
    event_time: String             // required
)

case class Device(
    device_id:   Integer,
    browser_type: String,
    os_type:      String,
    device_type:  String
)

case class EventWithDeviceInfo(
    user_id:      Integer,
    device_id:    Integer,
    browser_type: String,
    os_type:      String,
    device_type:  String,
    host:         String,
    event_time:   String
)
```

The force behind `Option`: if `host` is defined as `String` (not `Option[String]`) and a null appears in the data, **the pipeline fails loudly with a null-pointer exception**. That's a feature, not a bug — it enforces your null assumptions at runtime.

### 9.2 Reading CSV → typed Dataset

```scala
import sparkSession.implicits._

val events = sparkSession.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/home/iceberg/data/events.csv")

val devices = sparkSession.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/home/iceberg/data/devices.csv")

events.createOrReplaceTempView("events")
devices.createOrReplaceTempView("devices")

// Three equivalent filters — pick the API that matches your needs:
val filteredViaDataFrame = events.toDF()
    .where($"user_id".isNotNull && $"device_id".isNotNull)

val filteredViaSparkSql = sparkSession.sql(
    "SELECT * FROM events WHERE user_id IS NOT NULL AND device_id IS NOT NULL"
)

val filteredViaDataset = events.as[Event]        // <— type-safe from here
    .filter(e => e.user_id.isDefined && e.device_id.isDefined)
```

### 9.3 `joinWith` returns a typed tuple

```scala
val combinedViaDatasets = filteredViaDataset
    .joinWith(
        devices,
        events("device_id") === devices("device_id"),
        "inner"
    )
    .map { case (event: Event, device: Device) =>
        EventWithDeviceInfo(
            user_id      = event.user_id.get,
            device_id    = device.device_id,
            browser_type = device.browser_type,
            os_type      = device.os_type,
            device_type  = device.device_type,
            host         = event.host,
            event_time   = event.event_time
        )
    }
```

The `joinWith` + pattern-match pattern is the Dataset API's signature move: the output is a typed `Dataset[EventWithDeviceInfo]`, not an untyped `DataFrame`.

### 9.4 UDFs — two flavors in Scala

**Pure Scala on a Dataset** (no UDF boilerplate needed):
```scala
def toUppercase(s: String): String = s.toUpperCase

val uppercased = combinedViaDatasets.map { row: EventWithDeviceInfo =>
    row.copy(browser_type = toUppercase(row.browser_type))
}
```

**Registered UDF for the DataFrame API** (needs the `_` to pass the function as a value):
```scala
import org.apache.spark.sql.functions.udf

val toUppercaseUDF = udf(toUppercase _)

val uppercasedDf = filteredViaDataFrame.select(
    $"user_id",
    $"device_id",
    toUppercaseUDF($"browser_type").as("browser_type"),
    $"event_time"
)
```

> "I personally really like doing it this way [pure Scala on Dataset] because then you don't have this extra UDF definition — you're just working in pure Scala." [47:53]

### 9.5 Creating mock data from the case class (test fixtures)

```scala
val dummyData = List(
    Event(
        user_id    = Some(1),
        device_id  = Some(2),
        referrer   = Some("LinkedIn"),
        host       = "exactly.com",
        url        = "sign_up",
        event_time = "2020-01-01"
    )
    // ... more rows
)

val dummyDataset = dummyData.toDS  // typed Dataset[Event]
```

---

## 10. Caching demo

All from the `Caching.ipynb` notebook [49:00].

```scala
import org.apache.spark.storage.StorageLevel

val users = sparkSession.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/home/iceberg/data/users.csv")

users.createOrReplaceTempView("users")

val eventsAggregated = spark.sql("""
    SELECT user_id, device_id, COUNT(1) AS event_count,
           COLLECT_LIST(host) AS host_array
    FROM events
    WHERE user_id IS NOT NULL
    GROUP BY user_id, device_id
""")

// Default cache (equivalent to persist(StorageLevel.MEMORY_ONLY))
eventsAggregated.cache()

// Equivalent explicit form:
// eventsAggregated.persist(StorageLevel.MEMORY_ONLY)

// Use the cached data multiple times — only then does it pay
val usersAndDevices = users
    .join(eventsAggregated, eventsAggregated("user_id") === users("user_id"))
    .groupBy(users("user_id"))
    .agg(
        max(eventsAggregated("event_count")),
        collect_list(eventsAggregated("device_id"))
    )

usersAndDevices.explain()
usersAndDevices.take(5)

// IMPORTANT: release the cache when done
eventsAggregated.unpersist()
```

### 10.1 `persist(StorageLevel.DISK_ONLY)` → use a staging table instead

> "If you're thinking about using `.persist(DISK_ONLY)`, the better thing to do is write to a staging table. Because then you can look at the data — and even if the job fails halfway through, you can see the intermediate steps of the job." [56:49]

```scala
// DON'T:
// eventsAggregated.persist(StorageLevel.DISK_ONLY)

// DO:
eventsAggregated.write
    .mode("overwrite")
    .saveAsTable("bootcamp.events_aggregated_staging")
```

The staging table gives you:
- Queryable intermediate state for debugging
- Crash recovery — you can resume from the staging table
- Visibility into data quality at each step

### 10.2 The "cold hit is never cached" rule

> "The first time [you access a cached dataset] the cold hit is never cached... you only want to use caching if you're going to be reusing data. Otherwise there's no benefit." [59:21]

---

## 11. Bucket Joins in Iceberg

From `Bucket Joins in Iceberg.ipynb` [59:30]. This is the most interesting practical optimization in the lab — **pre-partition both sides of a join by the same hash-bucketed key** so Spark can skip the shuffle entirely.

### 11.1 Create bucketed Iceberg tables

```scala
import org.apache.spark.sql.functions.{broadcast, split, udf}

val matchesBucketed = spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/home/iceberg/data/matches.csv")

val matchDetailsBucketed = spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/home/iceberg/data/match_details.csv")

// spark.sql("DROP TABLE bootcamp.matches_bucketed")

spark.sql("""
    CREATE TABLE IF NOT EXISTS bootcamp.matches_bucketed (
        match_id STRING,
        mapid STRING,
        is_team_game BOOLEAN,
        playlist_id STRING,
        game_variant_id STRING,
        is_match_over BOOLEAN,
        completion_date DATE,
        match_duration STRING,
        game_mode STRING,
        map_variant_id STRING
    )
    USING iceberg
    PARTITIONED BY (completion_date, bucket(16, match_id))
""")

spark.sql("""
    CREATE TABLE IF NOT EXISTS bootcamp.match_details_bucketed (
        match_id STRING,
        player_gamertag STRING,
        player_total_kills INTEGER,
        player_total_deaths INTEGER
        -- ... many more columns
    )
    USING iceberg
    PARTITIONED BY (bucket(16, match_id))
""")
```

**Why 16 buckets and `bucket()` on `match_id`:** Iceberg hashes `match_id` into 16 partitions. If both tables use the *same* bucket spec on the *same* join key, a join on `match_id` becomes a **per-bucket local join** — no shuffle.

### 11.2 Load the tables

```scala
matchesBucketed
    .selectExpr("match_id", "is_team_game", "playlist_id", "completion_date")
    .write
    .mode("append")                         // overwrite didn't work for the instructor
    .partitionBy("completion_date")
    .bucketBy(16, "match_id")
    .saveAsTable("bootcamp.matches_bucketed")

matchDetailsBucketed
    .write
    .mode("append")
    .bucketBy(16, "match_id")
    .saveAsTable("bootcamp.match_details_bucketed")
```

**Pitfall [62:22]:** `.mode("overwrite")` did NOT work in the instructor's environment — only `.mode("append")` succeeded. Dig into this if you hit the same wall.

### 11.3 Query the bucketed join

```scala
matchesBucketed.createOrReplaceTempView("matches")
matchDetailsBucketed.createOrReplaceTempView("match_details")

spark.sql("""
    SELECT *
    FROM bootcamp.match_details_bucketed mdb
    JOIN bootcamp.matches_bucketed mb
        ON mdb.match_id = mb.match_id
""").explain()
```

The physical plan shows `SortMergeJoin` *without* an `Exchange` (shuffle) stage on either side — because both tables are already partitioned on `bucket(16, match_id)`. That's the win.

Contrast with the non-bucketed version:
```scala
spark.sql("""
    SELECT *
    FROM match_details md
    JOIN matches m
        ON md.match_id = m.match_id
""").explain()
```
— this plan shows `Exchange hashpartitioning(match_id, 200)` on both sides before the `SortMergeJoin`. That's the shuffle you just saved yourself.

---

## Summary — pattern → when to use it

| Pattern | When to use it |
|---|---|
| **Spark Server (`spark-submit`)** | Production jobs; dev-prod parity; when you want stale state flushed on every run. |
| **Spark Notebook** | Interactive exploration; demos. Remember `unpersist()`. |
| **Cache (`MEMORY_ONLY`)** | A dataset used ≥2 times in the same session. Fits in memory. |
| **`MEMORY_AND_DISK`** (default `cache()`) | Same, but too big to fit entirely in memory — spills to disk automatically. |
| **`DISK_ONLY`** | Almost never. Write a staging table instead. |
| **Broadcast join** | One side ≤ a few GB. Kills the shuffle on that join. |
| **PySpark** | Default choice — most pipelines, most teams, most readable. |
| **Scala Spark** | Need performant row-at-a-time UDFs, or want the Dataset API's compile-time guarantees. |
| **SparkSQL API** | Rapid iteration with data scientists. |
| **DataFrame API** | Long-haul pipelines in PySpark. |
| **Dataset API** | Long-haul pipelines in Scala Spark; want nullability enforcement; want tight integration with test fixtures. |
| **`Option[T]` in a case class** | Column is legitimately nullable. Without it, null → NPE and the pipeline fails. |
| **Executor memory tuning** | Start small, scale up only when jobs OOM. Don't default to 16 GB "to be safe". |
| **Driver memory tuning** | Only raise for `df.collect()` or very complex plans. |
| **Shuffle partitions** | Target 100-200 MB per partition. `output_size / 150MB` is a starting point. |
| **AQE** | Enable when data is known to be skewed. |
| **Iceberg bucket partitioning + bucketed join** | Huge table ⋈ huge table on a stable key. Eliminates the shuffle on that join forever. |

---

## Pitfalls the instructor called out

- **Notebook runs hide caching bugs** — the second run is fast because of cached state, not because your code is fast. Production starts from a cold cache. [02:32]
- **Temp views do NOT cache.** Every query against a view re-runs the DAG. [05:48]
- **`DISK_ONLY` is almost always wrong** — write to a staging Iceberg table instead. [56:49]
- **Broadcast the small side, never the big one** — shipping a multi-GB table to every executor is worse than the shuffle you were trying to avoid.
- **Python UDFs serialize every row across the JVM/Python boundary.** Avoid if possible; most pipelines don't need them. [17:30]
- **Default 200 shuffle partitions is almost never right for big jobs.** Compute from output size. [31:30]
- **Don't enable AQE preemptively** — only after you know the data is skewed. [33:44]
- **Null columns in a non-`Option` Dataset schema blow up at runtime.** This is a feature — but understand it before you deploy.
- **`.mode("overwrite")` on `bucketBy().saveAsTable()` failed** in the instructor's env; `append` worked. [62:22]
- **Cold hit is never cached.** If you only read a dataset once, `.cache()` costs more than it saves. [59:03]

---

**End of course at 70:12.** The three notebooks referenced — `DatasetApi.ipynb`, `Caching.ipynb`, and `Bucket Joins in Iceberg.ipynb` — live in the course repo (week 3, `3-spark-fundamentals`).
