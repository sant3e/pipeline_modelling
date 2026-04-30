# Apache Spark & Iceberg — Memory Tuning, Joins, Partitions

**Source:** [Apache Spark Fundamentals — Data with Zach](https://youtu.be/3R-SLYK-P_0?si=vTMxKOtyTlL-TPbr) (1:15:01)
**Method:** Native English captions + tesseract OCR over **1125 frames extracted at 0.25 fps** (one frame every 4 seconds) from the full video at 1024px width. Frames were pulled directly with `ffmpeg -vf "fps=0.25,scale=1024:-2"` from the yt-dlp download, bypassing the `/watch` skill's 100-frame cap. The deduper identified ~25 distinct content slides across the first 48 minutes plus a continuous ~27-minute live demo in Jupyter/PySpark against an Iceberg-on-MinIO stack from the `data-engineer-handbook` repo. Slide text is reproduced verbatim where OCR was clean; captions disambiguated OCR errors. Only Python/PySpark/SQL code visible on screen or spoken clearly is reproduced — the transcribed code in §12 is a reconstruction from the notebook cells the instructor narrates, since continuous video OCR of a running Jupyter notebook is noisy.

---

## 1. Intro — what this lecture teaches

> "In this course you're going to learn all the basics that you need to know about Apache Spark — like the architecture, what does the driver do, what does the executor do, how does it all come together, why is it so powerful, and when should you pick Spark over something else. These basics are going to be covered in the course, and then later on we are going to go into a hands-on lab to just talk about partitioning and sorting and how to actually have Spark read and write data." [00:05]

The lecture splits cleanly into two halves:

1. **§2 – §12 (slides, 00:00 – 48:20):** Spark architecture, memory knobs, join strategies, shuffle/skew/AQE, query plans, I/O, and partitioning. This is where every one of the settings you'd need to tune a production Spark job is actually named.
2. **§13 (live demo, 48:20 – 75:01):** A PySpark + Apache Iceberg session run against a local Docker-Compose stack (Iceberg REST + MinIO + a Spark notebook). The demo shows CSV → DataFrame → `sortWithinPartitions` → Iceberg write, and ends with a file-size comparison that demonstrates run-length-encoding compression gains from sorting on low-cardinality columns first.

The tension the lecture keeps returning to: **compute vs. shuffle**. Spark is RAM-first, but the moment you force a shuffle (join across large tables, global sort, wide aggregation) you start paying in network and disk. Every slide in §6–§9 is a way to avoid or reduce shuffle — broadcast joins, bucketing, AQE, salting, sort-within-partitions.

---

## 2. What is Apache Spark?

### 2.1 The slide (verbatim, [00:44])

> **What is Apache Spark?**
> Spark is a distributed compute framework that allows you to process very large amounts of data efficiently

### 2.2 Why it wins

**One-line definition:** a JVM-based distributed compute engine that processes data in-memory across a cluster, with Python/Scala/SQL APIs on top.

**When to use it:** whenever the data won't fit on one box and you need something more mature than bare MapReduce.

### 2.3 The lineage the instructor sketches [01:01]

```mermaid
flowchart LR
    MR[Hadoop + Java MapReduce<br/>~2009] --> Hive[Hive<br/>SQL on MR]
    Hive --> Presto[Presto<br/>in-memory only]
    Hive --> Spark[Apache Spark<br/>RAM-first, spills to disk]
    Presto -.->|"fails when data<br/>doesn't fit in memory"| X((✗))
    Spark --> Now[Today's default]
```

> "Presto does everything in memory, and so if you have an operation that can't fit in memory Presto just fails. You can't use it. Spark is kind of winning, and it's going to be wild to see how long Spark actually sticks around because it looks like it has a longer technology curve than some of its predecessors." [02:04]

---

## 3. Why is Spark so good?

### 3.1 The slide (verbatim, [03:32])

> **Why is Spark so good?**
> - Spark leverages RAM much more effectively than previous iterations of distributed compute (it's WAY faster than Hive/Java MR/etc)
> - Spark is storage agnostic, allowing a decoupling of storage and compute
> - Spark makes it easier to avoid vendor lock-in
> - Spark has a huge community of developers so StackOverflow / ChatGPT will help you troubleshoot!

**When to use it:** any team where the four bullets above are genuinely true — especially "storage agnostic" (you own your data format, not your vendor).

**Pitfall the instructor calls out implicitly:** "RAM-first" does *not* mean "never spills to disk" — Spark will spill when it has to, which is what saves you over Presto. It's still *slower* when spilling, which is why §5 on memory tuning exists.

---

## 4. When is Spark *not* so good?

### 4.1 The slide (verbatim, [05:12])

> **When is Spark not so good?**
> - Nobody else in the company knows Spark
>   - Spark is not immune to the bus factor!
> - Your company already uses something else a lot
>   - Inertia is often times not worth it to overcome

**When to pick something else:** when the social cost of introducing Spark (training, oncall, hiring) exceeds whatever performance/flexibility you'd gain. "The best framework is the one your team can maintain" is the unspoken rule here.

---

## 5. How does Spark work? — the three pieces

### 5.1 The slide (verbatim, [06:20])

> **How does Spark work?**
> Spark has a few pieces to it
> - The plan
> - The driver
> - The executors

```mermaid
flowchart LR
    Plan["Plan<br/>(Python/Scala/SQL,<br/>lazy)"] --> Driver
    Driver["Driver<br/>(coordinates,<br/>decides joins & parallelism)"] --> Executors
    Executors["Executors<br/>(do the work,<br/>can spill to disk)"]
```

### 5.2 The Plan — the slide (verbatim, [07:04])

> **The Plan**
> - This is the transformation you describe in Python, Scala, or SQL
> - The plan is evaluated lazily
>   - Lazy evaluation: "execution only happens when it needs to"
> - When does execution "need to" happen?
>   - Writing output
>   - When part of the plan depends on the data itself
>     - (e.g. calling `dataframe.collect()` to determine the next set of transformations)

**One-line definition:** Spark builds a DAG of transformations but doesn't run anything until an *action* (write, `collect`, `count`, `take`) forces it.

**Pitfall called out:** any call that materialises data back to the driver — `.collect()` above all — breaks laziness and can crash the driver if the result doesn't fit in `spark.driver.memory`. See §5.3.

### 5.3 The Driver — the memory slide (verbatim, [08:24])

> **Driver**
> - The Driver reads the plan
> - Important Spark driver settings

| Setting | Meaning (verbatim from slide) |
|---|---|
| `spark.driver.memory` | "For complex jobs or jobs that use `dataframe.collect()`, you may need to bump this higher or else you'll experience an OOM" |
| `spark.driver.memoryOverheadFactor` | "What fraction the driver needs for non-heap related memory, usually 10%, might need to be higher for complex jobs" |

### 5.4 The Driver — the decisions slide (verbatim, [11:00])

> **Driver**
> - Driver needs to determine a few things
>   - When to actually start executing the job and stop being lazy
>   - How to JOIN datasets
>   - How much parallelism each step needs

**Pitfall called out:** an under-sized `spark.driver.memory` will manifest as an OOM on the *driver*, not an executor — a common source of confusion. "For jobs that use `dataframe.collect()`, you may need to bump this higher" is the fix.

### 5.5 The Executors — the slide (verbatim, [12:20])

> **Executors (who do the actual work)**
> - The driver passes the plan to the executors

| Setting | Meaning (verbatim from slide) |
|---|---|
| `spark.executor.memory` | "This determines how much memory each executor gets. A low number here may cause Spark to 'spill to disk' which will cause your job to [be] much slower." |
| `spark.executor.cores` | "How many tasks can happen on each machine (default is 4, shouldn't go higher than 6)" |
| `spark.executor.memoryOverheadFactor` | "What % of memory should an executor use for non-heap related tasks, usually 10%. For jobs with lots of UDFs and complexity, you may need to bump this up!" |

**When to tune each:**
- `spark.executor.memory` too low → spill-to-disk → the job runs but is much slower. Bump it up.
- `spark.executor.cores` too high (above 6) → JVM GC contention dominates. Keep it ≤ 6.
- `spark.executor.memoryOverheadFactor` too low → OOM on jobs with lots of Python UDFs (which run outside the JVM heap). Bump from default 10% when UDFs are heavy.

**Pitfall called out — `executor.cores` ceiling:** the slide's "shouldn't go higher than 6" is non-obvious. Past 6, tasks fight for the same JVM's GC and the throughput curve flattens or inverts.

---

## 6. Types of JOINs in Spark

### 6.1 The slide (verbatim, [17:44])

> **The types of JOINs in Spark**
> - Shuffle sort-merge Join
>   - Default JOIN strategy since Spark 2.3
>   - Works when both sides of the join are large
> - Broadcast Hash Join
>   - Works well if the left side of the join is small
>   - `spark.sql.autoBroadcastJoinThreshold` (default is 10 MBs, can go as high as 8 GBs, you'll experience weird memory problems > 1GBs)
>   - A join WITHOUT shuffle!
> - Bucket Joins
>   - A join without shuffle!

### 6.2 Decision flow

```mermaid
flowchart TD
    Q[Need to join two tables?] --> S1{Is one side small?}
    S1 -->|"Yes (< ~1 GB)"| BHJ[Broadcast Hash Join<br/>— ship small side to every executor<br/>— NO shuffle]
    S1 -->|No, both are large| S2{Are both sides bucketed<br/>on the join key<br/>with matching bucket counts?}
    S2 -->|Yes| BJ[Bucket Join<br/>— data already co-located<br/>— NO shuffle]
    S2 -->|No| SMJ[Shuffle Sort-Merge Join<br/>— default since Spark 2.3<br/>— full shuffle of both sides]
```

### 6.3 `spark.sql.autoBroadcastJoinThreshold` — the critical knob

**One-line definition:** the size threshold below which Spark auto-broadcasts the smaller side instead of shuffling. Default 10 MB.

**When to bump it:** when your small side is 10 MB – 1 GB and you know it fits in every executor's memory. The slide says "can go as high as 8 GBs" but calls out 1 GB as the practical ceiling:

> "You'll experience weird memory problems > 1 GBs" [17:44 slide]

**Pitfall called out:** above ~1 GB the broadcast payload itself becomes a memory hazard — each executor receives its own full copy, and with enough executors you're suddenly transferring `N × broadcast_size` over the network.

### 6.4 Bucket joins

**One-line definition:** tables bucketed on the join key with matching (or multiple-of) bucket counts can be joined without a shuffle, because the data is already co-located. Covered in depth in §8.

---

## 7. How does shuffle work?

### 7.1 The diagram (from slides [20:08] onward — redrawn)

```mermaid
flowchart TD
    subgraph Stage One["Stage One — map"]
        F1[File 1] --> M1((Map 1))
        F2[File 2] --> M2((Map 2))
        F3[File 3] --> M3((Map 3))
        F4[File 4] --> M4((Map 4))
    end
    subgraph Stage Two["Stage Two — reduce"]
        M1 --> P1[Partition 1]
        M1 --> P2[Partition 2]
        M1 --> P3[Partition 3]
        M2 --> P1
        M2 --> P2
        M2 --> P3
        M3 --> P1
        M3 --> P2
        M3 --> P3
        M4 --> P1
        M4 --> P2
        M4 --> P3
    end
```

**One-line definition:** a shuffle is the all-to-all redistribution of data between stages — every map task writes to every reduce partition, and every reduce reads from every map.

**When to use it:** unavoidable for non-broadcastable joins, wide aggregations, and global sorts. The whole rest of this lecture is about minimising the cost when you can't avoid it.

### 7.2 Shuffle partitions and parallelism — the slide (verbatim, [23:52])

> **Shuffle**
> Shuffle partitions and parallelism are linked!
> - Shuffle partitions and parallelism
>   - `spark.sql.shuffle.partitions` and `spark.default.parallelism`
>   - Just use `spark.sql.shuffle.partitions`! Since the other is related to the RDD API you shouldn't be using!

**One-line definition:** `spark.sql.shuffle.partitions` (default 200) is the number of partitions every shuffle produces.

**When to tune:** at high data volumes (tens of GB+ per shuffle), 200 partitions is usually too few — each partition becomes huge, memory pressure spikes, and AQE (§9.3) has less material to rebalance. Bump it proportionally.

**Pitfall called out — don't touch `spark.default.parallelism`.** It controls the RDD API, which you shouldn't be using directly in modern Spark. Changing it doesn't affect SQL/DataFrame code.

### 7.3 Is shuffle good or bad? — the slide (verbatim, [25:04])

> **Shuffle**
> Is shuffle good or bad?
> - At low-to-medium volume
>   - It's really good and makes our lives easier!
> - At high volumes > 10 TBs
>   - Painful!
>   - At Netflix, shuffle killed the IP enrichment pipeline

**Pitfall called out:** past ~10 TB per shuffle, the network becomes the bottleneck and the job time blows up. The Netflix anecdote is the instructor's canonical "fix the shape of the pipeline, not the cluster size" example.

---

## 8. Minimising shuffle at high volumes — bucket joins

### 8.1 The slide (verbatim, [34:12])

> **How to minimize Shuffle at high volumes?**
> - Bucket the data if multiple JOINs or aggregations are happening downstream
> - Spark has the ability to bucket data to minimize or eliminate the need for shuffle when doing JOINs
> - Bucket joins are very efficient but have drawbacks
> - Main drawback is the initial parallelism = number of buckets
> - Bucket joins only work if the two tables number of buckets are multiples of each other!
> - Always use powers of 2 for # of buckets!!!

**One-line definition:** when writing a table, pre-hash its rows into `N` buckets by a key; joins on that key against another table bucketed by the same key (or a multiple of `N`) then need *no shuffle* — the co-location is baked into storage.

**When to use it:**
- You're going to join this table many times, always on the same key.
- The downstream pipeline has aggregations on the same key.
- You can afford the upfront cost of computing a sorted-bucketed write.

**Pitfalls the instructor calls out:**
1. **Parallelism capped at bucket count.** "Main drawback is the initial parallelism = number of buckets" — if you pick 8 buckets, you get exactly 8 tasks reading that stage, no matter how many cores you have.
2. **Bucket counts must be multiples of each other.** Joining a 64-bucket table against a 50-bucket table does *not* skip the shuffle — the join-key hashes don't line up. 64 × 32 or 64 × 128 would work.
3. **Always use powers of 2.** All-caps, three exclamation points on the slide — this matches the usual hash-partitioning convention across the Hadoop/Spark ecosystem.

---

## 9. Shuffle and skew

### 9.1 The skew slide (verbatim, [36:00])

> **Shuffle and Skew**
> Sometimes some partitions have dramatically more data than others
> This can happen because:
> - Not enough partitions
> - The natural way the data is
>   - Beyonce gets a lot more notifications than the average Facebook user

**One-line definition:** data skew is when a shuffle's output partitions are wildly uneven in size — one or two partitions do 90% of the work, and the job waits on them.

### 9.2 How to detect skew — the slide (verbatim, [37:56])

> **How to tell if your data is skewed?**
> - Most common is a job getting to 99%, taking forever, and failing
> - Another, more scientific way is to do a box-and-whiskers plot of the data to see if there's any extreme outliers

**Pitfall called out — "99% forever."** The Spark UI shows the job hanging at the tail because one or two tasks are processing orders of magnitude more rows than their peers. If you see this shape, stop waiting and investigate skew.

### 9.3 How to fix skew — the slide (verbatim, [38:48])

> **Ways to deal with Skew**
> - Adaptive query execution - only in Spark 3+
>   - Set `spark.sql.adaptive.enabled = True`
> - Salting the GROUP BY - best option before Spark 3
>   - GROUP BY a random number, aggregate + GROUP BY again
>   - Be careful with things like AVG - break it into SUM and COUNT and divide!

The on-slide code for salting (reproduced verbatim):

```python
df.withColumn("salt_random_column", (rand * n).cast(IntegerType))
  .groupBy(groupByFields, "salt_random_column")
  .agg(aggFields)
  .groupBy(groupByFields)
  .agg(aggFields)
```

**One-line definition of AQE:** since Spark 3, a runtime optimiser that splits skewed partitions on the fly and coalesces small ones after a shuffle is already in progress.

**One-line definition of salting:** add a random integer column so "Beyonce" is spread across `n` fake partitions during the first aggregation, then remove it in a second pass.

**When to use which:**
- **AQE** — Spark 3+. Just turn it on. `spark.sql.adaptive.enabled = True`. Zero code change.
- **Salting** — Spark 2 or when AQE's heuristics aren't enough. Requires rewriting the aggregation into the two-pass form above.

**Pitfall called out — AVG breaks under salting.** Computing `AVG` of already-averaged sub-aggregates is wrong. Decompose into `SUM` + `COUNT`, aggregate those separately across the salted groups, then divide in the outer `GROUP BY`.

---

## 10. Spark on Databricks vs. regular Spark

### 10.1 The slide (verbatim, [42:16])

> **Spark on Databricks vs regular Spark**
>
> |                              | Managed Spark (i.e. Databricks) | Unmanaged Spark (i.e. Big Tech) |
> |------------------------------|---------------------------------|---------------------------------|
> | Should you use notebooks?    | YES!                            | Only for proof of concepts      |
> | How to test job?             | Run the notebook                | `spark-submit` from CLI         |
> | Version control              | Git or Notebook versioning      | Git                             |

**When to run each:**
- **Databricks:** when the team wants interactive notebooks, auto-scaling, and someone else to own cluster operations. Notebooks are a first-class artifact — they're what ships.
- **Unmanaged (DIY):** when the team runs Spark on its own infra (Kubernetes, YARN, EMR-without-notebooks). Notebooks are proof-of-concept only; production code is a `.py` file under Git, deployed via `spark-submit`.

**Pitfall called out:** mixing the two models — using notebooks as production deployment artifacts in a non-Databricks setup — combines the worst of both (no real versioning, no CLI-testable artifact, plus the operational overhead of running your own cluster).

---

## 11. Looking at Spark query plans

### 11.1 The slide (verbatim, [44:28])

> **How to look at Spark query plans**
> - Use `explain()` on your dataframes
> - This will show you the join strategies that Spark will take

**One-line definition:** `dataframe.explain()` prints the physical plan Spark will execute — the single best tool for seeing *before* you run a job how many shuffles it will cost.

**When to use it:**
- Before running any non-trivial transformation at scale, to confirm Spark picked the join strategy you expected (broadcast vs. shuffle sort-merge vs. bucket).
- When a job is slow and you don't yet know whether the cause is data skew, a surprise shuffle, or a botched broadcast.
- After every attempt to avoid shuffle (bucketing a table, bumping `autoBroadcastJoinThreshold`) — to verify it actually worked.

**How to read the output:** the plan is printed bottom-up — read the most-indented node first, then work outward. The key keywords:

| Keyword in plan | What it means |
|---|---|
| `Exchange hashpartitioning(...)` | A shuffle. Every `Exchange` is a shuffle. |
| `Exchange rangepartitioning(...)` | A shuffle *plus* a global sort — the most expensive kind. Usually means `.sort` was called. |
| `BroadcastHashJoin` | Small side was broadcast; no shuffle. |
| `SortMergeJoin` | Default join when neither side is small or bucketed. One shuffle per side. |
| `FileScan csv / parquet / ...` | Reading from storage. |
| `Project` | `SELECT <columns>` — picks columns. |

> "Every time you see the word 'Exchange' in a query plan, think: 'Exchange means Shuffle.' Shuffle and Exchange are synonyms when you're looking at the plan." [63:17]

**Pitfall called out — a missing `explain()` discipline is how you ship accidentally-slow jobs.** The demo in §13 relies on `.explain()` at every step to distinguish `.sort` (two shuffles) from `.sortWithinPartitions` (one shuffle). Without it, both return the same rows and look identical.

---

## 12. Reading and writing data

### 12.1 How Spark reads — the slide (verbatim, [45:08])

> **How can Spark read data?**
> - From the lake
>   - Delta Lake, Apache Iceberg, Hive metastore
> - From an RDBMS
>   - Postgres, Oracle, etc
> - From an API
>   - Make a REST call and turn into data
>   - Be careful because this usually happens on the Driver!
> - From a flat file (CSV, JSON)

**Pitfall called out — REST calls run on the Driver.** Unlike reads from the lake/RDBMS/files, a REST-based data source doesn't automatically parallelise across executors. The HTTP calls execute on the driver, serialising the whole ingest through a single node and pushing memory pressure there. For high-volume API ingest, you usually want to parallelise manually (e.g. `sc.parallelize(urls).foreachPartition(fetch)`).

### 12.2 Spark output — the slide (verbatim, [47:28])

> **Spark output datasets**
> - Should almost always be partitioned on "date"
>   - This is the execution date of the pipeline
>   - In big tech this is called "ds partitioning"

**One-line definition:** when writing, partition the output by a date column (typically `ds` or `event_date`), which lets downstream consumers push down date predicates into file pruning — cutting I/O by one or more orders of magnitude.

**When to use it:** always, for any pipeline output that consumers will filter by date (which is almost all of them).

**Pitfall called out:** "almost always" — if partitioning by date would produce a tiny number of rows per partition (e.g. writing a lookup table once a month), skip it. But 95% of batch outputs benefit.

---

## 13. End-to-end: PySpark + Iceberg demo (from [48:20])

The live demo runs from the [`DataExpert-io/data-engineer-handbook`](https://github.com/DataExpert-io/data-engineer-handbook) repo at `bootcamp/materials/3-spark-fundamentals`. The stack is four containers stood up via Docker Compose: `iceberg-rest` (Iceberg REST catalog), `minio` (S3-compatible object store), `mc` (MinIO client for bucket init), and `spark-iceberg` (a Jupyter notebook with PySpark preconfigured against the Iceberg catalog). It boots on `localhost:8888`.

### Step 1 — Start the stack [48:20]

```bash
cd bootcamp/materials/3-spark-fundamentals
docker compose up
```

Four containers come up: `iceberg-rest`, `minio`, `mc`, `spark-iceberg`. Jupyter is served at `http://localhost:8888`. Open the `event_data_pyspark` notebook.

### Step 2 — Build the Spark session [50:57]

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import expr, col

spark = SparkSession.builder.appName("Jupyter").getOrCreate()
```

> "Spark is managed by this thing called the Spark session, so you want to build a Spark session … One of the things that you might notice here about this syntax is that it's actually not Pythonic — if this was the Pythonic way it'd be `get_or_create`, right? The reason it's `getOrCreate` and not snake_case is because Spark is a JVM library, and so even when you're using PySpark you're going to still [see JVM conventions]." [51:18]

### Step 3 — Read the CSV and derive `event_date` [51:50]

```python
df = (spark.read
      .option("header", "true")
      .csv("/home/iceberg/data/event_data.csv")
      .withColumn("event_date", expr("DATE_TRUNC('day', event_time)")))
df.show()
```

> "We're adding the `event_date` column because we want to use that later on in Iceberg. But I actually learned that you don't even need this column for Iceberg — Iceberg is actually really, really smart." [50:57]

### Step 4 — Sort *within partitions*, never globally [57:40]

The central lesson of the demo — there are two sort operators, and **only one of them scales.**

```python
# Global sort — bad at scale. Forces a RangePartition shuffle.
bad = df.sort(col("event_date"), col("host"), col("browser_family"))

# Sort within partitions — good. Sorts locally inside each existing partition.
sorted_df = (df.repartition(10, col("event_date"))
               .sortWithinPartitions(col("event_date"), col("host"), col("browser_family"))
               .withColumn("event_time", col("event_time").cast("timestamp")))

sorted_df.explain()
bad.explain()
```

> "The difference between `.sort` and `.sortWithinPartitions` is that `.sort` does what's called a *global* sort. It doesn't just sort the data within the partitions — it does a global sort of all the data, and that global sort is actually very slow. When you do a global sort you have to pass all the data through one executor because that's the only way you can guarantee that the data is globally sorted. It's the only way. My main point with this is: at scale you want to use `sortWithinPartitions` and not `sort`. You should almost never use `.sort`." [63:30]

**Reading the query plans side-by-side** [61:01]:
- **Global `.sort`** produces `Exchange rangepartitioning(...)` above the sort — a second shuffle. At scale, fatal.
- **`.sortWithinPartitions`** produces only one `Exchange hashpartitioning(...)` (from the preceding `.repartition`) and a local sort. No second shuffle.

> "Every time you see the word 'Exchange' in a query plan, think 'Exchange means Shuffle.' Shuffle and Exchange are like the same sort of words — they're synonyms when you're looking at the plan and when you are running the job." [63:17]

### Step 5 — Create an Iceberg table partitioned by date [65:30]

```sql
CREATE TABLE IF NOT EXISTS bootcamp.events.sorted (
    url STRING,
    referrer STRING,
    browser_family STRING,
    os_family STRING,
    device_family STRING,
    host STRING,
    event_time TIMESTAMP,
    event_date DATE
)
USING iceberg
PARTITIONED BY (event_date);
```

> "You can partition your data however you want in Iceberg. In this case you can say years, or you can say days, you can even say hours." [65:48]

Iceberg supports partition transforms (`days(event_time)`, `hours(event_time)`, `bucket(n, col)`, `truncate(n, col)`) so the partition column doesn't have to physically exist — the instructor's comment at [51:00] ("you don't even need this column for Iceberg") refers to that.

### Step 6 — Write sorted and unsorted copies [67:30]

Create `bootcamp.events.unsorted` with the same schema but no pre-sort, then:

```python
sorted_df.writeTo("bootcamp.events.sorted").append()
df.writeTo("bootcamp.events.unsorted").append()
```

### Step 7 — Compare file sizes via Iceberg metadata [68:00]

```sql
SELECT SUM(file_size_in_bytes) AS size,
       COUNT(1) AS num_files,
       'sorted' AS label
FROM demo.bootcamp.events.sorted.files
UNION ALL
SELECT SUM(file_size_in_bytes) AS size,
       COUNT(1) AS num_files,
       'unsorted' AS label
FROM demo.bootcamp.events.unsorted.files;
```

> "You'll see how the file size is significantly different. You get like 10 or 15% just by sorting. And the main reason for that is this comes from run-length encoding — where if you have all of the low-cardinality things together then you're going to get better compression that way." [72:41]

### Step 8 — Sort order matters: lowest cardinality first [73:46]

The instructor deliberately re-runs the experiment sorting only on `event_date`, then only on `event_date, browser_family`, then all three, to show that **the gain from sorting drops off fast if you don't order the sort keys from lowest to highest cardinality.**

```python
# Right: low → high cardinality
sorted_df = df.sortWithinPartitions("event_date", "browser_family", "host")

# Wrong: high-cardinality first. RLE can't compress because the low-card
# columns are broken up by the many distinct values of host.
wrong = df.sortWithinPartitions("host", "browser_family", "event_date")
```

> "When you're writing your data out, you want your data to be written from your lowest cardinality first all the way down to your highest cardinality. In this case `event_date` is going to be the lowest cardinality — there's only going to be a couple hundred records there — and then you have browser after that, and then probably host. You can kind of play around with this stuff, and you'll make way more efficient pipelines." [73:46]

**Pitfall called out:** sorting on `host` first gives you almost *no* compression gain over unsorted, because each host interleaves the low-cardinality `event_date` and `browser_family` values back into noise. The order of columns in `sortWithinPartitions` is load-bearing.

---

## 14. Summary table

| Concept | When to use it |
|---|---|
| **Spark** (vs. Presto / Hive / MR) | When data might not fit in RAM (Presto fails here) and you want a mature, storage-agnostic compute engine. |
| **`spark.driver.memory`** | Bump when using `.collect()` or complex plans that OOM the driver. |
| **`spark.driver.memoryOverheadFactor`** | Default 10%. Raise for complex jobs. |
| **`spark.executor.memory`** | Raise to avoid spill-to-disk on the executors. |
| **`spark.executor.cores`** | Default 4; do **not** exceed 6 (JVM GC contention). |
| **`spark.executor.memoryOverheadFactor`** | Default 10%. Raise for heavy Python-UDF jobs. |
| **Shuffle sort-merge join** | Default since Spark 2.3. Use when both join sides are large and unbucketed. |
| **Broadcast hash join** | Small side < ~1 GB. Set `spark.sql.autoBroadcastJoinThreshold` accordingly. |
| **Bucket join** | Same key joined many times; both tables bucketed in powers of 2 with matching/multiple bucket counts. |
| **`spark.sql.shuffle.partitions`** | Bump above 200 at high volume. Ignore `spark.default.parallelism` (RDD-only). |
| **AQE (`spark.sql.adaptive.enabled = True`)** | Spark 3+. Default fix for skew. |
| **Salting** | Skew fix when AQE isn't enough; decompose `AVG` into `SUM`/`COUNT`. |
| **Bucketing** | Joins or aggregations happen many times on the same key and data volume is high. Powers of 2, multiples across joined tables. |
| **Partition output by date (`ds`)** | Almost always for batch outputs — enables predicate pushdown on reads. |
| **Iceberg `PARTITIONED BY`** | Any analytics table; supports partition transforms (`days`, `hours`, `bucket`, `truncate`) without a physical column. |
| **`.sortWithinPartitions`** | Whenever you want data sorted inside each partition for RLE compression. **The default choice.** |
| **`.sort` (global sort)** | Almost never at scale — forces all data through a single executor. |
| **Sort-key order (low → high cardinality)** | Always. `event_date` before `browser_family` before `host`. Reversing kills compression gain. |
| **`dataframe.explain()`** | Whenever you're unsure how many shuffles a job costs. "Exchange" in the plan == Shuffle. |
| **Databricks notebooks in production** | Only on Databricks — elsewhere notebooks are proof-of-concept, production ships `.py` under Git. |
| **REST API as a data source** | Be aware it runs on the driver; parallelise manually for high-volume ingest. |
