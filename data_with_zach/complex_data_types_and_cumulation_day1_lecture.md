# Dimensional Data Modeling — Day 1: Complex Data Types & Cumulation

**Source:** [Data Modeling - Complex Data Types and Cumulation - Day 1 Lecture - DataExpert.io Free Boot Camp](https://youtu.be/5U-BbZ9G_xU) — Data with Zach (43:17)
**Method:** Native English captions + tesseract OCR over **649 sampled frames (one every 4 seconds)**. Slide text is reproduced verbatim where the OCR was clean; the underlying video captions were used to disambiguate OCR errors. 351 distinct slide-states across the 649 frames. No SQL or table DDL appears on any slide in this lecture — confirmed across all 649 frames. The lecture is conceptual; the companion lab session is where code lives.

## Slide inventory

| # | First seen | Title (verbatim) | On screen for |
|---|---|---|---|
| 0 | 00:00 | DataExpert.io brand card | ~8s |
| 1 | 00:08 | **Dimensional Data Modeling** (lecture title card) | ~4s |
| 1b | 00:12 | **Complex datatypes — Struct, Array** (subtitle card) | ~1:00 |
| 2 | 01:16 | **What is a dimension?** | ~4:00 |
| 3 | 05:20 | **What we'll cover today** (6-bullet agenda) | ~1:50 |
| 4 | 07:10 | **Knowing your Consumer** (4 consumer types) | ~4:30 |
| 5 | 11:40 | **OLTP vs master data vs OLAP** (3 definitions) | ~3:30 |
| 6 | 15:10 | **Mismatching needs = less business value!!!** | ~1:40 |
| 7 | 16:50 | **OLTP and OLAP IS A CONTINUUM** (4-stage diagram) | ~3:50 |
| 8 | 20:40 | **Cumulative Table Design** (core components + usages) | ~4:40 |
| 9 | 25:20 | **Diagram of cumulative table design** (flow diagram) | ~3:20 |
| 10 | 28:40 | **Cumulative Table Design (cont)** (strengths / drawbacks) | ~2:20 |
| 11 | 31:00 | **The compactness vs usability tradeoff** (3-tier definition) | ~2:20 |
| 12 | 33:20 | **The compactness vs usability tradeoff — When would you use each?** | ~1:00 |
| 13 | 34:20 | **Struct vs Array vs Map** | ~1:50 |
| 14 | 36:10 | **Temporal Cardinality Explosions of Dimensions** (Airbnb math) | ~2:10 |
| 15 | 38:24 | **Badness of denormalized temporal dimensions** | ~30s |
| 16 | 38:56 | **Run-length encoding compression** — the instructor oscillates between two states for ~80s: <br>• **State A** (full sorted table) <br>• **State B** (same table with duplicates nullified, `× 5` RLE count markers on `player_name`, `height`, `college`) | ~1:20 |
| 17 | 40:16 | **Spark Shuffle** (after-join interleaved table; `× 2` markers on row 5 showing RLE run length dropped from 5 to 2 after shuffle) | ~3:00 to end |

---

## 1. Intro — the problem this lecture solves

The lecture opens with the **"Dimensional Data Modeling"** title card [00:08], followed by the subtitle **"Complex datatypes — Struct, Array"** [00:12].

Dimensional modelling is about shaping data so it matches *who is going to consume it*. The instructor's framing:

> "When I worked at Airbnb I was able to put these things together into an array of struct that modeled the listing availability of all airbnbs on the platform and we were able to shrink the data sets by over 95% and the power of this cannot be understated — but it also has very specific use cases because if you're using these complex data types they have usability concerns, they're harder to query, they're harder to work with, but they are more compact. So knowing who your customer is — knowing who is going to be using this data when you're modeling data in this way — is also critically important." [00:29]

The tension the lecture keeps returning to: **compactness vs. usability**. Compact tables are great for serving apps and for data engineers building downstream master data; flat, usable tables are great for analysts and ML models. Pick the wrong shape for your consumer and you get slow queries, bloated storage, or both.

### 1.1 Today's agenda (slide at [05:25])

> **What we'll cover today**
> - Knowing your data consumer
> - OLTP vs OLAP data modeling
> - Cumulative Table design
> - The compactness vs usability tradeoff
> - Temporal cardinality explosion
> - Run-length encoding compression gotchas

---

## 2. What is a dimension?

### 2.1 The slide (verbatim, [01:05])

> **What is a dimension?**
> - Dimensions are attributes of an entity (e.g. user's birthday, user's favorite food)
>   - Some of these dimensions may IDENTIFY an entity (e.g. a user's ID)
>   - Others are just attributes
> - Dimensions come in two flavors
>   - Slowly-changing
>   - Fixed

### 2.2 Identifier vs. attribute

> "Identifier dimensions are what uniquely identify an entity — usually this is like a user ID or it might be something like a social security number... maybe a device ID if you're tracking your phones." [02:11]

Attributes are everything else attached to the entity — not required for identification, but useful for analysis.

### 2.3 Slowly-changing vs. fixed

**Slowly-changing** — time-dependent:
> "My favorite food changed — at one moment it was lasagna and then it was like a spicy curry. So what that means is this attribute is time-dependent, and since it's time-dependent, it's slowly changing." [03:50]

**Fixed** — immutable:
> "A fixed dimension — a great example of a fixed dimension is my birthday. I can't really change my birthday, that's kind of stuck. There's other kinds of fixed dimensions — for example, for a phone, the manufacturer: this phone was made by Apple. It's a fixed dimension, you can't change that dimension, it's set in stone." [04:02]

**When to use which:**
- Fixed → easy, model as a single immutable column.
- Slowly changing → requires time-dependent modelling.

**Pitfall the instructor names directly:** slowly-changing dimensions are "probably the most annoying [dimensional modelling problem] to deal with" [05:02]. Misclassifying an SCD as fixed loses history; treating a fixed one as SCD adds complexity for no gain.

---

## 3. Knowing your data consumer

### 3.1 The slide (verbatim, [07:02])

> **Knowing your Consumer**
> - **Data analysts / Data scientists**
>   Should be very easy to query. Not many complex data types
> - **Other data engineers**
>   Should be compact and probably harder to query. Nested types are okay
> - **ML models**
>   Depends on the model and how its trained
> - **Customers**
>   Should be a very easy to interpret chart

### 3.2 Instructor commentary on each

> "One of the first things you got to know about when you are modeling your data is who's using this... this is one of the things where data modeling is going to be one of the hardest things for ChatGPT or LLMs to figure out because of the fact that it has this kind of exercise in empathy of understanding: am I delivering data to an analyst, to another engineer, to a model, to a customer, to an executive?" [07:07]

- **Analysts/scientists** want flat tables; decimal and string types; easy `SUM`/`AVG`/`GROUP BY`. "You don't want to make the data analyst or data scientist's job hard." [08:12] Another name for this shape: an **OLAP cube**.
- **Other data engineers** consume what the instructor calls **master data**: "using nested types like structs and arrays is okay, don't worry about it, because that's the whole idea — you're working with data engineers and they're going to be able to understand how to work with your structs and arrays." [09:13]
- **ML models** mostly want "identifier and then a bunch of flattened decimal columns like the feature value columns." [09:43] Naming matters less — the model doesn't read names.
- **Customers** should never see raw data. "You should give them a chart that's easy to read that has a lot of good annotations in it." [10:57]

**Pitfall the instructor calls out:** "If you don't think about the downstream users, you're going to mess up — you're going to cause a bunch of expensive mistakes." [11:22]

---

## 4. OLTP vs. Master Data vs. OLAP — a continuum

### 4.1 The definitions slide (verbatim, [11:54])

> **OLTP vs master data vs OLAP**
> - **OLTP (online transaction processing)** — Optimizes for low-latency, low-volume queries
> - **OLAP (online analytical processing)** — Optimizes for large volume, `GROUP BY` queries, minimizes `JOIN`s
> - **Master Data** — Optimizes for completeness of entity definitions, deduped

### 4.2 The continuum slide (verbatim, [16:46])

The slide is titled **"OLTP and OLAP IS A CONTINUUM"** and shows four stages left-to-right:

```mermaid
flowchart LR
    A["Production Database<br/>Snapshots<br/>(OLTP)"]
    B["Master Data"]
    C["OLAP Cubes"]
    D["Metrics"]
    A --> B --> C --> D
```

Instructor walkthrough:
> "You have your transactional data that is very split apart into a bunch of different tables, then you have the master data layer, and then you have the OLAP layer, and those layers all work together." [14:35]

Worked example — Airbnb pricing pipeline:
> "For that pipeline it was like 40 transactional data sets that all came together to create this master data set which was one table. So instead of having to query... 'oh you want to learn about pricing? Okay, just join these 40 tables together. Good luck.'" [17:45]

Aggregation direction ends at the metrics layer:
> "You go from 40 tables to one number... where you distill the data." [20:02]

### 4.3 Mismatching needs (slide at [15:09], verbatim)

> **Mismatching needs = less business value!!!**
> Some of the biggest problems in data engineering occur when data is modeled for the wrong consumer!

Symptoms:
- Modelling a transactional system like an analytical one → "the online app is going to be slow... because it's going to be pulling in all of this data that it probably doesn't need because it's modeled where it has all these extra columns that are probably duplicated across tables." [15:33]
- Modelling an analytical system like a transactional one → "a lot of joins that happen... very expensive and you're going to have a lot of Shuffle and a lot of pain and a lot of frustration." [16:08]

**Pitfall:** Trying to model master data *as* an OLAP table causes its own problems — master data is a distinct layer with its own rules. [14:52]

---

## 5. Cumulative Table Design

### 5.1 The definition slide (verbatim, [20:34])

> **Cumulative Table Design**
> - **Core components**
>   - 2 dataframes (yesterday and today)
>   - `FULL OUTER JOIN` the two data frames together
>   - `COALESCE` values to keep everything around
>   - Hang onto all of history
> - **Usages**
>   - Growth analytics at Facebook (`dim_all_users`)
>   - State transition tracking (we will cover this more in Analytics track, Applying analytical patterns later)

### 5.2 Instructor context

> "Cumulative tables are all about holding on to history, and if you're not holding on to history then that's not cumulative." [21:42]

Why full outer join:
> "There might be data in yesterday that isn't in today, and there might be data in today that isn't in yesterday, so then you can kind of merge these together so that you can get the whole set." [21:59]

Real-world anchor — `dim_all_users` at Facebook:
> "`Dim_all_users`... looked at every user's activity every day so that we could see who was daily, monthly, weekly active... that table at Facebook had 10,000 downstream pipelines." [22:43]

### 5.3 The cumulative-table diagram (verbatim from slide at [25:26])

The slide is titled **"Diagram of cumulative table design"**. Rendered as Mermaid:

```mermaid
flowchart LR
    T["Today"]
    Y["Yesterday"]
    J["FULL OUTER JOIN"]
    C["COALESCE ids and<br/>unchanging dimensions"]
    M["Compute cumulation<br/>metrics (e.g. days since x)<br/>Combine arrays and<br/>changing values"]
    O["Cumulated Output"]
    T --> J
    Y --> J
    J --> C --> M --> O
    O -. becomes Yesterday tomorrow .-> Y
```

Key mechanics called out by the instructor:
- Yesterday may be NULL on day 1 — "you're just starting cumulation today, then yesterday will be null." [25:38]
- Coalesce handles the one-side-only case: "they might only exist in one or they might only exist in the other, and that's where you coalesce, and that's how you get back to just one ID." [27:18]
- The output becomes tomorrow's yesterday: "the cumulated output of today will become yesterday's input, like for tomorrow it will be yesterday's input right, essentially feeds back into to this." [28:14]
- **Use only two data frames** (today + yesterday). "The columns in those two data frames should be essentially the same." [24:52]

### 5.4 Strengths and drawbacks slide (verbatim, [28:40])

> **Cumulative Table Design (cont)**
> - **Strengths**
>   - Historical analysis without shuffle
>   - Easy "transition" analysis
> - **Drawbacks**
>   - Can only be backfilled sequentially
>   - Handling PII data can be a mess since deleted/inactive users get carried forward

Instructor on the strengths:
> "You can have like their last 30 days of data in one row and it's just an array and then you can see exactly — oh, they were active 8 days ago — and you don't have to use `GROUP BY` because it's all in the table, it's just a select." [28:52]

> "Obviously I was talking about the transition analysis — that's like churned, resurrected, active today, inactive yesterday — all those different ways that users can transition from one state to another. You can easily do those analyses with cumulative table design." [29:47]

Instructor on the drawbacks:
> "Because it relies on yesterday's data, when you backfill you can only backfill each day after each other... you can't backfill in parallel. So that's going to be a very painful thing." [30:11]

> "You have to be intentional about removing the users that have been deleted or inactive for too long, so you have to bring in another table a lot of times to filter those users out." [30:44]

And unbounded growth: "if the user hasn't been active in 180 days, kick them out of the table. That all depends on the company and the business and the requirements." [26:23]

**Pitfall:** "This is not the silver bullet solution to all of your dimensional problems." [30:01]

---

## 6. Compactness vs. usability tradeoff

### 6.1 The definition slide (verbatim, [30:50])

> **The compactness vs usability tradeoff**
> - **The most usable tables usually**
>   - Have no complex data types
>   - Easily can be manipulated with `WHERE` and `GROUP BY`
> - **The most compact tables (not human readable)**
>   - Are compressed to be as small as possible and can't be queried directly until they're decoded
> - **The middle-ground tables**
>   - Use complex data types (e.g. `ARRAY`, `MAP` and `STRUCT`), making querying trickier but also compacting more

### 6.2 The "when would you use each" slide (verbatim, [33:33])

> **The compactness vs usability tradeoff — When would you use each type of table?**
> - **Most compact** — Online systems where latency and data volumes matter a lot. Consumers are usually highly technical
> - **Middle-ground** — Upstream staging / master data where the majority of consumers are other data engineers
> - **Most usable** — When analytics is the main consumer and the majority of consumers are less technical

### 6.3 Airbnb calendar example

> "In the app they actually send you down a very compressed data set that has to be decoded in the app, and the reason why they do that is they want to minimize the amount of IO... the network IO is going to be one of the most expensive pieces. But from an analytical purpose it's very bad because you have to decode the calendar... I had to build my own tables that were essentially that decoded calendar." [32:00]

Lesson: the right shape depends on whether the reader is a phone or an analyst.

---

## 7. Struct vs. Array vs. Map

### 7.1 The slide (verbatim, [34:05])

> **Struct vs Array vs Map**
> - **Struct**
>   - Keys are rigidly defined, compression is good!
>   - Values can be any type
> - **Map**
>   - Keys are loosely defined, compression is okay!
>   - Values all have to be the same type
> - **Array**
>   - Ordinal
>   - List of values that all have to be the same type

### 7.2 When to reach for which

| Type | Keys | Value types | Best for |
|---|---|---|---|
| **Struct** | Rigidly defined at schema time | Can differ per field (mixed types OK) | Record-like data where the fields are known up front. Compression is good. |
| **Map** | Loosely defined; ~32k–65k key cap depending on engine [35:18] | All values must be the same type | Sparse, dynamic keys where the field set isn't known up front. Compression is okay. |
| **Array** | Ordered positions | All elements must be the same type — but that type can be a `map` or `struct`, so `array<struct>` and `array<map>` are valid | Ordered sequences; the lab builds an `array<struct>` [36:02]. |

**Pitfall the instructor names directly:** "for a map, the values all have to be the same data type, and that can cause all sorts of weird casting problems." [34:58]

---

## 8. Temporal Cardinality Explosion

### 8.1 The slide (verbatim, [36:15])

> **Temporal Cardinality Explosions of Dimensions**
> - When you add a temporal aspect to your dimensions and the cardinality increases by at least 1 order of magnitude
> - **Example**
>   - Airbnb has ~6 million listings
>     - If we want to know the nightly pricing and availability of each night for the next year
>     - That's 365 * 6 million or about ~2 billion nights
>   - Should this dataset be:
>     - Listing-level with an array of nights?
>     - Listing night level with 2 billion rows?
>   - If you do the sorting right, Parquet will keep these two about same size

### 8.2 The counterintuitive bit

> "If you use Parquet the right way and everything is sorted, these two data sets are actually the exact same size, because the listing ID will be compressed down — you'll have 365 IDs in a row, and that's what run length encoding is all about." [37:30]

So raw row count is misleading; what matters is **sort order + run length encoding**.

### 8.3 The denormalized-temporal pitfall slide (verbatim, [38:25])

> **Badness of denormalized temporal dimensions**
> If you explode it out and need to join other dimensions, Spark shuffle will ruin your compression!

---

## 9. Run-length encoding & Spark shuffle

### 9.1 Run-length encoding slide (verbatim, [38:56])

> **Run-length encoding compression**
> - Probably the most important compression technique in big data right now
>   - It's why Parquet file format has become so successful
> - Shuffle can ruin this. BE CAREFUL!
>   - Shuffle happens in distributed environments when you do `JOIN` and `GROUP BY`

The slide has a **build animation** the instructor toggles back and forth ~4 times during the ~80-second explanation. Two states:

**State A — Full sorted table** (as it lives on disk before RLE applies):

| # | season | player_name | age | height | college      |
|---|--------|-------------|-----|--------|--------------|
| 1 | 1996   | A.C. Green  | 33  | 6-9    | Oregon State |
| 2 | 1997   | A.C. Green  | 34  | 6-9    | Oregon State |
| 3 | 1998   | A.C. Green  | 35  | 6-9    | Oregon State |
| 4 | 1999   | A.C. Green  | 36  | 6-9    | Oregon State |
| 5 | 2000   | A.C. Green  | 37  | 6-9    | Oregon State |

**State B — Same table after RLE** (duplicate cells greyed out / nullified; count markers on the first cell of each run):

| # | season | player_name     | age | height  | college           |
|---|--------|-----------------|-----|---------|-------------------|
| 1 | 1996   | A.C. Green `×5` | 33  | 6-9 `×5` | Oregon State `×5` |
| 2 | 1997   | *(nulled)*      | 34  | *(nulled)* | *(nulled)*     |
| 3 | 1998   | *(nulled)*      | 35  | *(nulled)* | *(nulled)*     |
| 4 | 1999   | *(nulled)*      | 36  | *(nulled)* | *(nulled)*     |
| 5 | 2000   | *(nulled)*      | 37  | *(nulled)* | *(nulled)*     |

Note `season` and `age` have no count markers — every value is distinct, so RLE can't compress those columns. The three columns that *are* constant (`player_name`, `height`, `college`) collapse to a single stored value + run length.

### 9.2 Why RLE matters

> "If you have a bunch of duplicate data, then it gets nullified... you have five in a row, what it does is it essentially nullifies all of them except for the first one and then it puts a `5` there. So then when you actually store the data, you don't have to store all the duplicates — you just store 'okay, we have this value five times.'" [38:59]

In the table above, `player_name`, `height`, `college` all have 5 identical rows → RLE stores the value once with a run count of 5. Only `season` and `age` need per-row storage.

### 9.3 Spark Shuffle slide (verbatim, [40:16])

> **Spark Shuffle**
> After a join, Spark may mix up the ordering of the rows and ruin your compression

The example table after shuffle (from the slide). Note the `×2` count markers on row 5 — the slide annotates that RLE run length has dropped from 5 to at most 2 because adjacent rows now alternate between players:

| # | season | player_name     | age | height    | college           |
|---|--------|-----------------|-----|-----------|-------------------|
| 1 | 1996   | A.C. Green      | 33  | 6-9       | Oregon State      |
| 2 | 1996   | Michael Jordan  | 34  | 6-6       | North Carolina    |
| 3 | 1997   | A.C. Green      | 34  | 6-9       | Oregon State      |
| 4 | 1997   | Michael Jordan  | 35  | 6-6       | North Carolina    |
| 5 | 1998   | A.C. Green `×2` | 35  | 6-9 `×2`  | Oregon State `×2` |
| 6 | 1999   | ...             | 36  | ...       | ...               |

Interleaving players breaks every contiguous run. RLE now compresses each run of length 1 (or at best 2), and the dataset balloons.

Instructor on why this is sneaky:
> "This breaking of the sorting was something that a lot of engineers didn't even notice, because it just happens, and then their output data set is there but it's way bigger and they don't even really notice it." [40:42]

### 9.4 Two ways to fix it

> "One way to solve this problem would be 'hey, if you join on this data set, make sure to re-sort it.' And I'm not about that. I'm all about — you should sort your data once, and everyone downstream should just know how to work with it." [40:58]

**Preferred fix:** model as `(player_name, array<season_struct>)` — one row per player. Join on `player_name`. Spark shuffle can only scatter at player granularity, which is fine. After the join, `EXPLODE` the seasons array to get back to row-per-season, and the sort within each player is preserved.

> "If we keep everything in an array... we can join on player name, works great, and then after the join we can explode out the seasons array, and it keeps the sorting because then all of the rows that are associated with that player name get kept together after the explode." [41:19]

> "You aren't giving them a landmine to step on — when they create their downstream data set and it's a lot bigger than they were expecting because you modeled your data the right way, so they can't make that mistake." [42:31]

---

## 10. End-to-end worked example — the listing-night design the right way

The lecture doesn't execute SQL (that's the lab's job), but it does walk a complete design. As a followable step list:

1. **Identify the entity and its temporal dimension.** Listing = entity, night = temporal dimension. Naive cardinality: 6M listings × 365 nights ≈ 2B rows.
2. **Reject the flat 2B-row model** as the serving shape. Workable for analysts once materialised, but a landmine for downstream engineers who join and re-scatter it.
3. **Model master data as `(listing_id, array<night_struct>)`** — one row per listing. Keeps temporal data attached to its entity, keeps sort order stable across joins.
4. **Sort once at write time.** Sort by `listing_id` so Parquet's RLE compresses the ID column and the array block. "If you do the sorting right, Parquet will keep these two about the same size." [slide at 36:15]
5. **Downstream joins are on `listing_id` only.** Spark shuffles at listing granularity; sort within each listing's array survives.
6. **When analysts need a row-per-night view, `EXPLODE` the array at query time.** Sort within a listing is preserved by the explode, so downstream RLE still works.
7. **Document the schema for master-data consumers** (other data engineers). Provide an example explode. They'll understand it.
8. **Build a separate flat OLAP cube downstream** for analysts. Pay the flattening cost once, not on every query.
9. **For Facebook-style `dim_all_users` cumulation:** full-outer-join today's activity against yesterday's cumulative snapshot, coalesce IDs and unchanging dims, update the activity array, advance the `days_since_last_active` metric. Backfill sequentially. Prune users inactive >N days.

---

## 11. Summary — concept → when to use it

| Concept | When to use it |
|---|---|
| **Identifier dimension** | Columns that uniquely identify the entity (user ID, device ID, SSN). |
| **Fixed dimension** | Attribute that never changes after creation (birthday, phone manufacturer). Model as an immutable column. |
| **Slowly changing dimension** | Attribute that changes over time (favorite food, address). Needs time-aware modelling. |
| **OLTP** | Low-latency, low-volume queries. Serving online apps; third normal form; `MySQL`/`Postgres`. |
| **OLAP** | Large-volume `GROUP BY` queries; minimize joins. Analyst-facing cubes. |
| **Master Data** | Completeness of entity definitions, deduped. Consumed by other data engineers; complex types (struct/array/map) welcome. |
| **Metrics layer** | Single numbers or tiny aggregates for dashboards. |
| **Cumulative table design** | History-preserving master data where absentees must still appear; state-transition analytics (churned/resurrected/new); cheap historical lookups without 90-day scans. |
| **Struct** | Fixed schema of named fields, mixed value types. Compression is good. |
| **Map** | Dynamic key set (up to 32–65k); all values same type. Compression is okay. |
| **Array** | Ordered sequences, elements all same type (can nest structs/maps). |
| **`array<struct>` for temporal dimensions** | Entity with many time-indexed records (listing-night, player-season). Compact, preserves sort across joins, avoids the temporal cardinality explosion. |
| **Run-length encoding** | Free with Parquet whenever a column has long runs of the same value — after intentional sorting. |
| **Explode after join** | Rematerialise a row-per-time view without losing sort order, so downstream RLE still works. |

---

## Pitfalls the instructor called out (consolidated)

- Modelling one layer as another (OLTP-as-OLAP or vice versa) → "you're going to have a bad time." [14:05]
- Cumulative tables must be backfilled **sequentially**, not in parallel. [30:11]
- Cumulative tables grow forever unless you prune inactive/deleted users (Facebook's line: 180 days inactive → kick out). [26:23]
- PII handling in cumulative tables requires an extra filtering table. [30:44]
- Map values must all be the same type → casting headaches when you mix. [34:58]
- Spark shuffle destroys the sort order that makes Parquet RLE effective — and most engineers don't notice the compression regression. [40:42]
- Telling downstream consumers to "just re-sort after the join" is the wrong fix; sort once and model so the sort survives. [40:58]

---

**End of lecture at 43:12.** The lab (same day, separate session) builds an `array<struct>` master-data table using the exact player-season pattern described on the RLE and Spark Shuffle slides.
