# Dimensional Data Modeling — Day 2: Slowly Changing Dimensions & Idempotency

**Source:** [Data Modeling - Slowly Changing Dimensions and Idempotency - Day 2 Lecture - DataExpert.io Boot Camp](https://youtu.be/emQM9gYh0Io?si=SXjUYkYvgAmI-PEC) — Data with Zach (40:26)
**Method:** Native English captions + tesseract OCR over **606 frames extracted at 0.25 fps** (one frame every 4 seconds) from the full video at 1024px width. Frames were pulled directly with `ffmpeg -vf "fps=0.25,scale=1024:-2"` from the yt-dlp download, bypassing the `/watch` skill's 100-frame cap. Across those 606 frames there are 47 unique slide-identity signatures — the lecture holds each slide for 30 s – 4 min, so most frames are near-duplicates of their neighbours and the dense pass mostly confirms earlier readings rather than revealing new content. Slide text is reproduced verbatim where OCR was clean; captions disambiguated OCR errors. The YouTube auto-captions consistently render "idempotent" as "item potent" — this has been normalised to **idempotent** throughout the quotes. No SQL or table DDL is shown on any slide in this lecture; the instructor refers forward to "the lab today" where an SCD Type 2 is built, but the lab itself is not in this video.

---

## 1. Intro — the problem this lecture solves

The cold-open is a scrolling years animation — on-screen a horizontal axis ticks from roughly **1995 → 2010** in two sweeps [00:20–00:28] — while the instructor narrates the "lasagna → curry" example below. The animated timeline is the implicit diagram for what a slowly-changing dimension *is*: the same entity, different values at different points in time. At [00:44] the animation ends with an on-screen caption reading **"Slowly Changing Dimensions have Time frame with them"** — the instructor's informal one-line definition flashed as a visual cue.

The lecture opens directly with the working definition of a slowly changing dimension [00:07]:

> "A slowly changing dimension is an attribute that drifts over time. For example you can think of like your favorite food. Back in the early 2000s my favorite food was lasagna, but then I kind of became more lactose intolerant so I did not enjoy eating lasagna nearly as much, and then after I moved to the Bay Area it became curry. So there are attributes and dimensions that change over time like that and we need to track the values." [00:07]

The lecture is a two-part story: **(a)** how to model dimensions that change, and **(b)** why doing it wrong breaks a property called *idempotency*. The instructor ties them together up front [01:01]:

> "Some dimensions change, some dimensions don't, and you need to model slowly changing dimensions the right way because if you don't they impact this thing called idempotency — and idempotency is the ability for your data pipelines to produce the same results whether it's running in production or it's running in backfill, which is a very very important property of pipelines in order to enforce data quality." [01:01]

> "You're going to hear me say the word idempotent a million times in this presentation … if you can build idempotent pipelines you will be a much much better data engineer and I promise that is going to get you a lot more money." [01:17]

The tension the lecture returns to: **data quality vs. data latency.** Every non-idempotent shortcut in this lecture is a latency optimization (fewer rows, cheaper backfill, faster landing) that silently damages data quality. Pick the wrong shortcut and the symptom is "these two numbers don't match" reported by an analyst weeks later.

---

## 2. What is idempotency?

### 2.1 The slide (verbatim, [02:01])

> **Idempotent pipelines are CRITICAL**
> Your pipeline produces the same results regardless of when it's ran!!!
> **What does idempotent mean?**
> - denoting an element of a set which is unchanged in value when multiplied or otherwise operated on by itself

### 2.2 Translated into data-engineering terms (slide at [02:39])

> **Pipelines should produce the same results**
> - Regardless of the day you run it
> - Regardless of how many times you run it
> - Regardless of the hour that you run it

The instructor frames this as a functional-programming property [03:14]:

> "It shouldn't matter if you run the pipeline today or if you run the pipeline in a year or if you run the pipeline in 10 years — it should still produce the same data. Because that's the essence of idempotency: it's a mathematical function where you have these inputs and you have these outputs." [03:14]

**When to use it:** always, for analytical pipelines. The OLTP exception shows up later (see §5.2).

**Pitfall the instructor calls out — "silent failure."** Slide [05:00]:

> **Why is troubleshooting non-idempotent pipelines hard?**
> - Silent failure!
> - You only see it when you get data inconsistencies and a data analyst yells at you

Non-idempotent pipelines don't throw errors; they just produce different data next time you run them. The instructor's preferred word is **non-reproducible** [04:54].

### 2.3 The transitive-property warning

> "If you have downstream data engineers that are depending on your data and your data isn't idempotent, then their data will also not be idempotent — because it follows the transitive property like that. So you can cause inconsistencies to bleed throughout your entire warehouse if you don't follow these best practices." [05:42]

---

## 3. What can make a pipeline NOT idempotent — part 1 (the SQL patterns)

### 3.1 The slide (verbatim, [06:27])

> **What can make a pipeline not idempotent**
> - `INSERT INTO` without `TRUNCATE`
>   - Use `MERGE` or `INSERT OVERWRITE` every time please
> - Using `start_date >` without a corresponding `end_date <`
> - Not using a full set of partition sensors
>   - (pipeline might run when there is no/partial data)
> - Not using `depends_on_past` for cumulative pipelines

### 3.2 `INSERT INTO` without `TRUNCATE`

**One-line definition:** if you append to a partition without first clearing it, running the pipeline twice gives you twice the rows.

**Instructor's rule** [07:19]:

> "`INSERT INTO` should never ever ever ever ever be used — unless you're using `TRUNCATE` too. Generally speaking I don't like `INSERT INTO` at all. I'm all about `MERGE` and `INSERT OVERWRITE`." [07:19]

**Why `MERGE` works** [07:34]: it matches on keys, so re-running the same input is a no-op — "you can run the pipeline as many times as you want and you'll still have the same data set."

**Why `INSERT OVERWRITE` is often even better** [08:13]:

> "Instead of matching all the records you just overwrite that partition — so whatever data was in there you just overwrite it with the new data. Every time you overwrite, you just keep overwriting. This is why with Hive metastore and all the file formats from back in the day with Hadoop and Hive metastore, everything is `INSERT OVERWRITE` — because you really want things to be idempotent in that way." [08:13]

**Pitfall called out:** duplicate rows accumulate silently — no error, just `n × rows` after `n` runs.

### 3.3 `start_date >` without `end_date <` (unbounded windows)

**One-line definition:** a `WHERE date > yesterday` filter that has no upper bound will scan one more day every time you run it.

**Worked example** [09:02]:

> "If you run it today you get one day of data. If you run it tomorrow you'll get two days of data. In the next day you'll get three days of data … that is a problem because your pipeline is not producing the same results regardless of when it is ran. So that's why you have to have `end_date <` so you have a window, a chunk where you say I want to process seven days of data, not an unbounded number of days." [09:02]

**Pitfall called out:** unbounded scans also cause **out-of-memory exceptions on backfill** [10:10] — the longer you wait to backfill, the more data each run has to hold.

### 3.4 Not using a full set of partition sensors

**One-line definition:** a sensor that doesn't wait for *every* upstream input lets the pipeline fire before the data is actually ready.

**The failure mode** [10:43]:

> "It runs and it actually runs too early — it runs before all the inputs are ready. Then when you backfill, the data is probably there and it will run with the full data set. But in production, it fires too early and it's missing one of the input datasets. Your backfill and production runs of the data pipeline do not produce the same results." [10:43]

**Pitfall called out:** the bug only manifests on *live* runs (partial inputs) and disappears on backfill (complete inputs) — so it looks like the backfill "fixed" something that was never actually wrong in the code.

### 3.5 Not using `depends_on_past` for cumulative pipelines

**One-line definition:** `depends_on_past` is an Airflow flag that forces day `N+1` to wait for day `N` to finish. Cumulative pipelines (like the ones built in Day 1) need it because they read their own previous output.

**The failure mode** [12:10]:

> "If you have a cumulative pipeline from yesterday — we talked about how we need to full-outer-join those tables, and that produces the new data set — if you don't put this sequential processing in your cumulative pipeline, one of the things that can happen is you can end up reading yesterday's data and yesterday's data hasn't been created yet, because you're processing things in parallel. Since yesterday's data hasn't been created yet you're going to essentially start over on your cumulation and you'll just have today's data." [12:10]

**Pitfall called out:** without `depends_on_past`, a backfill that runs multiple days in parallel can erase the cumulation history — the pipeline runs "successfully" but produces a table that looks like it only ever had the last day of data.

---

## 4. What can make a pipeline NOT idempotent — part 2 (latest-partition traps)

### 4.1 The slide (verbatim, [13:08])

> **What can make a pipeline not idempotent**
> - Relying on the "latest" partition of a not properly modeled SCD table
>   - So much pain at Facebook, DAILY DIMENSIONS AND "latest" partition is a very bad idea
>   - Cumulative table design AMPLIFIES this bug
> - Relying on the "latest" partition of anything else

### 4.2 Why "latest" is poison (the `dim_all_fake_accounts` story)

**Worked example** [13:23] — a Facebook pipeline the instructor built and later blamed for quitting the company:

```mermaid
flowchart LR
    DAU[dim_all_users<br/>daily partition] --> |reads "latest"| DAFA[dim_all_fake_accounts]
    DAFA --> |feeds| Charts[inflow/outflow<br/>of fake accounts]
    Note["On days dim_all_users is late,<br/>dim_all_fake_accounts silently<br/>uses YESTERDAY's partition"] -.-> DAFA
```

> "`dim_all_fake_accounts` was not idempotent. Instead of relying on today's data, it relied on the *latest* data from the pipeline — and the reason why they did that was because they wanted the data to arrive as quickly as possible … Some days `dim_all_users` would be ready and `dim_all_fake_accounts` would pull in the data for today and it would be right. Some days `dim_all_fake_accounts` would pull in yesterday's `dim_all_users` because `dim_all_users` was behind for whatever reason. So that means that `dim_all_fake_accounts` sometimes used today's data and sometimes used yesterday's data, which — I don't know, for some purposes that's okay, but for analytical purposes that's usually not okay because you need to track the inflows and outflows." [14:56]

**Pitfall called out — the latency/quality trade-off:**

> "If you have a problem where you really are getting pressured to be like 'I need this data as quickly as possible every day' … don't do this. This is one of the nastiest shortcuts that you can take as a data engineer." [14:32]

**Why cumulative design makes this worse** (the second bullet "AMPLIFIES this bug"):

> "If your cumulative pipeline depends on a non-idempotent pipeline, then it carries those bugs forward every day every day every day — and then you have to start over with a cumulative pipeline." [18:09]

### 4.3 The one exception: backfilling a properly-modelled SCD

> "There is one exception here for relying on the latest partitions, and that's if you are backfilling. If you're backfilling data and you have a properly modeled SCD table — SCD standing for slowly changing dimension — then you can rely on the latest data. That's the *only* exception to this rule. Every other dataset should never do this." [17:02]

The reason this works is the subject of §9.3 — an SCD Type 2 row carries its own valid `[start_date, end_date]` window, so "pulling the latest partition of the SCD" still returns the *correct historical* value for whatever date you're backfilling.

---

## 5. The pains of not having idempotent pipelines

### 5.1 The slide (verbatim, [18:38])

> **The pains of not having idempotent pipelines**
> - Backfilling causes inconsistencies between the old and restated data
> - Very hard to troubleshoot bugs
> - Unit testing cannot replicate the production behavior
> - Silent failures

### 5.2 Why unit tests don't save you

> "A lot of times data engineers are like 'well it's fine because I can just unit-test my pipelines.' No — because if you write unit tests and your pipeline isn't idempotent, your unit tests will still pass and you can't fix that problem. But if your pipeline is written in an idempotent way, unit tests are better because they can essentially guarantee the quality of your pipeline." [19:18]

### 5.3 The OLTP caveat (the one place Type 1 is okay)

In the middle of the SCD Type 1 discussion [30:58], the instructor carves out an exception to the "no Type 1" rule that also applies to this section:

> "For like online transactional processing, OLTP — which is what I talked about in the last class — where you're doing data modeling for the online apps, then using the latest value is probably going to be fine because you never really need to look at the past. Online apps really only care about the current value in the current state of things. So in the online world Type 1 is probably okay. But as data engineers who care about analytics, which is almost everyone in this meeting, you should not do this." [30:58]

---

## 6. The framing debate — should you model as an SCD at all?

### 6.1 The slide (verbatim, [20:13])

> **Should you model as Slowly Changing Dimensions?**
> - Max, the creator of Airflow HATES SCD data modeling
> - Link to Max's article about why SCD's SUCK
> - What are the options here?
>   - Latest snapshot
>   - Daily/Monthly/Yearly snapshot
>   - SCD
> - How slowly changing are the dimensions you're modeling?

### 6.2 Max Beauchemin's position

> "Max created Apache Airflow … he wrote this whole manifesto about how slowly changing dimensions are terrible and that you should never model them this way. His whole point is that slowly changing dimensions are inherently non-idempotent — which in some way he's right, because he's all about this idea of *functional data engineering*: you treat your pipelines as functions, you have your inputs and your outputs, and it just works. In Max's opinion SCDs shouldn't really exist and you should just have, every day, whatever your dimension value is … his whole opinion is well, storage cost is so cheap, but the cost of fixing these data quality issues and introducing non-idempotent pipeline stuff into this realm can be so high, that you might as well just stick with daily dimensions." [22:47]

### 6.3 Slowly-changing vs. rapidly-changing

The instructor is explicit that the *slower* the change, the bigger the win [22:24]:

> "If you want to model it as a slowly changing dimension, the slower changing it is, the better — and that's where you get the most efficiency gains. If you have the most slowly changing it can be, it's a beautiful thing." [22:24]

A **rapidly changing dimension** (heart rate minute-to-minute) straddles the line between a metric and a dimension [21:53] and is a bad fit for SCD modelling — just use daily snapshots.

### 6.4 Instructor's position

> "This is where me and Max actually see the world a little differently, because I am a fan of slowly changing dimensions — I really like that compression that you see when using these things." [26:52]

**The compression argument** [25:35]: for a dimension that changes once, SCD Type 2 collapses 365 rows/year (daily snapshot) into 1 row per value-version — a start/end date range. If the dimension only changes once a week, the compression is much weaker and daily snapshots become competitive.

**Pitfall the instructor calls out — the "latest snapshot" option on this slide is a trap.** It's listed only to show why you would never pick it. See §4.

---

## 7. Why dimensions change

### 7.1 The slide (verbatim, [27:17])

> **Why do dimensions change?**
> - Someone decides they hate iPhone and want Android now
> - Someone migrates from team dog to team cat
> - Someone migrates from USA to another country
> - ETC ETC ETC

The slide's examples are the instructor's shorthand for the three universal drivers of dimensional change: **preference changes** (phone/brand), **affiliation changes** (team dog/cat), and **location changes** (country). Anything attached to an entity that any of those can shift is a candidate for SCD modelling.

---

## 8. How to model dimensions that change

### 8.1 The slide (verbatim, [28:14])

> **How can you model dimensions that change?**
> - Singular snapshots
>   - BE CAREFUL SINCE THESE ARE NOT IDEMPOTENT
> - Daily partitioned snapshots
> - SCD Types 1, 2, 3

### 8.2 The three options contrasted

```mermaid
flowchart TD
    Change[A dimension value changes] --> Q{How to model it?}
    Q -->|Option 1| Latest[Latest snapshot<br/>— one row per entity, current value only<br/>— NOT idempotent on backfill]
    Q -->|Option 2| Daily[Daily partitioned snapshot<br/>— one row per entity per day<br/>— idempotent, Max's preferred choice]
    Q -->|Option 3| SCD[SCD<br/>— one row per value-version<br/>— compresses daily snapshots by change frequency]
    Latest --> Bad["'You'll make Zach really really<br/>sad' — don't do this"]
    Daily --> Simple["Simple, verbose,<br/>always idempotent"]
    SCD --> Compressed["Compressed, more complex,<br/>idempotent only for Type 0 / Type 2"]
```

**The backfill thought experiment** [24:28]:

> "Say I'm 29 right now, and we backfill my Facebook data in 2012 when I was like 18. If the dimension is latest-snapshot, that data would pick up the 29 dimension, and it would be like 'Zach made this really really terrible post on Facebook when he was 29, he should have known better' — but actually I was a teenager, right? So this is where latest snapshot can be a problem, it can really put you in some hot water and might even get me cancelled." [24:28]

Daily snapshots fix this because the 2012 partition holds the *then-current* value (18). SCD Type 2 fixes it more compactly by storing one row `age=18, start=…, end=…` that covers the whole teenage range.

---

## 9. The SCD types

The instructor walks through all four in order, calling out which are idempotent.

### 9.1 SCD Type 0

**Slide (verbatim, [29:50]):**

> **The types of Slowly Changing Dimensions**
> - Type 0
>   - Aren't actually slowly changing (e.g. birth date)

**One-line definition:** a fixed dimension that doesn't change — no temporal column needed.

**When to use it:** when the value genuinely never changes (birthday, eye colour, phone manufacturer).

**Worked schema** (described [30:21], no slide):

```
<entity_id, dimension_value>
```

No `start_date`, no `end_date`. Just the key and the value.

**Idempotent?** Yes, trivially — unchanging inputs give unchanging outputs.

**Pitfall called out:** misclassifying an actually-changing dimension as Type 0 destroys history permanently. "If it's *genuinely* a dimension that will not change, then doing this is totally okay." [30:15]

### 9.2 SCD Type 1

**Slide (verbatim, [30:40]):**

> **The types of Slowly Changing Dimensions**
> - Type 1
>   - You only care about the latest value
>   - **NEVER USE THIS TYPE BECAUSE IT MAKES YOUR PIPELINES NOT IDEMPOTENT ANYMORE**

**One-line definition:** one row per entity, overwritten in place each time the value changes. No history.

**When to use it:** **never**, for analytics — this is the "latest snapshot" trap from §4 with a fancier name. The only exception is OLTP / online apps (see §5.3).

**Instructor's verdict** [30:40]:

> "This is the one I hate the most. I hate Type 1 the most — this is the one where you just don't care, like you just say okay the value changes but we only care about the latest value. Don't use this." [30:40]

**Idempotent?** No — backfilling picks up today's value for a historical date.

**Pitfall called out:** if you backfill a Type 1 dimension table, every old row attached to it will silently join onto the *current* value, not the value as of the historical date. Same failure mode as the `dim_all_fake_accounts` story in §4.2.

### 9.3 SCD Type 2 — the gold standard

**Slide (verbatim, [31:51]):**

> **The types of Slowly Changing Dimensions**
> - Type 2
>   - You care about what the value was from `start_date` to `end_date`
>   - Current values usually have either an `end_date` that is:
>     - `NULL`
>     - Far into the future like `9999-12-31`
>   - Hard to use:
>     - Since there's more than 1 row per dimension, you need to be careful about filtering on time
>   - **MY FAVORITE TYPE OF SCD**
>   - The only type of SCD that is purely IDEMPOTENT

**One-line definition:** one row per `(entity, value, time-range)` tuple, with explicit `start_date` and `end_date` columns bounding the window in which each value was correct.

**When to use it:** whenever the dimension genuinely changes over time *and* you care about "what was the value on date X?" (backfills, cohort analyses, historical reporting). Airbnb's internal guidance — which the instructor quotes [31:50] — calls this **"the gold standard of slowly changing dimensions."**

**Worked example** (described [32:11], no slide schema — reconstructed from the narration):

| entity_id | favourite_food | start_date  | end_date    | is_current |
|-----------|---------------:|------------:|------------:|-----------:|
| zach      | lasagna        | 2000-01-01  | 2010-12-31  | false      |
| zach      | curry          | 2011-01-01  | 9999-12-31  | true       |

Three conventions for the current row's `end_date` exist [33:22]:

1. Literal `9999-12-31` ("December 31st of the year 9,999" — Airbnb's choice)
2. `NULL`
3. A boolean `is_current` column alongside whichever of the above you pick

> "There's a lot of debate on this — I've posted about this on LinkedIn and some people like to use null for the end_date instead." [33:39]

**The idempotency win** [32:54]:

> "They're idempotent because you can go back — so back to 2012, what you would do is you say okay 2012 is between this start date and this end date, so that means it's this dimensional value. And we pull out the value in between start date and end date and that is great." [32:54]

**Pitfall called out — filtering is now non-trivial.** Every query against a Type 2 table has to include a `WHERE effective_date BETWEEN start_date AND end_date` predicate against whatever date you care about, otherwise you'll either drop rows (missing join) or multiply them (matching every version).

### 9.4 SCD Type 3

**Slide (verbatim, [34:20]):**

> **The types of Slowly Changing Dimensions**
> - Type 3
>   - You only care about "original" and "current"
>   - **Benefits**
>     - You only have 1 row per dimension
>   - **Drawbacks**
>     - You lose the history in between original and current
>   - **Is this idempotent?**
>     - Partially, which means it's not

**One-line definition:** a single row per entity with two value columns — `original_value` and `current_value` (sometimes also `original_date` and `current_change_date`, giving four columns total). No intermediate history.

**When to use it:** almost never in a data-engineering context. The instructor calls it a "gross middle ground" [34:38].

**Worked schema** (from narration [34:55] — four-column variant):

```
<entity_id, original_value, original_date, current_value, current_change_date>
```

**Idempotent?** **No** — "partially, which means it's not" [34:45].

**Pitfall called out — one-change-only.**

> "If your dimension changes more than once then you are done — you don't know. That's where SCD Type 3 fails the idempotency test: if something changes more than once, you lose that history and then backfilling will produce incorrect results because you lose that clarity." [34:38]

### 9.5 Recap — which types are idempotent

**Slide (verbatim, [35:49]):**

> **Which types are idempotent?**
> - Type 0 and Type 2 are idempotent
>   - Type 0 is because the values are unchanging
>   - Type 2 is but you need to be careful with how you use the `start_date` and `end_date` syntax!
> - Type 1 isn't idempotent
>   - If you backfill with this dataset, you'll get the dimension as it is now, not as it was then!
> - Type 3 isn't idempotent
>   - If you backfill with this dataset, it's impossible to know when to pick "original" vs "current" and you'll either…

The Type 3 bullet is literally truncated on the slide ("and you'll either…"). The instructor completes the thought in the narration: "…you lose that history and then backfilling will produce incorrect results because you lose that clarity." [35:30]

**Instructor's bottom line** [36:47]:

> "Pick between these — mainly Type 0 and Type 2 are the ones that you should really be looking at and honing your skills in." [36:47]

There are also Types 4, 5, and 6 in the wider literature; the instructor dismisses them as "very very rarely used in any data engineering context" [36:43].

---

## 10. Loading an SCD Type 2 table

### 10.1 The slide (verbatim, [37:00])

> **SCD2 Loading**
> - Load the entire history in one query
>   - Inefficient but nimble
>   - 1 query and you're done
> - Incrementally load the data after the previous SCD is generated
>   - Has the same `depends_on_past` constraint
>   - Efficient but cumbersome

### 10.2 The two strategies contrasted

```mermaid
flowchart LR
    subgraph A["Strategy A — full-history rebuild"]
        Daily1[Daily snapshots<br/>all of history] --> BigQuery[One big query<br/>collapses consecutive<br/>unchanged days] --> SCD1[SCD table]
    end
    subgraph B["Strategy B — incremental with depends_on_past"]
        PrevSCD[Previous run's SCD] --> Join[Full-outer join]
        Today[Today's daily snapshot] --> Join
        Join --> NewSCD[Updated SCD]
    end
```

**When to pick A (full-history rebuild):**
- Small datasets where rebuilding every day is cheap.
- When you don't want to manage the `depends_on_past` sequential-processing constraint.
- When you value simplicity over compute cost.

**When to pick B (incremental):**
- Large datasets (the instructor's Airbnb unit-economics pipeline processed every transaction back to 2016 on every run [39:01] — expensive).
- Production runs where latency matters and history is long.

**Pitfall called out — don't over-optimise.**

> "I always had this dream where I was like, I'm going to make it so unit economics loads incrementally, but I never got there because it didn't matter that much … You don't want to get caught up with the idea that every pipeline that you build has to be a Ferrari and has to be like perfect, with all the efficiencies, because that means you're wasting time on marginal value when you could be looking at new stuff." [38:44]

The operational heuristic: incremental is nicer *in theory*, but a working full-history rebuild that an analyst trusts beats an incremental pipeline that is still one sprint from shipping.

---

## 11. End-to-end: building an SCD Type 2 pipeline (distilled from the lecture)

The lecture does not show a live lab or any SQL on screen — the instructor defers all code to "the lab today" [34:02]. The step list below is a conceptual pipeline a reader can build from the rules the lecture states. It combines §3 (idempotency patterns), §9.3 (Type 2 shape), and §10 (loading strategy).

1. **Confirm the dimension really is slowly changing.** If it changes once-a-year: perfect fit. If it changes daily: use daily snapshots, not an SCD (§6.3).
2. **Pick the end-of-world convention.** `9999-12-31`, `NULL`, or `is_current BOOLEAN` — pick one and hold it across the whole warehouse (§9.3).
3. **Design the target table.** Columns: identifier, dimension value(s), `start_date`, `end_date`, and optionally `is_current`. Indexed/partitioned on `end_date` or `is_current` for filter performance (§9.3 pitfall).
4. **Decide on the load strategy.** Default to the full-history rebuild for simplicity (§10). Switch to incremental only when the cost of the rebuild is measurably hurting you or your SLA.
5. **If incremental, wire up `depends_on_past`.** A Type 2 incremental load reads its own previous partition and full-outer-joins it with today's snapshot; without `depends_on_past` a parallel backfill will erase history (§3.5).
6. **Use `MERGE` or `INSERT OVERWRITE`, never bare `INSERT INTO`.** Every write path in the pipeline must be re-runnable (§3.2). The `TRUNCATE`-equivalent is implicit in `INSERT OVERWRITE`.
7. **Put bounded windows on every upstream read.** Always `start_date >= X AND end_date < Y`. No unbounded `>` filters (§3.3).
8. **Add partition sensors on *every* upstream input**, not just the primary one (§3.4).
9. **Never join against the SCD by `"latest" partition`** except during backfill — and only when the SCD is correctly modelled, because a Type-2 SCD's "latest partition" carries the full historical range (§4.3).
10. **Verify idempotency before declaring done.** Run the pipeline twice for the same date window and diff the output — zero rows different is the only acceptable result.

---

## 12. Summary table

| Concept | When to use it |
|---|---|
| **Idempotent pipeline** | Always, for analytics pipelines. Required for reproducible backfills. |
| **`INSERT OVERWRITE` / `MERGE`** | Every write path. Replaces bare `INSERT INTO`. |
| **Bounded window (`start >=` AND `end <`)** | Every filter on a date column. Unbounded `>` makes run-time depend on run-date. |
| **Full-set partition sensors** | Any pipeline with more than one upstream input. |
| **`depends_on_past`** | Any cumulative pipeline that reads its own previous output. |
| **"Latest partition" read** | Only when backfilling against a properly-modelled SCD Type 2. Never in production. |
| **SCD Type 0 (fixed)** | A dimension that genuinely cannot change (birthday, eye colour, manufacturer). |
| **SCD Type 1 (overwrite)** | OLTP / online apps only. Never in analytics. |
| **SCD Type 2 (`start_date`/`end_date`)** | Default choice for any analytics dimension that changes over time. |
| **SCD Type 3 (original + current)** | Avoid; fails idempotency once anything changes twice. |
| **Latest snapshot** | Never — use Type 2 or daily snapshots instead. |
| **Daily snapshot** | When SCD modelling is not worth the complexity, or when changes are too frequent for Type 2 to compress meaningfully. |
| **Full-history rebuild of SCD** | Small/medium tables, or when the simplicity of one query outweighs the compute cost. |
| **Incremental SCD load** | Large tables where rebuild cost materially hurts; requires `depends_on_past`. |
