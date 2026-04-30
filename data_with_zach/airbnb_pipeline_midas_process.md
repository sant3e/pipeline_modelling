# Airbnb MIDAS Process — Building High-Trust Data Pipelines

**Source:** [Data Pipelines & Spec Writing — Data with Zach](https://youtu.be/JiedBnTFCeg?si=qP9ThMU6XvVI73FC) (1:18:47)
**Method:** Native English captions + tesseract OCR over **1182 frames extracted at 0.25 fps** (one frame every 4 seconds) from the full video at 1024px width. Frames were pulled directly with `ffmpeg -vf "fps=0.25,scale=1024:-2"` from the yt-dlp download, bypassing the `/watch` skill's 100-frame cap. The deduper identified ~16 distinct content slides across the first 45 minutes plus a ~33-minute live demo building an actual design spec (EcZachly Inc User Growth Pipeline) in Google Docs and Lucidchart. Slide text is reproduced verbatim where OCR was clean; captions disambiguated OCR errors. The schemas, metrics, and quality checks in §12 are reproduced from the instructor's live typing in the demo document.

---

## 1. Intro — the problem this lecture solves

The cold-open lands on a slide asking the audience to self-identify [00:36]:

> **How many of you have experienced working with bad data?**
> The symptoms might include:
> - Rage
> - Irritability
> - Insomnia

> "Good pipelines start with good documentation. At Airbnb they have this thing called the MIDAS process, which is how you build a solid-gold pipeline that is going to stick around for a long time — that people understand, that people know how to debug, that people know how to improve, and it really allows pipelines to have a lot longer long-term value." [00:05]

### 1.1 Agenda — the slide (verbatim, [01:00])

> **What are we covering today?**
> - How to build high trust in the data sets that you build
> - How to build good data documentation
> - Data quality checks and how they're different between facts and dimensions

The tension the lecture returns to: **up-front spec work vs. just-start-coding pressure.** Most analysts ask data engineers to "just quickly pull this data," which pushes engineers to skip spec review, ship opaque pipelines, and then pay for it with multiple painful backfills. MIDAS is the industrial-strength antidote — arguably, as the instructor admits, "almost too onerous" [19:44] — but even adopting 2–3 of its nine steps dramatically improves outcomes.

---

## 2. What does data quality even mean?

### 2.1 The slide (verbatim, [03:44])

> **What does data quality even mean?**
> - **DISCOVERABLE!**
> - Misunderstood / incomplete definitions of data quality
> - There aren't any NULLs or duplicates
> - There is business value being derived from the data
> - The data is easy to use
> - The data arrives in a timely manner

### 2.2 The six dimensions, unpacked

**1. Discoverability** [03:53]: can someone find the data if it exists?

> "If someone's trying to make a decision and they want to know 'oh, does this data exist?' — is it easy to get that data and easy to find that data if it exists? Part of this is a cataloging problem of showing all the data that your company has." [03:53]

Mostly a data-infrastructure concern (catalogs, lineage, search), but it's the first thing called out because without it, even perfect data is invisible.

**2. Misunderstood / incomplete definitions** [04:36] — the Zillow cautionary tale:

> "Zillow thought they had this perfect machine-learning model that was going to predict the housing market. They bought a bunch of real estate and then they lost a hundred million or something like that, because they were so confident in the data — but they didn't think about the gaps. What other data points might be very important to also include?" [04:36]

The pitfall is treating "the data we have" as "all the data that matters." Black-swan gaps (e.g. COVID) break confident models.

**3. No NULLs / no duplicates** [05:53] — the "standard" definition of quality, but the slide deliberately lists it third to emphasize it's necessary-but-far-from-sufficient.

**4. Business value** [06:12]:

> "Business value usually means money in some regard. Every pipeline you write is either going to generate more money or it's cost savings — making Jeff Bezos less rich is one of our goals as data engineers. The rare exception is strategic value — data sets for big executive decisions. I've written one or two of those in my whole career." [06:12]

Even "leading-indicator" metrics (signups at Facebook) trace back to revenue. If you can't draw the line from your pipeline to money-in or money-out, question why you're building it.

**5. Easy to use** [09:07]:

> "The column names are obvious. At Airbnb, dimension columns start with `dim_` and metric columns start with `m_`. That's a very common naming convention — I wish it got more adopted across industry." [09:07]

This puts the `dim_`/`m_`/`fct_`/`agg_` prefix convention on a collision course with last week's "use complex struct/array types for compactness" advice. The resolution: know your consumer (Day 1 tension, revisited).

**6. Timely arrival** [10:31]:

> "A big common thing between analytics and data engineering is when there's a data delay — analytics is like 'data engineering, where's the data, what's going on?' Especially when there isn't an agreed-upon refresh interval." [10:31]

The instructor's Airbnb unit-economics pipeline refreshed every 3 days — so "data is 2 days late" was a non-event. An explicit SLA kills most of the noisy pings.

### 2.3 The one-line compression — slide at [12:16]

> **Data Quality is data trust + data impact!**

> "If you can consistently create data sets that have those two properties, you're going to get promoted very quickly. That's more difficult to do than you would think." [12:34]

---

## 3. How do you build high trust in data sets?

### 3.1 The slide (verbatim, [13:04])

> **How do you build high trust in data sets?**
> - Before you start coding, **LEAN INTO EMPATHY!**
> - A spec review of the pipeline design
> - Clarify the business impact BEFORE coding!
> - Ask downstream stakeholders about all current and future needs
> - Follow the Airbnb MIDAS process

### 3.2 The empathy exercise

> "Get all of your downstream stakeholders together and ask: if cost and time weren't an objection, what data would you want? Have them shoot for the sky, for two reasons. One is it gives you a lot more clarity on all the problems they're trying to solve. It can also give you ideas of what to do in a year or what to do in six months. As you progress from senior to staff data engineer, your goal is to determine what to work on next — that is one of the most important things." [13:30]

### 3.3 Two-reviewer spec

> "At Airbnb, every spec had to be reviewed by at least another staff data engineer — I couldn't review my own spec. And it also needed to be reviewed by the stakeholders. Both a technical review by an experienced engineer and a review by downstream stakeholders." [15:02]

### 3.4 "Clarify business impact BEFORE coding" — the promotion hack

**Pitfall the instructor calls out — and leans into:**

> "If you can build a spec that looks very promising, that has a lot of really good business impact, and you can convey all of that within the year — say it's November/December — then that can count towards that year's performance review. You essentially can take credit for the impact before it's delivered." [16:29]

This is a frank piece of career advice: the spec is a dual-purpose artifact — a design document and a promotion packet.

### 3.5 Avoid "bespoke hell"

> "Stakeholders are going to have a very specific narrow question — like 'I need to know availability of Airbnbs in Brazil in July 2023 because there's a big event going on.' Don't build your pipelines to answer that narrow question. If you do, you're going to have a bad time. They'll come back with another narrow question and you'll build another pipeline that's almost the same — me and my manager at Netflix called this *bespoke hell*. Build a data model that answers their questions today *and* the questions they'll have in six months." [17:45]

---

## 4. The Airbnb MIDAS process — 9 steps

### 4.1 The slide (verbatim, [20:20])

> **Airbnb MIDAS process**
>
> | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 |
> |---|---|---|---|---|---|---|---|---|
> | Design Spec | Spec Review | Build & Backfill Pipeline | SQL Validation | Data Review | Code Review | Minerva Validation | Minerva Migration | Launch PSA |

*Note on the diagram: the slide shows the nine steps as a horizontal timeline with step numbers above, and labels on alternating rows below (Steps 1, 3, 4, 7, 8, 9 on one row; Steps 2, 5, 6 on the row below). The instructor walks the highlighted step forward one frame at a time, which is why the OCR shows dozens of near-identical slides across [20:20–25:00].*

### 4.2 The nine steps explained

**Why the name:** [20:28]

> "Midas — he's a legend for a golden-touch kind of person. Whatever King Midas touched turned to gold. The MIDAS process is how to create golden data sets that are very valuable and keep giving value." [20:28]

```mermaid
flowchart LR
    S1[1. Design Spec] --> S2[2. Spec Review<br/>tech + stakeholder]
    S2 --> S3[3. Build & Backfill<br/>1-month backfill only]
    S3 --> S4[4. SQL Validation<br/>by analytics partner]
    S4 --> S5[5. Data Review<br/>data architect]
    S5 --> S6[6. Code Review<br/>unit + integration tests]
    S6 --> S7[7. Minerva Validation<br/>metrics check]
    S7 --> S8[8. Minerva Migration<br/>metrics live]
    S8 --> S9[9. Launch PSA]
```

**Step 1 — Design Spec** [20:52]: author the full design document (§5 for contents).

**Step 2 — Spec Review** [21:04]: a staff data engineer reviews technical fit, *separate* from stakeholder review of business fit.

**Step 3 — Build & Backfill** [21:17]: write the Spark + Airflow code; **backfill one month only**, not all of history.

> "When you backfill, you're not backfilling all of history at first — you backfill one month. So then the analyst will start on step four… I built eight or nine of these pipelines at Airbnb and every time I finished my backfill I'm like 'this is rock solid, I got it perfect the first time' — and every single time without fail, there were bugs. That's why you only backfill a month. If you backfill more than a month and they find a bug, you have to back fill it all again. That's painful." [21:54]

**Step 4 — SQL Validation** [22:18] — **by someone other than the author.**

> "SQL validation needs to happen by someone who isn't you. Usually an analytics partner, an analyst, or an analytics engineer. Because if you build the pipeline, your ability to check the quality is impaired by the fact that you built it. It's kind of like how people are unwilling to admit their children are ugly, even though some people have ugly children." [22:21]

**Step 5 — Data Review** [23:24]: the data architect scans for modeling bugs that slipped past the spec review.

**Step 6 — Code Review** [23:50]: the data architect reviews Spark code — "the big thing is looking to see if they have tests. Unit tests *and* integration tests."

**Step 7 — Minerva Validation** [22:55]: Minerva is "an open-source metric-repository container thing that Airbnb uses to hold all their business metrics." The metrics get validated.

**Step 8 — Minerva Migration** [24:23]: migrate the metrics into production Minerva.

**Step 9 — Launch PSA** [24:37]: one final sign-off by a staff data scientist, then announce it.

### 4.3 When to run MIDAS vs. skip it

Slide at [25:04]:

> **Why all this upfront work?**
> - Pre-build stakeholder buy-in dramatically increases data trust!
>   - They feel like they have skin in the game!
> - **THIS PREVENTS PAINFUL BACKFILLS WHEN YOU MISS A REQUIREMENT**

Slide at [29:44]:

> **When should you do this heavy process?**
> - Are important decisions being made on this data?
> - Is this data not going to change much over the next year?

**One-line rule:** run the full nine-step MIDAS when the pipeline is (a) multi-year master data and (b) supporting important decisions. For exploratory or short-lived pipelines, skip it.

**Pitfall the instructor calls out — the heavy process itself has a cost:**

> "Just because you're doing a heavy quality process doesn't mean you're delivering value. Sometimes not doing the heavy process will deliver more value. There's a gradient — it's not 'always do the process or never do the process.'" [31:42]

When domain churn is high (the instructor's payments-platform example [30:56]), the MIDAS work gets deprecated in three months and the investment is lost.

---

## 5. What is in a good design spec?

### 5.1 The slide (verbatim, [32:08])

> **What is in a good design spec?**
> - Description (why are you building this?)
> - Flow Diagrams
> - Schemas
> - Quality checks
> - Metric definitions
> - Example queries

These are the six artifacts you owe the reviewer — one paragraph of "why", a Lucidchart diagram, DDL, check definitions, metric math, and SELECT examples.

### 5.2 Flow diagram — what it looks like

The slide at [33:32] shows a diagram with source tables feeding a fact table, which feeds an aggregate table, which feeds metrics. Reproduced as Mermaid:

```mermaid
flowchart LR
    DC[dim_countries] --> FA[fact_activity<br/>master data]
    DU[dim_users] --> FA
    RA[raw_activity] --> FA
    FA --> AGG[agg_fact_activity<br/>grouped rollup]
    AGG --> M[ratio metrics<br/>per-user metrics]
```

**When to use what shape:**
- Cylinders / rectangles for tables.
- Arrows for data flow direction.
- Colour the master-data node differently (orange in the slide) — it's the primary consumer-facing table.

**Tool preference** [34:29]: Lucidchart. "Google Drawing is okay but I always feel like a kindergartener writing my freaking flow diagrams with crayons."

### 5.3 Schema conventions — the slide (verbatim, [35:00])

> **What does a good schema look like?**
> - Good names (probably `fct`, `dim`, `scd`, or `agg` in the name!)
> - Column comments on every column!
> - Follow the naming conventions your company chooses!
> - If they don't have naming conventions, **THERE'S A SPOT FOR HUGE IMPACT!**

**One-line rule:** every table name carries its shape in its prefix (`fct_`, `dim_`, `scd_`, `agg_`), and every column has a comment.

**When to use each prefix:**
- `fct_` — fact tables (event logs, transactions)
- `dim_` — daily dimension snapshots
- `scd_` — slowly-changing dimensions (Type 2 with `start_date`/`end_date`)
- `agg_` — aggregate rollups off a fact or dim

**Pitfall called out — no conventions is an opportunity, not a reason to give up:**

> "There's a lot of companies that aren't doing this because they're not big tech and they're not so far advanced. That can be another great place to go — build the conventions if they don't exist. You're going to be very far ahead of a lot of different people." [36:30]

---

## 6. Quality checks — the three tiers

### 6.1 The slide (verbatim, [37:08])

> **Quality checks**
> - **Basic checks**
>   - Not NULL, no duplicates, enum values are all valid
> - **Intermediate checks**
>   - Row count looks good, week-over-week row count cut by dimensions looks good
>   - Are business rules enforced?
> - **Advanced checks**
>   - Seasonality adjusted row counts look good

### 6.2 Tier-by-tier

**Basic** [37:21]:

> "Basic checks generally speaking — every pipeline should have these all the time, because if they didn't, what are we doing? They're so cheap, they're free essentially." [37:21]

Canonical basic checks: `NOT NULL` on every column that shouldn't be null, `COUNT(*) > 0` (table isn't empty), `COUNT(DISTINCT pk) = COUNT(*)` (no duplicates), enum columns' values all in the allowed set.

**Pitfall called out — data lakes don't enforce enums for you:**

> "In the data-lake environment it's different from Postgres. Postgres is going to enforce enums for you. But in Spark or Presto, it's a lot more flexible so you need to test these values yourself." [38:10]

**Intermediate** [38:18]:

> "Most of this is row-over-row or week-over-week row counts. Week-over-week, not day-over-day — because Saturday versus Friday is going to be weird. Companies have different behaviors on Saturday than Friday. If you compare Saturday to last Saturday, that's a better consistent trend." [38:18]

Canonical intermediate: total row count in-range vs. last week, row count sliced by key dimension in-range vs. last week, business-rule assertions (e.g. "a user with an active policy has at least one car").

**Advanced** [39:07]:

> "Seasonality-adjusted row counts — so then you can look at both week-over-week but also in context with last year or the year before. Your data-quality checks don't false-positive more than they should." [39:07]

> "At Airbnb it was like… seasonality-adjusted row count was a YAML configuration, one line of code, done." [39:58]

Advanced = machine-learning-backed expected-range predictions. High infrastructure cost; low false-positive rate once in place.

**Pitfall called out — Christmas false positives:**

> "These intermediate checks fail on Christmas all the time. It's annoying how often they fail on Christmas because of the seasonality." [39:00]

Without advanced checks, on-call during the holidays is a sea of false alarms.

---

## 7. How to pick good quality checks

### 7.1 The slide (verbatim, [40:08])

> **How do I pick good quality checks?**
> - Dimension and fact data require somewhat different checks!

### 7.2 Dimensional Quality Checks — the slide (verbatim, [40:20])

> **Dimensional Quality Checks**
> Dimensional tables usually:
> - Grow or are flat day-over-day → Table is Growing check is very common
> - Don't grow sharply (percent difference from last week should be small)
> - Have complex relationships that should be checked → think foreign keys in relational world

**When to use which:**
- **Table-is-growing check:** for any dimension table with cumulative design. Fires if today's row count < yesterday's.
- **Percent-change-in-range check:** catches sudden spikes (e.g. 2 billion new signups this week). Threshold is tuned to the dataset's volatility.
- **FK-like relationship checks:** e.g. "an active insurance policy must have ≥ 1 car attached" or "Facebook friend count must be ≤ 5000" [41:28] — business invariants the dimension tables must preserve.

### 7.3 Fact Quality Checks — the slide (verbatim, [42:16])

> **Fact Quality Checks**
> Fact tables usually:
> - Have a seasonality to them (week-over-week is much better than day-over-day)
> - Affected by holidays (Christmas, New Years false positive a lot!)
> - Can grow and shrink (table is growing is not a good check here)
> - More prone to duplicates (deduplicate check is a must)
> - More prone to NULLs and other row-level quality issues
> - Have references to entities that should exist (similar to FK checks in relational world)

**When to use which:**
- **Seasonality-aware row-count check** (WoW with holiday overrides): the primary volume-health signal for fact data.
- **Deduplicate check:** required for every fact table. Event logs duplicate more than OLTP snapshots do.
- **NOT NULL per column:** fact logs are written by application code that can be sloppier than the OLTP-side database constraints.
- **Entity-reference check:** e.g. "every `user_id` in a notification event exists in `dim_users` and is not deactivated" [43:22].

**Pitfall called out — `table_is_growing` doesn't work for facts.** Fact tables legitimately shrink (e.g. traffic drops on weekends) — the dimension-side check is a false positive here.

### 7.4 The `APPROX_COUNT_DISTINCT` rule — the slide (verbatim, [44:20])

> **Fact Data Quality checks**
> - If you're using Presto, use `APPROX_COUNT_DISTINCT` instead of `COUNT(DISTINCT)` for deduped checks. It's 99.9% the same but dramatically more efficient

**One-line definition:** `APPROX_COUNT_DISTINCT` uses HyperLogLog to approximate cardinality with ~1% error at a fraction of the memory cost.

**When to use it:** any dedupe / distinct check in Presto running on a high-volume fact table.

> "Count-distinct in Presto is terrible — if you have high-volume fact data, Presto will just die. `APPROX_COUNT_DISTINCT` captures 99.9% of the time and it will make your pipeline run faster." [44:29]

**Pitfall called out — don't use it as a hard uniqueness gate.** For a primary-key uniqueness assertion you genuinely need exactness; use `COUNT(*) = COUNT(DISTINCT pk)` at ingest on a smaller window. Reserve `APPROX_COUNT_DISTINCT` for volume-health checks where 99.9% accuracy is fine.

---

## 8. End-to-end: building the "EcZachly Inc User Growth Pipeline" spec [45:00–78:33]

The live demo walks through every artifact in §5.1. The instructor starts from an empty Google Doc titled *EcZachly Inc User Growth Pipeline*, then fills it out section by section while explaining each choice.

### Step 1 — Write the description [45:20]

```markdown
# EcZachly Inc User Growth Pipeline

EcZachly Inc is a new startup that wants to measure its website traffic and user growth.

The goal of this pipeline is to answer the following questions:

- How many people are going to www.eczachly.com and www.zachwilson.tech on a daily basis?
- What is the geographical and device breakdown of that traffic?
- Where are these people coming from? LinkedIn? Substack?
- How many people are signing up with an account on www.eczachly.com/signup each day?
- What percentage of traffic is converting to signing up?
- How many people are purchasing boot camps and courses at www.eczachly.com/bootcamp?
- What percentage of signups convert to paying customers?
```

> "As a data analyst comes to this spec, you can get a lot of information just from the description of a pipeline. If they need to know about a metric, it's great." [45:53]

### Step 2 — Business Metrics table [46:23]

| Metric name | Is guardrail? | Definition |
|---|---|---|
| **Sign-up conversion rate** | Yes | `COUNT(signups) / COUNT(website_hits)` |
| **Purchase conversion rate** | Yes | `COUNT(purchases) / COUNT(signups)` |
| **Traffic breakdown** | No | `COUNT(website_hits) GROUP BY referrer` |

**Guardrail metric defined** [47:57]:

> "A guardrail metric is a metric that signifies a problem to the business that is really bad. Especially in the case of an A/B test — if the A/B test is very negative on this metric, don't launch it. Whereas a non-guardrail metric might go down but whether that's good or bad for the business is less clear." [47:57]

- **Sign-up conversion rate** is a guardrail: a drop signals "landing page is broken."
- **Purchase conversion rate** is a guardrail: a drop signals "checkout page is broken."
- **Traffic breakdown** is *not* a guardrail: an A/B test on the site shouldn't change where external traffic originates, so it's not a test-gating signal.

**Pitfall called out — put traffic breakdown as *pivoted* columns, not rows:**

> "If I wasn't trying to build this spec in 40 minutes I would do it that way — break it into traffic_linkedin_percent, traffic_twitter_percent and pivot it out. Then that's just one number, whereas GROUP BY referrer is dozens of numbers." [51:17]

### Step 3 — Flow diagram (Lucidchart) [52:43]

The instructor pastes the earlier slide's diagram and adapts it. No dimension tables (it's a brand-new startup, no master data yet), but two API-enrichment steps between the raw events and the fact table:

```mermaid
flowchart LR
    Events[events<br/>raw logs JSON blob] --> IPE[IP Enrichment<br/>API call → country]
    Events --> UAE[User-Agent Enrichment<br/>API call → device]
    IPE --> FWE[fct_website_events<br/>master data]
    UAE --> FWE
    FWE --> AWE[agg_website_events<br/>daily rollup]
    AWE --> SCR[Sign-up conversion rate]
    AWE --> PCR[Purchase conversion rate]
    AWE --> TB[Traffic breakdown]
```

> "We actually aren't going to be doing any joins with dimension tables because my business is pretty new — I don't have any master data. But we have things in the middle: IP enrichment and user-agent enrichment are mostly API calls to take the data you have and make it more complete." [55:38]

**Note on source-schema documentation:** the instructor deliberately *omits* the raw-events table schema:

> "The source schemas do not matter — it's all about the data modeling you're doing. People trust that you're going to do the right thing with the source." [54:51]

### Step 4 — Schema for `fct_website_events` [57:22]

> Table description: *This table is a list of all events for eczachly.com and includes IP enrichment and user-agent enrichment for country and device-specific information.*

| Column name | Column type | Column comment |
|---|---|---|
| `user_id` | `BIGINT` | Nullable for logged-out events. The user who generated this event. |
| `logged_out_user_id` | `BIGINT` | Never null. Murmur3 hash of IP address and device information. |
| `dim_country` | `STRING` | The country associated with the IP address of this request. |
| `dim_device_brand` | `STRING` | The device brand associated with this request (iPhone, Android, etc.). |
| `dim_host_name` | `STRING` | The host associated with this event: `eczachly.com`, `zachwilson.tech`, etc. |
| `dim_action_type` | `STRING` | An enumerated list of actions a user can take: sign_up, watch_video, go_to_landing_page, etc. |
| `event_timestamp` | `TIMESTAMP` | The UTC timestamp for when this event occurred. |
| `other_properties` | `MAP<STRING, STRING>` | Any other valid properties that are part of this request. |
| `ds` | `STRING` | The date partition for this table. |

> Unique key: `(logged_out_user_id, event_timestamp)`.

**Pitfall called out — nullable user_id requires a fallback ID** [64:32]:

> "Since `user_id` is nullable, we need `logged_out_user_id` — a hash of IP and device info. Every network request has an IP address, so this is never nullable. We use a murmur3 hash. One of my favorite hashes." [64:32]

**Pitfall called out — always log timestamps in UTC and say so in the comment** [63:12]:

> "This is a great example of why documentation matters even for timestamps. When you have a timestamp, is it London time? East Coast? Pacific? Who knows. Label it `UTC timestamp for when this event occurred`." [63:12]

### Step 5 — Schema for `agg_website_events` [66:58]

> Table description: *This table is an aggregated view of all website events — daily rollup grouped by multiple dimensions via an `aggregation_level` column.*

| Column name | Column type | Column comment |
|---|---|---|
| `dim_action_type` | `STRING` | The enumerated action type. |
| `dim_country` | `STRING` | Countries for the IP country. |
| `dim_device_brand` | `STRING` | Device brand — Android, iPhone, etc. |
| `event_hour` | `INTEGER` | The hour this event took place in UTC. |
| `m_total_events` | `BIGINT` | The total number of events for this slice. |
| `aggregation_level` | `STRING` | How this table is grouped. Values include: `dim_action_type`, `dim_action_type,dim_country`, `dim_action_type,dim_country,dim_device_brand,event_hour`, `overall`. |
| `ds` | `STRING` | The date partition for this table. |

**The `aggregation_level` pattern** — the non-obvious trick [70:13]:

> "You can have all of these different aggregation levels in one table. Then you don't have to run the GROUP BYs — you just say `SELECT FROM this_table WHERE aggregation_level = 'overall'` for the total, or `WHERE aggregation_level = 'dim_country,dim_action_type'` for the country×action split." [70:13]

**One-line definition:** one rollup table that holds multiple `GROUP BY` grain levels, distinguished by a string column naming the grouping. The metric layer becomes `SELECT … WHERE aggregation_level = 'X'` + an optional divide.

**When to use it:** when downstream consumers want many differently-grained rollups off the same fact table and you don't want to either (a) materialise N tables or (b) pay the aggregation cost at query time. Trade-off: the table stores redundant aggregate rows; query-side is cheap.

### Step 6 — Quality checks [73:37]

**For `fct_website_events`:**

- `NOT NULL` on `dim_host_name`, `dim_action_type`, `event_timestamp`, `dim_country`, `logged_out_user_id`.
- `dim_device_brand` **can be NULL** — bots like Googlebot hit the site without a device brand.
- No duplicates on the primary key `(logged_out_user_id, event_timestamp)`.
- `dim_host_name` is well-formatted: `www.xxx.com`.
- Row-count checks grouped by `dim_host_name`: WoW check on `www.eczachly.com` and `www.zachwilson.tech` (the two big hosts deserve individual monitoring).
- Enumeration check on `dim_action_type`: must be one of `sign_up`, `purchase`, `login`, etc.

**For `agg_website_events`:**

- Skip the `NOT NULL` checks the fact table already enforces — they can't catch anything here because the upstream is already trusted [76:55]:

> "If we did the NOT NULL check on the table above, do we need to do it again? In some ways you don't, because these are not going to catch anything — if they're going to be caught, they'll be caught upstream." [76:55]

- **Cross-grain sanity check:** `overall` rollup should have more data than any other rollup (since it's the least-specific grouping, every row falls into it).
- **Advanced check on `event_hour`:** should look seasonal — i.e. match the expected diurnal pattern.
- `m_total_events > min_threshold` assuming there's data every hour.

**Pitfall called out — skip redundant upstream checks on aggregates.** Doing `NOT NULL` on every column of every downstream table bloats the check catalog and costs compute without adding signal. The rule: if the check would only fail when an upstream check already fails, skip it.

---

## 9. Summary table

| Concept | When to use it |
|---|---|
| **Data quality = trust + impact** | Always — the north star. Without both, the pipeline is "technically correct, nobody uses it." |
| **Discoverability** | Invest early — a data catalog unlocks every other quality gain. |
| **`NOT NULL` + no duplicates** | Every pipeline, every day. Necessary but insufficient. |
| **Business-value linkage** | Every pipeline — be able to name the revenue or cost path. Strategic-only pipelines are rare (~1–2 per career). |
| **Easy-to-use column names** (`dim_`, `m_`, `fct_`, `scd_`, `agg_` prefixes) | Every table and column. Pick conventions if your company lacks them. |
| **Agreed data-arrival SLA** | Every pipeline — kills the "where's my data?" pings. |
| **Empathy workshop with stakeholders** | Before coding on any high-impact pipeline. |
| **Two-reviewer spec** (tech + stakeholder) | Every MIDAS-grade pipeline. |
| **Clarify impact BEFORE coding** | Every performance cycle — lets you claim end-of-year credit on in-flight work. |
| **Full MIDAS (9 steps)** | Multi-year master data supporting important decisions, in a stable domain. |
| **Partial MIDAS (a few steps)** | Anything important enough to outlive a quarter but not multi-year. |
| **Skip MIDAS** | Exploratory / prototype / churn-heavy domains. |
| **One-month backfill before scaling up** | MIDAS Step 3. Bugs surface in analyst review; avoid re-backfilling full history. |
| **SQL validation by *not* the author** | MIDAS Step 4. Authors can't see their own bugs. |
| **Flow diagram (Lucidchart)** | Every MIDAS spec. Always with source → fact → agg → metric progression. |
| **Column comments + UTC on timestamps** | Every column of every schema. Especially timestamps. |
| **Basic quality checks** (NOT NULL, no dupes, enum valid, not empty) | Every pipeline, always. Essentially free. |
| **Intermediate checks** (WoW row count, row count by dim, business-rule assertions) | Any pipeline past the prototype stage. |
| **Advanced checks** (seasonality-adjusted, ML-backed) | Mature data platforms; reduces holiday false positives. |
| **`table_is_growing` check** | Dimension tables only. Wrong answer for facts. |
| **Dedupe check** | Fact tables always; dimension tables via primary-key uniqueness. |
| **FK-like entity checks** | Both fact and dimension when the business rule exists (e.g. "no deactivated users receive notifications"). |
| **`APPROX_COUNT_DISTINCT`** | Presto dedupe/cardinality checks at high volume. Not for hard uniqueness assertions. |
| **`aggregation_level` column pattern** | When you need many rollup grains off the same fact table without N separate tables. |
| **Skip redundant upstream checks** | Downstream aggregate tables — don't re-check NOT NULL columns the fact table already asserts. |
| **Guardrail metric labeling** | Every metric in a spec — drives A/B test launch-blocking logic downstream. |
| **Logged-out-user hash** (murmur3 of IP + device) | Any event stream with nullable `user_id`. Use as fallback primary key component. |
