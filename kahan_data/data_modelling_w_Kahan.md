# Data Modelling with Kahan — Playlist Tutorial

> A step-by-step tutorial built from Kahan Data Solutions' YouTube playlist on dimensional modelling.

**Source**: [Data Modeling playlist on YouTube](https://youtube.com/playlist?list=PLy4OcwImJzBLWhUqduwLs30YHiDpX4Xp7)
**Instructor**: Kahan Data Solutions
**Videos**: 17 lessons, ~2h 45min total
**Generated**: 2026-04-30
**Method**: downloaded with `yt-dlp`, frames extracted at 0.25 fps (1 frame per 4 s, uncapped) with `ffmpeg`, transcripts parsed from native YouTube captions, per-frame OCR via `tesseract` (vision API unavailable). Each chapter synthesized by a dedicated subagent from transcript + OCR inputs.

---

## Table of Contents

1. [Data Modeling in the Modern Data Stack](#1-data-modeling-in-the-modern-data-stack)
2. [Data Modeling Tutorial: Star Schema](#2-data-modeling-tutorial-star-schema)
3. [Comparing 3 Types of Data Modeling](#3-comparing-3-types-of-data-modeling)
4. [Data Architecture 101: The Modern Data Warehouse](#4-data-architecture-101-the-modern-data-warehouse)
5. [Data Architecture 101: The Lambda Strategy](#5-data-architecture-101-the-lambda-strategy)
6. [The Missing Piece in Many Data Pipelines](#6-the-missing-piece-in-many-data-pipelines)
7. [How Would You Model This Data?](#7-how-would-you-model-this-data)
8. [3 Data Modeling Mistakes That Can Derail a Team](#8-3-data-modeling-mistakes-that-can-derail-a-team)
9. [How to Track History in a Data Warehouse](#9-how-to-track-history-in-a-data-warehouse)
10. [dbt vs Stored Procedures](#10-dbt-vs-stored-procedures)
11. [What is an "Analytics" Database?](#11-what-is-an-analytics-database)
12. [Creating a Data Model w/ dbt: Dimensions](#12-creating-a-data-model-w-dbt-dimensions)
13. [Creating a Data Model w/ dbt: Facts](#13-creating-a-data-model-w-dbt-facts)
14. [Creating a Data Model w/ dbt: Tests](#14-creating-a-data-model-w-dbt-tests)
15. [3 Reasons Data Modeling Gets Attention](#15-3-reasons-data-modeling-gets-attention)
16. [The Struggle of Data Modeling](#16-the-struggle-of-data-modeling)
17. [The 4 Common Types of Dimensions](#17-the-4-common-types-of-dimensions)
18. [Playlist-Level Summary: Concept → When to Use](#playlist-level-summary-concept--when-to-use)

---

## 1. Data Modeling in the Modern Data Stack

*Duration: 10:14 · [Watch on YouTube](https://www.youtube.com/watch?v=IdCmMkQLvGA)*

### Intro

The rise of the modern data stack brought a wave of new tools but no consensus on how to model data on top of them. Kahan frames the video as a tour of why modeling still matters and what the common options look like: "why data modeling is still such an important topic even in the modern stack, we'll review some of the most common approaches that people tend to take, and then finally leave you with some things to consider" [00:15]. The goal is orientation — not prescription — so you can pick an approach that fits your team.

### Core concepts

- **Why data modeling still matters** — Even with cheap storage and powerful compute, modeling imposes the structure and shared language that a data team needs.
  - **When to use**: Always — it is framed as a prerequisite, not an optional step.
  - **Example**: Kahan lists four drivers:
    1. *Many data sources* — "there are so many sources that just get thrown over the fence so to speak to the engineer to figure out" [01:06].
    2. *Wide range of data consumers* — differing expectations across the business [01:16].
    3. *Optimization (speed and cost)* — in cloud warehouses "the most expensive component is not storage but rather computation" [01:50].
    4. *Mental clarity* — "it provides a clear strategy that everyone's going to follow and the rules for how you're going to build tables or write queries" [02:13].
  - **Pitfalls**: Without a strategy you "get bombarded with a ton of information and not really know how to handle it" [01:01].

- **Normalized modeling (Inmon)** — A normalized enterprise data warehouse mirroring source systems, feeding department-specific data marts. "This was made famous by Bill Inmon... this warehouse is designed to mimic the actual source systems itself, so this is all normalized meaning there's no data redundancy" [02:46].
  - **When to use**: When a single, authoritative source of truth that faithfully represents source systems is the priority, and departments will consume via their own marts.
  - **Example**: The pipeline shape is:

    ```mermaid
    flowchart LR
      S[Sources] --> ST[Staging]
      ST --> DW[Normalized Data Warehouse<br/>mirrors source systems]
      DW --> M1[Finance Mart]
      DW --> M2[HR Mart]
      DW --> M3[Operations Mart]
    ```
  - **Pitfalls**: "A lot of joins involved which is not really ideal for column-based modern data warehouses, and you also have the potential for conflicting data marts" [03:26]; no single place with full access to everything.

- **Denormalized / Dimensional modeling (Kimball)** — Flattened, denormalized fact and dimension tables arranged in a star schema, designed by business function rather than by source. "This is where you'll see what's known as a star schema... each of these [are] flattened denormalized models" [03:51].
  - **When to use**: Analytics workloads where fewer joins, one unified source of truth, and business-function orientation are desired — Kahan calls it "probably most common" [04:24].
  - **Example**: Conceptual star shape:

    ```mermaid
    flowchart TD
      D1[Dim Customer] --- F[Fact Table]
      D2[Dim Product] --- F
      D3[Dim Date] --- F
      D4[Dim Store] --- F
    ```
  - **Pitfalls**: Some data redundancy inside the warehouse; "validity has been questioned a bit in the modern stack, determining you know is this still necessary" [04:28].

- **Data Vault** — A raw vault plus business vault built from hubs, links, and satellites, with a separate presentation layer for analytics. "These are going to be split up by what's called hubs, links and satellites. The hubs and the links are essentially holding key metadata and the satellites will hold more descriptive values" [04:42].
  - **When to use**: "Intended for environments that have a lot of different sources" [05:43] — large enterprises needing auditable, non-destructive loading of source data.
  - **Example**: Layered shape described in the video:

    ```mermaid
    flowchart LR
      S[Sources] --> ST[Staging]
      ST --> RV[Raw Vault<br/>Hubs / Links / Satellites]
      RV --> BV[Business Vault<br/>subtle transformations]
      BV --> P[Presentation Layer<br/>dimensional model]
      P --> A[Analytics]
    ```

    The raw vault is loaded "in a way that doesn't compromise any future logic, it's simply a representation of your sources" [05:00].
  - **Pitfalls**: "It is pretty complicated" [05:41]; not conducive to analytical reporting on its own — you still need a presentation layer on top.

- **One Big Table (OBT)** — Go straight from staging to very wide, denormalized marts; intermediate models are usually ephemeral. "This is one of the newer approaches... you're going to go straight to very wide denormalized models" [05:53].
  - **When to use**: Modern cloud warehouses where "storage is really cheap" and "the computational abilities of modern cloud databases are so good" [05:59]; teams that want to ship marts fast.
  - **Example**: Shape:

    ```mermaid
    flowchart LR
      S[Sources] --> ST[Staging]
      ST -.ephemeral.-> I[Intermediate<br/>not materialized]
      I --> M1[Wide Mart 1]
      I --> M2[Wide Mart 2]
      ST --> M1
      ST --> M2
    ```

    Intermediate layers exist "just to support the following mart as opposed to being reused in multiple places" [06:26].
  - **Pitfalls**: "Potential for extreme creep of computational costs if you're not careful" [06:40]; data redundancy; "you are pretty much at the mercy of the source systems at this point" [07:12] because there is little room to model in the middle.

- **Hybrid approach (OBT marts on a star-schema foundation)** — Combine wide marts for consumers with underlying dimensional structure for engineers. "You can take the wide data marts from the one big table approach but add the underlying modeling and structure of something like a star schema" [08:29].
  - **When to use**: When you want the ergonomics of OBT for end users and reverse-ETL destinations while keeping engineering-level structure. Kahan notes the mart layer is especially important now that "the modern stack has brought about a whole new concept which is reverse ETL" [08:50].
  - **Example**: Shape:

    ```mermaid
    flowchart LR
      S[Sources] --> ST[Staging]
      ST --> DIM[Dimensional Core<br/>facts + dimensions]
      DIM --> M1[Wide Mart A]
      DIM --> M2[Wide Mart B]
      M1 --> BI[BI / Reporting]
      M2 --> RE[Reverse ETL]
    ```
  - **Pitfalls**: Duplicated storage across the dimensional core and the wide marts — mitigated by cheap cloud storage [09:01].

- **Team dynamics consideration** — Modeling strategy should account for who owns which layer. "You could have your data engineers focus on the data modeling and then have analytics engineers or analysts or somebody else focus on data marts and the analytics" [09:39].
  - **When to use**: When deciding ownership boundaries between data engineering and analytics engineering so the modeling layer has a clear owner.
  - **Pitfalls**: "As opposed to just quickly getting up and running and figuring out all on the fly" [09:58] — ad hoc ownership leads to the same sprawl the model was meant to prevent.

### End-to-end example

*No end-to-end example built in this lesson.*

### Summary (this video)

| Concept | When to use |
|---|---|
| Why modeling still matters | Always — organization, optimization, and mental clarity outweigh the "storage is cheap" shortcut |
| Normalized modeling (Inmon) | Want a single source of truth mirroring source systems, with per-department marts |
| Dimensional modeling (Kimball) | Analytics-first, business-function-oriented design; star schema with fewer joins |
| Data Vault | Large enterprises with many sources needing auditable, non-destructive raw loads |
| One Big Table (OBT) | Small/fast-moving teams on cloud warehouses that can spend compute for simplicity |
| Hybrid (OBT marts + star core) | Want OBT ergonomics for BI and reverse ETL while keeping dimensional structure underneath |
| Team dynamics | Assigning modeling to data engineers and marts to analytics engineers/analysts |

---

## 2. Data Modeling Tutorial: Star Schema

*Duration: 16:34 · [Watch on YouTube](https://www.youtube.com/watch?v=gRE3E7VUzRU)*

### Intro
Kahan introduces denormalized modeling — used interchangeably with "Kimball modeling" and "star schema" — and walks through building a mini star schema in Snowflake. He frames it as foundational regardless of stack: "this component and this component regardless of your stack of how modern you want to call it this is still important and will be helpful for any team" [15:33]. The three-step flow is: identify a fact, determine dimensions, create marts [01:19].

### Core concepts

- **Star schema high-level flow** — Sources land in a staging layer / data lake, then are modeled into facts (red) and dimensions (blue) that analytics tools join together [00:36].
  - **When to use**: Whenever stakeholders need reporting/dashboards built on a stable, joinable warehouse layer rather than querying sources directly.
  - **Example**: Kahan sets up two Snowflake schemas — `warehouse` (for `fct_*` and `dim_*` tables) and `marts` (for user-facing outputs) [03:57].

- **Fact table** — "low granularity keys and numeric values" [01:39]; the foundation of the warehouse representing a business activity. "Fact tables are the foundation of the data warehouse" [02:01].
  - **When to use**: To record a measurable business event (transaction, order, beep of a scanner). Kahan: reserved for "urgent business priorities" [02:12] — not for adding everything just for the sake of it.
  - **Example**: `fct_transactions` is built by flattening JSON payloads from a raw transactions table and joining in `orders` and `customers` to capture foreign keys like `employee_id`, `customer_id`, `city_id`, `product_id` plus numeric fields like `amount_in_usd`, `cost_per_unit_in_usd`, `quantity`, `tax_in_usd`, `total_charged_in_usd`. See video [04:30–06:30] for exact syntax; the shape is roughly:
    ```sql
    create or replace table warehouse.fct_transactions as
    select
      transactions.id as transaction_id,
      transactions.payload:order_id::integer as order_id,
      transactions.payload:product_id::integer as product_id,
      orders.user_id as employee_id,
      orders.customer_id as customer_id,
      customers.city_id as city_id,
      transactions.payload:amount::numeric(18,2) as amount_in_usd,
      transactions.payload:cost_per::numeric(18,2) as cost_per_unit_in_usd,
      transactions.payload:quantity::integer as quantity,
      transactions.payload:tax::numeric(18,2) as tax_in_usd,
      transactions.payload:total_charged::numeric(18,2) as total_charged_in_usd
    from raw.tech_store.transactions
    left join raw.tech_store.orders on transactions.payload:order_id::integer = orders.id
    left join raw.tech_store.customers on orders.customer_id = customers.id;
    ```
  - **Pitfalls**: Don't store descriptions/attributes in facts — those belong in dimensions. Stay true to declared grain: "The first and most most important step is declaring the Grain" [02:27].

- **Declaring the grain** — The business definition of what one fact row represents [02:29].
  - **When to use**: Before listing foreign keys or measures — it anchors the whole fact design.
  - **Example**: Kahan has both `orders` and `transaction` sources. He picks transaction as the grain because "you can aggregate transactions up to orders" but not vice versa [03:07]. "Build at the lowest possible grain" [02:37].
  - **Pitfalls**: Higher grains lose flexibility; aggregating down is impossible.

- **Dimension table** — Wide, flat, denormalized tables holding "attributes and descriptions" [07:30] that add context to facts via foreign keys.
  - **When to use**: For text/date attributes and descriptive values users slice by (product, employee, customer, city). Numeric descriptors like price can be dimension attributes if they describe, not aggregate.
  - **Example**: Four dims built — `dim_products`, `dim_employees`, `dim_customers` (joins in employee for a main rep), `dim_cities` (flattens city + state + zip into one table). Naming convention: `dim_` prefix [08:53]. Light renaming (e.g. `concat(fname, ' ', lname) as full_name`, `nvl(terminated_at, '9999-01-01') as terminated_at`, `iff(terminated_at is null, true, false) as is_active`) is done in the dim, though in dbt this belongs in the staging layer [09:30].
  - **Pitfalls**: Avoid dimensions joining to other dimensions [11:35]. Slowly changing dimensions (e.g., employee office location changing over time) need explicit handling strategy [07:51].

- **Conformed dimensions** — Dimensions that join to multiple fact tables [11:04]. Out of scope for this video but called out (e.g., `dim_products`, `dim_cities` would likely be shared across many facts).

- **Mart** — A table or view joining facts and dimensions into a user-facing analytics model, stored in a separate `marts` schema [11:46].
  - **When to use**: To expose totals and aggregates "sliced and diced by whatever you want" [12:10] for reports/dashboards/BI tools.
  - **Example 1** — `marts.total_order_summary`: joins `fct_transactions` to every dim, pulling product name/category, customer name, city/state/zip, employee full name, plus numeric measures. Example row: `Los Angeles, CA, 90015, Michael Jordan, 1,000 USD` [13:08]. See video for exact joins.
  - **Example 2** — `marts.revenue_by_product`:
    ```sql
    create or replace table marts.revenue_by_product as
    select
      dim_products.product_name,
      dim_products.category,
      sum(fct_transactions.amount_in_usd) as total_revenue_in_usd,
      avg(fct_transactions.cost_per_unit_in_usd) as avg_cost_per_unit_in_usd,
      sum(fct_transactions.quantity) as total_units_sold,
      sum(fct_transactions.tax_in_usd) as total_tax_in_usd,
      sum(fct_transactions.total_charged_in_usd) as total_charged_in_usd
    from warehouse.fct_transactions
    left join warehouse.dim_products on fct_transactions.product_id = dim_products.product_id
    group by dim_products.product_name, dim_products.category;
    ```
  - **Pitfalls**: Marts can live in BI tools (Power BI, Tableau) instead of materialized tables — the joins are simple either way [13:40].

### End-to-end example

1. **Pick a grain** — transactions (lower than orders, so more flexible) [03:07].
2. **Create `fct_transactions`** in `warehouse` schema by flattening transaction JSON and joining `orders` + `customers` to get `employee_id`, `customer_id`, `city_id`, `product_id` foreign keys plus numeric measures [04:00–06:45].
3. **Create dim tables** in `warehouse`: `dim_products`, `dim_employees` (with `full_name`, `is_active` logic), `dim_customers` (joining employee for main rep), `dim_cities` (flattening state + zip) [08:45–11:20].
4. **Visualize the star** — fact in center, four dims as points; dims don't join to each other [11:25].
5. **Create `marts.total_order_summary`** — left-join fact to every dim; produces one wide row per transaction with all descriptive attributes and numeric measures [11:54–13:18].
6. **Create `marts.revenue_by_product`** — join fact to `dim_products` and aggregate sums/averages grouped by product name + category [13:24–14:15].

```mermaid
erDiagram
    FCT_TRANSACTIONS ||--o{ DIM_PRODUCTS : product_id
    FCT_TRANSACTIONS ||--o{ DIM_EMPLOYEES : employee_id
    FCT_TRANSACTIONS ||--o{ DIM_CUSTOMERS : customer_id
    FCT_TRANSACTIONS ||--o{ DIM_CITIES : city_id
    FCT_TRANSACTIONS {
        int transaction_id
        int order_id
        int product_id
        int employee_id
        int customer_id
        int city_id
        numeric amount_in_usd
        numeric cost_per_unit_in_usd
        int quantity
        numeric tax_in_usd
        numeric total_charged_in_usd
    }
```

### Summary (this video)
| Concept | When to use |
|---|---|
| Star schema flow | Any warehouse needing a stable reporting layer between sources and BI |
| Fact table | To capture a measurable business event as IDs + numeric measures |
| Declaring the grain | Before anything else in fact design — defines what one row means |
| Lowest possible grain | Default choice; preserves flexibility to aggregate up |
| Dimension table | To hold descriptive attributes users slice and filter by |
| Denormalized (wide) dims | When related lookups (city/state/zip) would otherwise require multi-hop joins |
| Conformed dimension | When one dim (e.g., product) describes multiple facts |
| Mart | To expose joined, aggregated, user-facing views for reports/dashboards |
| Slowly changing dimension | When dim attributes (e.g., office location) change over time — pick SCD strategy |
| Surrogate key | When source has no reliable primary key; create a warehouse-only join key |

---

## 3. Comparing 3 Types of Data Modeling

*Duration: 3:51 · [Watch on YouTube](https://www.youtube.com/watch?v=qXXNhLv986I)*

### Intro

This lesson drills deeper into three of the five modeling strategies from the previous video: normalized (Inmon), denormalized star schema (Kimball), and Data Vault. As Kahan puts it, "what I want to do today is dive a little bit deeper into three of the examples which include normalized modeling using a star schema and then datavault" [00:13]. The comparison is done through example model diagrams rather than live builds.

### Core concepts

**Normalized (Inmon)**

- Definition: "everything is broken out individually and this makes sense when you're building an application but can also be true for data modeling" [01:22].
- When to use: when copying an application-style schema into a central warehouse, preserving its source structure [01:29].
- Example from the slide: separate `Client`, `Order`, `OrderItem`, `Pharmacist`, `Patient`, `Drug`, `DrugItem`, `DrugItemPackage`, and `Manufacturer` tables, each with its own keys (`LicenceNumber`, `StartDate`, `UnitType`, `PackageType`, etc.) sprawling outward.
- Pitfall: tables are "based around the actual Source data itself... not based on the business concept" [02:32], which can make business-oriented querying harder.

**Denormalized (Star Schema / Kimball)**

- Definition: "you have your centralized fact table... that connects outwardly to all these different dimensions with descriptions" [01:46]. "Each of these are flattened tables" [01:58].
- When to use: when modeling around a business process or activity for analytics, not around source systems [02:25].
- Example from the slide — a `Sales Fact Table` with FKs (`time_key`, `product_key`, `store_key`, `customer_key`, `clerk_key`, `promotion_key`) and measures `dollars_sold`, `units_sold`, `dollars_cost`, surrounded by `Product`, `Time`, `Store`, `Customer`, `Clerk`, and `Promotion` dimensions.
- Pitfall: dimensions like a flattened `dim_order` hide joins "behind the scenes" [02:22], so source-level granularity is less directly visible.

```mermaid
graph LR
  T[Time Dim] --> F[Sales Fact]
  P[Product Dim] --> F
  S[Store Dim] --> F
  C[Customer Dim] --> F
  K[Clerk Dim] --> F
  R[Promotion Dim] --> F
```

**Data Vault**

- Definition (from slide, echoed in narration): "Hubs = unique business keys... Links = relationships and associations... Satellites = descriptive data" [02:45].
- Hubs are "The Core Business Concepts" — e.g., Customer, Product, Order [02:47]. Satellites add descriptors ("almost like dimensions in the back then Dimension world" [02:53]). Links "are linking to together these Concepts" [02:58] and can themselves carry satellites.
- When to use: "when you have a lot of auditing and historical tracking that you want to be able to do" [03:31]. The link table records "a history of the interaction... the different versions of everything" [03:26].
- Pitfall: more tables and indirection than a star schema; not optimized for simple analytic queries.

```mermaid
graph LR
  HC[Hub: Customer] --- L[Link]
  HP[Hub: Product] --- L
  HO[Hub: Order] --- L
  SC[Satellite: Customer descriptors] --- HC
  SL[Satellite: Link history] --- L
```

### End-to-end example

*No end-to-end example built in this lesson — Kahan walks through three reference diagrams (Inmon pharmacy/client schema, Kimball sales star, Data Vault hub-link-satellite) for comparison only.*

### Summary (this video)

| Concept | When to use |
|---|---|
| Normalized (Inmon) | Copying source/application schemas into the warehouse; source-faithful storage |
| Denormalized (Kimball star schema) | Analytics around a business process with flattened dimensions and a central fact table |
| Data Vault | Heavy auditing and historical tracking of changing entities and their relationships |

---

## 4. Data Architecture 101: The Modern Data Warehouse

*Duration: 5:48 · [Watch on YouTube](https://www.youtube.com/watch?v=NARrRbFKHeI)*

### Intro

Before picking tools, you need a strategy — "what's the high level approach you're going to take to move data from your sources into something that's useful for analytics" [00:09]. This lesson walks through the "stereotypical modern data warehouse approach" [00:25] end-to-end, then shows three tool stacks that implement it.

### Core concepts

The reference pipeline has five stages, left-to-right:

```mermaid
flowchart LR
    S[Sources] -->|Extract & Load<br/>batch| L[Data Lake]
    L -->|Transform| W[Data Warehouse]
    W --> M[Data Models]
    M --> A[Analytics]
```

**Sources + batch Extract & Load.** "You have a batch loading process so once an hour once a day whatever that Cadence is where you're extracting and loading all of those sources" [00:39]. *When to use:* any workload where near-real-time isn't required. *Example tools:* Airbyte, Azure Data Factory. *Pitfall:* batch cadence caps how fresh downstream analytics can be.

**Data Lake.** "The data lake is really just where you're dumping all of that raw unstructured data into a single location" [00:50]. It can be "an S3 bucket... Azure blob... or it could just be a database" [00:58] — "more of a concept" [03:33] than a specific tech, i.e. a central landing zone. *When to use:* you need a historical, schema-on-read log that "is constantly growing" [02:04]. *Example:* a dedicated schema/database for raw, or S3/Blob when you have "video files or images that you can't directly store in your warehouse" [03:22]. *Pitfall:* data here is "unformatted... straight from the source" [01:08] with no relationships.

**Data Warehouse + Transform.** "Run your data Transformations... tools like DBT Azure data Factory or just SQL scripts" [01:13] to produce "something more formatted within relationships and more data modeling structure" [01:21]. *When to use:* to build the clean, conformed layer downstream consumers share. *Pitfall:* skipping this leaves analysts querying raw lake data directly.

**Data Models.** "From your data warehouse you'll pull out different data models the term model could be a table" [01:28], "customized for certain departments or certain reporting needs" [01:34]. *When to use:* for department- or report-specific marts. *Pitfall:* conflating warehouse tables with consumer-facing models — keep them separate.

**Analytics.** BI tools (Tableau, Power BI) read from the data-model layer, not the lake.

**Modern vs. traditional — why the lake persists.** "This temporary Landing Zone gets cleared with every run" [01:51] in a traditional pipeline, "whereas with modern data a warehouse you're just loading it and keeping it in the data Lake it's just a historical log" [02:00]. The driver: "storage is pretty cheap nowadays" [02:16], so retaining raw history beats re-extracting it.

### End-to-end example

Three tool stacks that all implement the same five-stage architecture:

1. **Snowflake-centric:** Sources → **Airbyte** (batch load) → Snowflake database/schema as the **data lake** → **DBT** SQL transforms → Snowflake schema as **data warehouse** → DBT again → Snowflake schema as **data models** → **Tableau** [03:57–04:44].
2. **S3 + Snowflake:** same as above, but land raw files in **Amazon S3** first, then "use some built-in connector Tools in Snowflake to copy that into the warehouse" [04:55]; DBT + Tableau unchanged [04:44–05:00].
3. **Microsoft stack, no DBT:** Sources → **Azure Data Factory** → **Azure Blob Storage** (lake) → Azure Data Factory transforms → SQL warehouse tables → **Power BI** [05:08–05:23].

Version control, orchestration, and containers are intentionally omitted here [04:46].

### Summary (this video)

| Concept | When to use |
|---|---|
| Batch Extract & Load | Periodic ingestion (hourly/daily) when real-time isn't required |
| Data Lake | Central landing zone for raw, unformatted, historical data |
| Data Warehouse | Clean, related, modeled layer built via SQL/DBT transforms |
| Data Models | Department- or report-specific marts served to BI |
| Analytics | End-user reporting via Tableau, Power BI, etc. |
| Modern vs. traditional | Choose modern when storage is cheap and you want a growing historical log instead of a cleared landing zone |

---

## 5. Data Architecture 101: The Lambda Strategy

*Duration: 4:57 · [Watch on YouTube](https://www.youtube.com/watch?v=XCoDlRjix1M)*

### Intro
"A huge decision for any data team is how fast you want to update or refresh your data, and a common approach is just doing it on a batch schedule, but for some that's not fast enough" [00:02]. This chapter introduces "a high level strategy that combines both elements of batch scheduling as well as real-time streaming" [00:23] — the Lambda architecture.

### Core concepts

**Lambda architecture (dual-path)**
- *Definition*: "In a Lambda architecture you're breaking up some components into a batch process and others into a stream" [00:41]. "You have essentially two paths — you have data getting loaded into the data Lake through the batch process as well as the stream" [00:59].
- *When to use*: When batch-only refresh isn't fast enough and the team needs some data in near-real-time alongside traditional warehouse loads.
- *Example*: Batch path feeds a data lake (e.g., S3) then Redshift; stream path feeds the same lake and branches directly to analytics.
- *Pitfalls*: "You're doubling up on transformation logic — you need to maintain it in two different places" [01:43] and "complexity… requires different tools, different skill sets" [01:55].

```mermaid
flowchart LR
    S[Sources] --> B[Batch E&L]
    S --> K[Stream / Kafka / CDC]
    B --> DL[Data Lake]
    K --> DL
    K --> A[Analytics - real time]
    DL --> T[Transform]
    T --> W[Warehouse]
    W --> A
```

**Streaming ingestion**
- *Definition*: "A stream could mean a messaging queue like Apache Kafka, it could be change data capture on a database which is sending information for every insert, delete, update of a record" [00:47].
- *When to use*: Event-driven sources or databases where every row change should propagate immediately.
- *Example*: Kafka topic with two consumers — the data lake and the analytics platform [03:15].
- *Pitfalls*: "A stream typically is going to look like JSON data coming through" [01:29] — different data types and infrastructure overhead.

**Real-time processing layer**
- *Definition*: "There are different tools that you can use in this transformation section that allow you to process data stream information" [01:23].
- *When to use*: When the stream must be cleaned/aggregated before hitting analytics or the lake.
- *Example*: "Apache Spark… is good for both data streaming… as well as batch processing, you can write in languages like Python" [03:52]. Apache Flink is "specific to streaming processing as opposed to Spark which kind of has a handful of different use cases" [04:29].
- *Pitfalls*: "You have to manage two separate code bases" [04:42] if you split Flink (stream) and dbt (batch).

### End-to-end example
Reference design walked through at [02:58]–[04:15]:

1. **Extract & Load** — Use Fivetran to connect batch sources and "easily dump them into a data lake" [03:08].
2. **Stream** — Apache Kafka acts as "that messenger queue" [03:15] with two consumers: the lake and analytics.
3. **Land** — "Our data Lake in this scenario could be an S3 bucket, so both of these are landing it in here at different cadences" [03:24].
4. **Transform** — "Apache Spark to process and transform the data in the data Lake to an Amazon Redshift environment or directly to an Analytics tool" [03:39]. Spark handles both batch and stream for consistency.
5. **Variant** — Swap Spark for Apache Flink (streaming) plus dbt (batch warehouse transforms) [04:22]–[04:37].

### Summary (this video)
| Concept | When to use |
|---|---|
| Lambda architecture | Batch alone is too slow and some data must flow in near-real-time |
| Streaming ingestion (Kafka / CDC) | Event sources or row-level change propagation |
| Real-time processing (Spark / Flink) | Transform stream data before analytics or lake |
| Batch path (Fivetran → S3 → Redshift) | Structured warehouse loads at scheduled cadence |
| Unified engine (Spark) vs split (Flink + dbt) | Choose one codebase for simplicity, or two for specialization |

Recommendation: "Start with the batch modern Warehouse approach and then move to data streaming… only if you feel it's absolutely necessary" [02:33].

---

## 6. The Missing Piece in Many Data Pipelines

*Duration: 9:55 · [Watch on YouTube](https://www.youtube.com/watch?v=z_TrtkJKXoA)*

> "The most important step that I find often gets overlooked oddly enough is layer one and the layer one is what I call staging." [00:08]

This lesson zeroes in on the staging layer, the first hop after raw data lands. Kahan argues that skipping this layer leaves pipelines "exposed to potentially long-term issues" [00:35] that would otherwise be trivially resolved. The chapter defines what staging is, then walks through three benefits: modularity, consistency, and clarity.

```mermaid
flowchart LR
    A[Raw Source Tables] --> B[Staging Views<br/>1-to-1, lightly cleaned]
    B --> C[Warehouse]
    C --> D[Marts]
    D --> E[Reporting / Analytics]
```

### Core concepts

**Staging layer**
- *Definition:* "The first layer that cleans up those source tables before it ever gets to anywhere else in your pipeline." [00:24]
- *When to use:* Create a staging view the moment a raw source table is first needed downstream — not for every table in the raw schema.
- *Example:* Raw `nba.games` gets a `stg_nba_games` view that renames columns, casts types, and trims bad values.
- *Pitfall:* Adding joins here. Staging is strictly 1-to-1 with each source.

**One-to-one staging view**
- *Definition:* "A cleaned up version of that table… a pre-written select statement on top of that source table." [02:22]
- *When to use:* Whenever downstream code would otherwise `SELECT` directly from raw.
- *Example:* Rounding decimals, renaming to snake_case, simple `CASE` conditionals on a single column.
- *Pitfall:* Materializing as a table. Kahan prefers a view so "you don't double up on that storage unnecessarily." [03:12]

**Modularity**
- *Definition:* "Breaking things down to their most basic components so that you don't have to repeat yourself." [03:29]
- *When to use:* Any transformation reused across many downstream models.
- *Example:* A decimal-rounding rule written once in the staging view instead of 10–20 times across downstream queries.
- *Pitfall:* Hiding join-based or multi-table logic here; that belongs in the warehouse or marts layer.

**Consistency (naming convention)**
- *Definition:* Consolidating logic and naming so "everywhere it's referenced you know exactly where that logic lives." [05:35]
- *When to use:* On every staging object, from day one.
- *Example:* Kahan's DBT-inspired pattern — `stg_<source>__<table>`, e.g. `stg_gsheets__franchise_head_coaches`, `stg_nba__games` [05:58].
- *Pitfall:* Letting individual developers invent their own names; consistency collapses quickly.

**Clarity**
- *Definition:* "Having clarity with your data architecture and your data pipelines is arguably the most important thing above anything else." [07:30]
- *When to use:* As the default onboarding contract for every new source or table.
- *Example:* A reference to `stg_nba__teams` tells a reader (1) it's a view, (2) the source is NBA, (3) it's lightly cleaned — no digging required [08:01].
- *Pitfall:* Treating staging as a dumping ground for ad-hoc filters; keep it to source-scoped cleanup plus explicit exclusion of known-bad rows via a `WHERE` clause.

### End-to-end example

The lesson shows a repository layout and a representative staging model. The folder tree under `models/staging/` separates sources:

```
models/
  staging/
    gsheets/
      _gsheets_models.yml
      _gsheets_sources.yml
      stg_gsheets_franchise_actives.sql
      stg_gsheets_franchise_general_managers.sql
      stg_gsheets_franchise_head_coaches.sql
    nba/
      _nba_models.yml
      _nba_sources.yml
      stg_nba_games.sql
      stg_nba_teams.sql
```

The on-screen `stg_nba_teams.sql` [08:56] illustrates the 1-to-1 pattern — pull from the raw source, rename and cast columns, add a simple conditional, and de-duplicate to the latest record:

```sql
with

source_table as (
    select * from {{ source('nba', 'teams') }}
),

final as (

    select
        id::integer as team_id,
        name as team_name,
        logo as team_logo_url,
        case
            when name = 'Toronto Raptors'
                then 'Canada'
            else 'USA'
        end as country_name,
        row_number() over (partition by id order by _airbyte_emitted_at desc) = 1 as is_latest
    from source_table
)

select * from final where is_latest
```

Downstream warehouse models then `ref()` these staging views rather than sources — e.g. `dim_teams` is built from `stg_nba_teams`, `stg_gsheets_franchise_actives`, `stg_gsheets_franchise_general_managers`, and `stg_gsheets_franchise_head_coaches` [08:12].

### Summary (this video)

| Concept | One-line takeaway | Timestamp |
|---|---|---|
| Staging layer | First layer that cleans raw source tables before anything else | [00:24] |
| 1-to-1 view | Pre-written `SELECT` per source table, no joins | [02:18] |
| View vs. table | Views avoid double-storing data | [03:08] |
| Modularity | Change a rule once, it flows to 10–20 downstream models | [03:27] |
| Consistency | `stg_<source>__<table>` naming keeps the project predictable | [05:58] |
| Clarity | Name alone tells you object type, source, and transformation depth | [08:01] |
| Bad-data gate | Use the staging `WHERE` clause to exclude test/bad rows once | [08:56] |

---

## 7. How Would You Model This Data?

*Duration: 5:39 · [Watch on YouTube](https://www.youtube.com/watch?v=NcWBt-B_gSI)*

> "Data modeling for a lot of people it's really abstract and it can be hard to put the pieces together." [00:08]

This lesson is a community-sourced modeling exercise. A viewer asked how to handle a `fct_transactions` fact with a `dim_products` dimension when each product also has a *type* living in its own source table. Should you build a `dim_product_types` and join it to the fact? Merge it into `dim_products`? Snowflake it off the product dimension? Kahan walks through the answers he received and explains why the choice reveals a deeper split between application schemas and analytics schemas.

### The Scenario [00:32]

**Source system:**

```mermaid
erDiagram
    products ||--o{ product_types : "product_type_id"
    products {
        int product_id PK
        int product_type_id FK
        string description
    }
    product_types {
        int product_type_id PK
        string category
        string color
    }
```

**Starting analytics model:** `fct_transactions` has a `product_id` that joins cleanly to `dim_products`. The open question is where product-type attributes should live. [00:44]

### Option 1 — Separate `dim_product_type` joined to the fact [01:09]

- **Definition:** Add a second foreign key (`product_type_id`) to `fct_transactions` so the fact joins directly to both `dim_products` and `dim_product_type`.
- **When to use:** "This could be a good approach if you have a lot more context around product type. Maybe there's a lot of columns… or maybe there's a lot of values that are going to slowly change over time." [01:27]
- **Example:** A retailer whose type taxonomy has dozens of attributes (category, color, hazard class, tax code) and changes independently of the product — model it as its own SCD.
- **Pitfalls:** More joins for every query, and the fact gets wider with an extra surrogate key that most reports won't need.

### Option 2 — Flatten type into `dim_products` (recommended) [01:45]

- **Definition:** Keep a single `dim_products` and add the type attributes as columns on that dimension.
- **When to use:** Default choice when type is a handful of attributes on each product. "That way, you just have one join to the dim product table. It's a little bit wider… but ultimately then that's going to simplify your modeling." [01:55]
- **Example:** `dim_products(product_id, description, product_type, category, color)` — one join from the fact covers everything.
- **Pitfalls:** If type changes, the whole product dimension becomes the SCD — acceptable, but be aware you're tracking type history at the product grain.

```mermaid
erDiagram
    fct_transactions }o--|| dim_products : "product_id"
    fct_transactions {
        int product_id FK
        decimal amount
    }
    dim_products {
        int product_id PK
        string description
        string product_type
        string category
    }
```

### Option 3 — Snowflake (`dim_products` → `dim_product_type`) [02:36]

- **Definition:** A viewer proposed letting `dim_products` join directly to `dim_product_type`, mirroring the source.
- **When to use:** "Like most things in data, it's not illegal. You can do it." [02:52] Legitimate in a snowflake schema or an Inmon-style 3NF warehouse — but not in a star schema.
- **Pitfalls:** "You pretty much always want to just join the fact directly to a dimension and not dimension to dimensions directly… you're going to get many-to-many relationships and things are going to blow up and you're going to get a lot of duplicates." [03:19]

### The Core Insight — Application vs Analytics [03:33]

- **Application databases** are row-based and normalized: isolated tables joined on individual rows (e.g., a user lookup). "It's just a lot more efficient to do it on a row-based normalized model." [04:20]
- **Analytics databases** are column-based and aggregation-heavy: "That's typically where you start to see wider tables… especially true for most cloud modern databases that are column-based rather than row-based." [04:32]
- **Takeaway:** Don't let the source schema dictate the analytics schema. "Your role as an engineer is to consolidate all this data… creating an internal database architecture that's used specifically for analytics, not for an application." [05:01]

### End-to-end example

1. **Inspect the source.** Two tables: `products` and `product_types`, joined by `product_type_id`. [00:52]
2. **Identify the fact.** `fct_transactions` at the transaction grain, foreign-keyed to `product_id`. [00:36]
3. **List type attributes.** Count the columns and assess change frequency on `product_types`.
4. **Pick the path:**
   - Few columns, slow change → **flatten into `dim_products`** (recommended).
   - Many columns or independently changing type → **separate `dim_product_type` joined to the fact**.
   - Direct `dim_products` → `dim_product_type` join → **avoid** in a star schema.
5. **Build the star.** Fact joins directly to each dimension; no dimension-to-dimension edges.
6. **Handle SCD** on whichever dimension owns the volatile attribute.

### Summary (this video)

| Option | Shape | When to use | Main risk |
|---|---|---|---|
| Flatten type into `dim_products` | Star, one dim join | Few type attributes, default case | Wider dim; type history tracked at product grain |
| Separate `dim_product_type` on fact | Star, two dim joins | Rich or independently changing type | Extra FK on fact; more joins |
| Snowflake (`dim_products` → `dim_product_type`) | Snowflake | Inmon/3NF projects only | Dim-to-dim joins cause duplicates and many-to-many blow-ups |
| Mirror the source schema | App-style | Never, for analytics | Optimized for row lookups, not aggregation |

---

## 8. 3 Data Modeling Mistakes That Can Derail a Team

*Duration: 8:15 · [Watch on YouTube](https://www.youtube.com/watch?v=8a0P-TOkpIE)*

### Intro

No data team purposely sabotages their own work, but "there are things I've noticed over the years that people whether they mean to or not accidentally derail their own projects" [00:03]. This chapter covers "three examples of some of the most common mistakes I see made particularly when it comes to data warehousing" [00:09], so you can avoid them yourself — or, if you already recognize them in your environment, "take some steps to correct the situation before it gets too far off track" [00:19]. Kahan is candid that "these are things I personally absolutely done in my career" [07:44], so if you're caught in one, you're not alone.

```mermaid
flowchart LR
  A[Mistake 1<br/>Blending Concepts] --> B[Mistake 2<br/>Wrong Granularity]
  B --> C[Mistake 3<br/>No Clear Logic Flow]
```

### Core concept 1: Blending Concepts (facts vs. dimensions)

**Definition.** Mixing "what is considered a fact and what is a dimension" [00:40] inside the same table, so the star schema stops functioning as one.

**When it happens.** The root cause is "a lack of a clear definition of what is a fact and what is a dimension" [00:47]. Without that, "it's easier to just put things together and it seems to make sense so you just put it there and you roll with it" [00:55].

**Example.** A "fact" table that carries descriptions, names, and booleans next to metrics — leaning toward a "one big table idea" [01:56] — or a "dimension" that stores calculated numeric values.

**How to avoid.** Hold the definitions: facts contain "only... keys to Dimensions as well as numeric aggregable values" [01:22]; dimensions hold "descriptions booleans dates string values" [01:38]. If you want a flat shape for reporting, "handle that in a presentation layer... what I call the Marts layer" [02:04].

### Core concept 2: Wrong Granularity

**Definition.** Not "establishing the right granularity" [02:29] on a fact table — i.e., picking a grain that's too coarse for the business action you're modeling.

**When it happens.** When teams rush: "it becomes really tempting to want to move fast... you want to just build a fact table and move on" [04:20]. Facts are verbs — "I think of facts as verbs these are events" [02:54] — and the event's lowest meaningful unit often gets skipped.

**Example.** A `fact_orders` table, when later "somebody wants to see individual line item information on the order" [03:14]. Order line items are lower grain than orders; transactions may be lower still. At the order grain you cannot join to a product dimension or sum line-item metrics back up.

**How to avoid.** "Not to rush through your creation of fact tables" [04:18]. Rule of thumb: "if you have the option to go to a lower granularity and you can still achieve the same result I tend to recommend doing that" [04:46] — it rolls up cleanly and keeps future joins open.

```mermaid
flowchart LR
  O[fact_orders<br/>coarse] --> L[fact_order_line_items<br/>lower]
  L --> T[fact_transactions<br/>lowest]
  L -.join.-> P[dim_product]
```

### Core concept 3: Lack of a Clear Logic Flow

**Definition.** "Not having a clear flow of your transformation logic... you can't easily track from one layer to the next" [04:58].

**When it happens.** When teams "end up going in circles with a lot of nested logic or hopping around different things they're not connected" [05:16], or when "there's really no layer whatsoever it's just query straight off of some Source tables directly in the report" [05:33].

**Example.** Ambiguously named "intermediate model or a reporting model" [05:27] tables where layer naming doesn't match intent; another stored procedure or nested select bolted on because "it might seem quick in the moment" [06:10].

**How to avoid.** Adopt a left-to-right pipeline — "staging to Warehouse to Mars" [05:07]. At minimum, "create what's called a staging layer... one to one on top of your data sources" [07:02]. That single step is "a forcing function for you to think about how you're designing your project" [07:14] and exposes logic referenced in multiple places.

```mermaid
flowchart LR
  Src[(Sources)] --> Stg[Staging<br/>1:1 cleaned]
  Stg --> Wh[Warehouse<br/>facts + dims]
  Wh --> Mt[Marts<br/>presentation]
```

### End-to-end example

*No end-to-end example built in this lesson.*

### Summary (this video)

| # | Mistake | How to avoid |
|---|---------|--------------|
| 1 | Blending concepts — facts and dimensions mixed together | Hold clear definitions (facts = keys + numeric aggregables; dims = descriptions/booleans/strings) and push flattening to the Marts layer [02:04] |
| 2 | Wrong granularity — fact table built too coarse | Don't rush; prefer the lowest grain that still answers the question, so metrics roll up and more dim joins stay possible [04:46] |
| 3 | No clear logic flow — nested, hopping transformations | Adopt staging → warehouse → marts; at minimum add a 1:1 staging layer on sources as a forcing function [07:02] |

---

## 9. How to Track History in a Data Warehouse

*Duration: 13:52 · [Watch on YouTube](https://www.youtube.com/watch?v=LFoNaUVby9Q)*

### Intro

Have you ever had a stakeholder ask to see historical changes to some data over time, only to realize you don't actually have a good way to show that? Fortunately this is a known problem, and the solution lives in your dimension tables. As Kahan opens the video at [00:01], "this is a known problem that can be solved by creating what's known as a slowly changing Dimension table in your data model." This chapter walks through the two most common SCD implementations, the metadata columns that make them usable, and how to extend the same pattern to handle deletes.

### Why Dimensions Change (and Facts Don't)

Before picking a type, it helps to remember why this problem only applies to dimensions. Kahan frames it at [00:43]: "a fact is something that happened and typically it only happens one time... you're not going to have changes to a fact." A purchase transaction is stamped and done. But the customer attached to that purchase is a different story — at [01:09] he gives the canonical example: "what happens if the customer was once in one state but then moves their address to a completely different location, or maybe there was a merger and now the name of the company is completely different — how do you handle that?"

The join itself doesn't break — you still have the customer ID — but the question becomes what values you want to see when you join. Current only? Or what the value was at the time the fact occurred? That choice is what separates SCD types.

### The Batch Scenarios

In a typical load, Kahan identifies four things a batch of source records can be relative to the current dimension ([02:21]):

```mermaid
flowchart LR
  B[Incoming Batch] --> E[Existing & unchanged]
  B --> N[New inserts]
  B --> U[Updated records]
  B --> D[Deleted in source]
```

SCD strategy is mostly about how you handle the update case (and the delete case, which we treat separately at the end).

### Core Concepts: SCD Types

#### SCD Type 1 — Overwrite

In a Type 1 SCD you simply replace the old value with the new one. From [04:38]: "in a type one slowly changing Dimension you were simply just overwriting the value with whatever the current one is." If record 3 used to be GREEN and is now PURPLE, you update the row and GREEN is gone.

Kahan is candid about this being viable — at [04:49] he notes "in the first company I worked at this is the approach we took... generally speaking it worked pretty well, I mean there was no major issues and it got the job done." The trade-off is that you lose all history.

| Before batch | Type 1 after batch |
|---|---|
| `1, BLUE, 2024-01-01` | `1, BLUE, 2024-01-01` |
| `2, RED, 2024-01-01` | `2, RED, 2024-01-01` |
| `3, GREEN, 2024-01-01` | `3, PURPLE, 2024-01-01` |

#### SCD Type 2 — Keep Both (Track History)

A Type 2 keeps both rows. The old row stays, a new row is appended. From [05:14]: "this is where you're going to keep both records — you're going to track your history of changes."

| Before batch | Type 2 after batch |
|---|---|
| `1, BLUE, 2024-01-01` | `1, BLUE, 2024-01-01` |
| `2, RED, 2024-01-01` | `2, RED, 2024-01-01` |
| `3, GREEN, 2024-01-01` | `3, GREEN, 2024-01-01` |
|  | `3, PURPLE, 2024-01-01` |

This immediately introduces a new problem. At [05:34] Kahan points it out: "it's now going to connect on two different IDs — three is showing up twice... you're going to get duplicates, your stakeholders are going to be like 'hey everything's off here.'" You need extra columns to tell the rows apart at join time.

#### Active Flags and Effective Dates

The fix is a set of metadata columns — Kahan prefixes them `dw_` in practice to signal they're warehouse-internal, not source-derived. From [06:07]: "these are going to be metadata type columns... stuff that we're generating internally."

| Column | Purpose |
|---|---|
| `ACTIVE_FROM` | When this version became current (often the batch timestamp) |
| `ACTIVE_TO` | When it stopped being current — either `NULL` or an arbitrary far-future sentinel. Kahan's convention: `9999-12-31` |
| `IS_ACTIVE` | Boolean — "is this the latest record" ([07:00]) |

With these in place, the dimension after the PURPLE change looks like this:

| ID | COLOR  | CREATE_DATE | ACTIVE_FROM | ACTIVE_TO   | IS_ACTIVE |
|----|--------|-------------|-------------|-------------|-----------|
| 1  | BLUE   | 2024-01-01  | 2024-01-01  | 9999-12-31  | TRUE      |
| 2  | RED    | 2024-01-01  | 2024-01-01  | 9999-12-31  | TRUE      |
| 3  | GREEN  | 2024-01-01  | 2024-01-01  | 2024-03-14  | FALSE     |
| 3  | PURPLE | 2024-01-01  | 2024-03-15  | 9999-12-31  | TRUE      |

The old GREEN row is closed out (`IS_ACTIVE = FALSE`, `ACTIVE_TO = 2024-03-14`) and the new PURPLE row opens with `ACTIVE_FROM = 2024-03-15`. At [07:32] Kahan acknowledges this "is going to involve some Dynamic SQL to be able to identify the latest record and look back at what the latest `active_to` was so you can populate it... at the end of the day it's really just different updates and inserts."

The join in the mart layer now looks like this:

```sql
JOIN dim_table
  on id = id
  and is_active = True

select *
from dim_table
where active_from > [date]
  and active_to < [date]
```

Joining on `IS_ACTIVE = TRUE` dedupes to the current version; querying on the `ACTIVE_FROM` / `ACTIVE_TO` window lets you reconstruct what the value was at any point in time.

#### Surrogate Keys

With two rows sharing `ID = 3`, the natural key can no longer uniquely identify a row. Kahan's fix at [09:43] is a surrogate key: "a surrogate key is really just an internal key that you create within your data warehouse... it's not tied to any application or anything like that, but it's helpful for joins, for data quality, and for generating unique values for each record."

His recommended approach is a hash function: "a lot of times this is done through a hashing function — so for example MD5... you might say we want to look at every single column, hash all those together, and it's going to give you a key, and that way if anything changes it's going to generate a different hash value" ([10:18]).

| SURROGATE_KEY         | ID | COLOR  | ACTIVE_FROM | ACTIVE_TO  | IS_ACTIVE |
|-----------------------|----|--------|-------------|------------|-----------|
| `d41d8cd98f00...`     | 1  | BLUE   | 2024-01-01  | 9999-12-31 | TRUE      |
| `098f6bcd4621...`     | 2  | RED    | 2024-01-01  | 9999-12-31 | TRUE      |
| `e4d909c290d0...`     | 3  | GREEN  | 2024-01-01  | 2024-03-14 | FALSE     |
| `b1946ac92492...`     | 3  | PURPLE | 2024-03-15  | 9999-12-31 | TRUE      |

The fact table then stamps the surrogate key (not the natural ID) as its dimension foreign key. At [10:58]: "once you do that join you can store the surrogate key in your fact table and then easily be able to join back to one record every single time." Kahan's recommendation at [11:02] is firm: "surrogate keys are really important — I would add them in every dimension table whether you do it type one, type two, or not. I just think it's a good practice to have."

### Handling Deletes

Updates are only half the story. What about records that disappear from the source? Under pure Type 1, you'd just delete the row — "and there's no way to really get back to it, obviously that's not ideal" ([11:45]). For Type 2, Kahan recommends two more columns ([12:00]):

- `DELETED_AT` — the timestamp when the source stopped containing the record
- `IS_DELETED` — a Boolean flag

Say record 2 (RED) gets deleted in the next batch. The dimension now looks like:

| ID | COLOR  | ACTIVE_FROM | ACTIVE_TO  | IS_ACTIVE | DELETED_AT  | IS_DELETED |
|----|--------|-------------|------------|-----------|-------------|------------|
| 1  | BLUE   | 2024-01-01  | 9999-12-31 | TRUE      | NULL        | FALSE      |
| 2  | RED    | 2024-01-01  | 9999-12-31 | TRUE      | 2024-05-28  | TRUE       |
| 3  | GREEN  | 2024-01-01  | 2024-03-14 | FALSE     | NULL        | FALSE      |
| 3  | PURPLE | 2024-03-15  | 9999-12-31 | TRUE      | NULL        | FALSE      |

Notice `IS_ACTIVE` stays `TRUE` on the deleted RED row. Kahan's rationale at [12:36]: "what I like to do is keep the idea of active to whatever is the most recent record, so in this case even though it's deleted it's still the most recent active version of this data... we can still clearly see that it is a deleted record by this flag over here." Active means "latest version"; deleted is a separate axis.

The join in the mart layer now has one more condition:

```sql
JOIN dim_table
  on id = id
  and is_active = True
  and is_deleted = False

select *
from dim_table
where is_active = True
  and is_deleted = False
```

And flipping the filter gives you deleted-only views: `where is_deleted = True` pulls the tombstones quickly ([13:22]).

If you'd rather not maintain separate delete flags, Kahan notes the simpler alternative at [13:28]: "you could also just mark active as false and just leave it at that — you wouldn't be able to clearly know that it's a delete and not just an update, but that would simplify some of these things."

### End-to-End: Position Dimension State Evolution

Putting it all together, here's how the Position dimension evolves across three batches, using Type 2 + surrogate keys + delete flags.

**Batch 1 — initial load (2024-01-01):** three brand new products.

| SURROGATE_KEY     | ID | COLOR | CREATE_DATE | ACTIVE_FROM | ACTIVE_TO  | IS_ACTIVE | DELETED_AT | IS_DELETED |
|-------------------|----|-------|-------------|-------------|------------|-----------|------------|------------|
| `d41d8cd98f00...` | 1  | BLUE  | 2024-01-01  | 2024-01-01  | 9999-12-31 | TRUE      | NULL       | FALSE      |
| `098f6bcd4621...` | 2  | RED   | 2024-01-01  | 2024-01-01  | 9999-12-31 | TRUE      | NULL       | FALSE      |
| `e4d909c290d0...` | 3  | GREEN | 2024-01-01  | 2024-01-01  | 9999-12-31 | TRUE      | NULL       | FALSE      |

**Batch 2 — update on 2024-03-15:** record 3 changes GREEN → PURPLE. Close out GREEN, insert PURPLE with a new surrogate key.

| SURROGATE_KEY     | ID | COLOR  | CREATE_DATE | ACTIVE_FROM | ACTIVE_TO  | IS_ACTIVE | DELETED_AT | IS_DELETED |
|-------------------|----|--------|-------------|-------------|------------|-----------|------------|------------|
| `d41d8cd98f00...` | 1  | BLUE   | 2024-01-01  | 2024-01-01  | 9999-12-31 | TRUE      | NULL       | FALSE      |
| `098f6bcd4621...` | 2  | RED    | 2024-01-01  | 2024-01-01  | 9999-12-31 | TRUE      | NULL       | FALSE      |
| `e4d909c290d0...` | 3  | GREEN  | 2024-01-01  | 2024-01-01  | 2024-03-14 | FALSE     | NULL       | FALSE      |
| `b1946ac92492...` | 3  | PURPLE | 2024-01-01  | 2024-03-15  | 9999-12-31 | TRUE      | NULL       | FALSE      |

**Batch 3 — delete on 2024-05-28:** record 2 (RED) disappears from the source. Flip `IS_DELETED = TRUE`, stamp `DELETED_AT`, leave `IS_ACTIVE = TRUE`.

| SURROGATE_KEY     | ID | COLOR  | CREATE_DATE | ACTIVE_FROM | ACTIVE_TO  | IS_ACTIVE | DELETED_AT | IS_DELETED |
|-------------------|----|--------|-------------|-------------|------------|-----------|------------|------------|
| `d41d8cd98f00...` | 1  | BLUE   | 2024-01-01  | 2024-01-01  | 9999-12-31 | TRUE      | NULL       | FALSE      |
| `098f6bcd4621...` | 2  | RED    | 2024-01-01  | 2024-01-01  | 9999-12-31 | TRUE      | 2024-05-28 | TRUE       |
| `e4d909c290d0...` | 3  | GREEN  | 2024-01-01  | 2024-01-01  | 2024-03-14 | FALSE     | NULL       | FALSE      |
| `b1946ac92492...` | 3  | PURPLE | 2024-01-01  | 2024-03-15  | 9999-12-31 | TRUE      | NULL       | FALSE      |

The dimension now answers every historical question you're likely to get: current state (filter on `IS_ACTIVE AND NOT IS_DELETED`), state-at-a-point-in-time (filter on the `ACTIVE_FROM`/`ACTIVE_TO` window), deleted-only audit (filter on `IS_DELETED`), and fact joins that always hit exactly one row (join on the surrogate key).

### Summary (this video)

| Concept | What it does | When to use it |
|---|---|---|
| **SCD Type 1** | Overwrite in place | History doesn't matter; current value is all stakeholders need |
| **SCD Type 2** | Insert new row, keep old | History matters; point-in-time analysis required |
| **`ACTIVE_FROM` / `ACTIVE_TO`** | Effective-date window per row | Any Type 2 — powers point-in-time queries |
| **`IS_ACTIVE` flag** | Boolean "is this the latest" | Any Type 2 — simplifies the common "current value" join |
| **Surrogate key (hash)** | Unique per row, even when natural ID repeats | Kahan recommends everywhere, Type 1 or Type 2 — "if you do it once you should do it everywhere just for consistency" [11:09] |
| **`IS_DELETED` + `DELETED_AT`** | Tracks source deletes without losing the row | When you need to distinguish "updated" from "no longer exists" |

Kahan's closing thought at [13:42]: "those are the common approaches that you have at your disposal — surrogate keys, flags, deletes — it gives you more control over your data and the slowly changing aspects of it."

---

## 10. dbt vs Stored Procedures

*Duration: 10:27 · [Watch on YouTube](https://www.youtube.com/watch?v=QwY5PpDP0iI)*

### Intro

"When it comes to data transformation one of the most common tools nowadays is DBT, but one of the arguments against using these codebase tools is that you could instead just write store procedures or ad hoc queries directly in the database" [00:01]. "While technically this is possible, to me that misses some of the biggest benefits of using these tools in the first place" [00:11]. This chapter compares the two approaches along three axes called out on the slides: **Core Functionality** [00:32], **Maintainability** [04:36], and **Governance & Quality** [07:40].

### Core concepts

**Stored procedures** — "They're saved, they're stored procedures of code, so you can write scripts to do things like insert data, create tables, update tables, delete records... in a stored and repeatable fashion" [00:42]. They can be nested — "one store procedure might call another store procedure within it" [01:14] — and triggered by "a built-in SQL agent job... or you can use any other tool, maybe from Microsoft it's SSIS, or maybe use Informatica, or you just use Airflow" [01:22]. Crucially, "they function within the database" [01:55].

**dbt (code-based transformation)** — "A separate code-based project that lives outside of the database... often times it's version controlled through a platform like GitHub or GitLab" [01:50]. "While a store procedure has code in the database... tools like DBT in my mind function more like really advanced compilers" [02:12]. "DBT itself isn't in the database, it's using a connection to go to your database and then run the code that you're telling it to" [02:33].

### Axes of comparison

**Modularity & templating** — dbt is "extremely dynamic and modular... you can set a configuration in one place and it's going to apply to a bunch of stuff all at once" [02:38]. "It comes built in with what's called Jinja, which is a templating functionality" [03:01]. "The comparison in a typical database might be a user defined function, but with Jinja there's a lot more than just function type code — it's more of compiling things" [03:20]. "With DBT you're compiling code first before it runs" [03:33].

**Execution flexibility** — "DBT ultimately is a Python project and you execute it through the command line, so you can run it as a bash command really anywhere" [03:43]. "You don't have to have the full database set up to run the code" [03:54].

**Version control & maintainability** — With stored procs, "you're building it and executing everything directly in the database... it makes version controlling and tracking changes historically a little bit difficult" [05:11]. "A lot of times the only way teams will track what changed in the code is by keeping a log manually at the top of the procedure" [05:34]. "DBT is designed... with this idea of version control in mind" [06:22]. "You're able to do things like create branches in a version control platform, test it locally, create different environments, having specific processes for how you move your code along with pull requests" [06:36].

**Project structure** — "With dbt your project is split between SQL files... as well as YAML files which focus mostly on the configurations and structure and metadata of the project" [06:55]. "You can add other things to the project like linters, automated code checks" [07:18].

**Governance, testing & documentation** — "Store procedures, because they are specifically in the database and they are one-off objects... if you want to do testing you typically have to do that manually or create some other separate procedure or function" [07:47]. "Some of the more modern cloud databases do not enforce some of these constraints" [08:20]. "DBT... allows you to build your documentation within the project... but it also takes that information and lets you spin it up into a pre-built website" [08:54]. "It also has testing built in — with just a few lines you can add checks for uniqueness, not null, relationships, accepted values, or create your own custom tests" [09:12].

**Caveat** — "Tools like DBT, while they're really great, it's not going to solve all of your problems just by using it alone. If you have poor logic or poor naming conventions or no organization and are sloppy with things, it's not going to help you with that — in fact it's probably just going to get more messy" [09:39].

### End-to-end example

*No end-to-end example built in this lesson.*

### Summary (this video)

| Aspect | Stored Procedures | dbt |
|---|---|---|
| Where it lives | Inside the database | Separate code-based project outside the DB |
| Execution model | Runs natively in the DB engine | Compiles code (Jinja) then sends SQL to the DB |
| Language surface | SQL + DB-specific procedural dialect | SQL + Jinja templating + YAML config; Python CLI |
| Triggering | SQL agent job, SSIS, Informatica, Airflow | Bash/CLI — "run it as a bash command really anywhere" |
| Modularity | Nested procs; UDFs for reuse | Centralized configs apply broadly; macros via Jinja |
| Version control | "Directly saved to the database"; manual comment log | Git/GitHub/GitLab native; branches, PRs, diffs |
| Environments | Typically production-coupled | Branches + local envs for dev/test/prod separation |
| Testing | Manual; separate procs; DB constraints (not always enforced on cloud DBs) | Built-in tests: uniqueness, not null, relationships, accepted values, custom |
| Documentation | Inline comments or external wiki | Built into project; "spin it up into a pre-built website" |
| Code quality tooling | Individual discipline | Linters, automated code checks, PR reviews |
| Best fit | Simple, DB-centric pipelines | Team-scale, maintainable, governed transformation workflows |

---

## 11. What is an "Analytics" Database?

*Duration: 6:57 · [Watch on YouTube](https://www.youtube.com/watch?v=fWVPXu_DrpI)*

### Intro
Many companies' primary data comes from "an in-house application" [00:01], and data teams typically work against an internal database. But Kahan warns: "when it comes to analytics, that doesn't always mean you should be using that same database to store your data warehouse" [00:18]. This video walks through "the differences between an application database and an analytics database and some of the trade-offs between them" so you can pick the right fit for analytics workloads.

### Application Databases (OLTP, Row-Based)
An application database is "a traditional transactional row-based database" [00:39]. Examples: "Postgress SQL, MySQL, they are those OOLTP databases." They're "great for quick reads, quick writes, small transactions, updating records" [00:48], purpose-built "to power an application of some sort" — web or desktop.

Schema-wise, they contain "many different tables for very specific things" [01:18] — e.g., "an orders table and then also an order type table, maybe a product table and then a product type table." They're intended for "a high volume of small quick transactions for inserting, deleting, updating individual records" [01:29] — operating "more on a row based level."

### Analytics Databases (OLAP, Columnar, Cloud)
The analytics version is framed as "these cloud-based, columnbased databases" [01:39]. Column-based refers to "the design of how the data is stored" [01:49]. Row-based means "the data is stored and read in individual rows," reading "every individual row" — fine when "you're not doing a lot at once."

Columnar, by contrast, "is able to read a really large volume of data by just looking at specific columns. It can compress it, figure out what the unique values are, and parse through it really quickly for aggregation purposes" [02:06]. But it is "not really well suited for individual quick small transactions to many different tables with a lot of different joins" [02:20].

### Products Mentioned & Crossing the Line
"You technically could use them for the other purpose. It's not illegal" [02:32]. For example, "you could set up an application database using Snowflake or using BigQuery if you really wanted to, but I wouldn't recommend it for those reasons. It's not designed with that in mind" [02:38].

And the reverse: "you can use MySQL, Postgress, SQL Server for analytics purposes. And a lot of companies do" [02:46]. "Depending on the size of your data, that second example of using let's say Postgress or SQL Server for analytics is absolutely doable" [02:52]. Summary: analytics DBs are "really good at storing, reading, and aggregating over really large amounts of data rather than individual one-off transactional type of things" [02:59].

### Why Not Share One Database for Both?
Reason one — **performance**. If you share the same server and database, "you have the same database engine not only serving up the website or the application… but it's also going to have to manage the load of the queries coming in for analytics" [03:58]. With reporting tools and developers pulling from it, "you have a really good chance of creating a bottleneck" [04:19], and "the application could come off be running really really slow" while a user is trying to read the same data.

Reason two — **schema**. People ask, "Why do I need to create a dim products table? Why do I need to remodel this?" [04:39]. For analytics, "having a lot of individual tables… that are highly normalized, can become an issue for performance" [05:02], especially on columnar engines where "strictly matching the schema design" forces "a ton of different smaller tables" and "a lot of joints."

### Modeling Control & Scale
Staying glued to the source schema means "you're really up to the mercy of the application itself to run your analytics" [05:32]. Building a separate model "that maybe flattens things out, pre-agregates things, pre-joins things" puts you "in control of that modeling so you can be a little more flexible and not be totally thrown off if something changes in the source system" [05:38].

The most important argument, per Kahan: if you're investing in a data architecture, "you probably aren't going to just have this one application" [05:49]. You'll pull from "a variety of other systems," so "the amount of data is going to scale" [06:01], reinforcing the case for "a more columner, larger data focused database, typically a cloud-based version."

### End-to-end example
*No end-to-end example built in this lesson.*

### Summary (this video)

| Dimension | Application DB (OLTP) | Analytics DB (OLAP) |
|---|---|---|
| Examples cited | Postgres, MySQL, SQL Server | Snowflake, BigQuery (cloud, columnar) |
| Storage design | Row-based | Column-based |
| Workload fit | "Quick reads, quick writes, small transactions, updating records" | "Large volume of data… for aggregation purposes" |
| Schema | Many normalized tables (orders, order_type, product, product_type) | Flattened, pre-joined, pre-aggregated models (e.g., `dim_products`) |
| Typical users | App users, form submissions, individual record lookups | Reporting tools, analysts, developers |
| Scaling concern | Bottlenecks if analytics share the server | Designed to scale with many sources |
| Cross-use | "Not illegal" but not recommended | Possible at small scale, but not optimized |

Closing takeaway: pick the database whose design matches the workload — transactional schema + row storage for applications, flattened models + columnar storage for analytics — and keep them separated, ideally off the same server as the app [06:24].

---

## 12. Creating a Data Model w/ dbt: Dimensions

*Duration: 14:06 · [Watch on YouTube](https://www.youtube.com/watch?v=p-j-dcmOOqs)*

### Intro

Kahan opens the warehouse-building arc of the course by acknowledging that "a big challenge for a lot of data teams continues to be successfully creating a clear data model" [00:01]. While dbt makes writing the code easier than ever, "the design component still is always going to require your own strategic thinking" [00:05]. When you pair dbt with a clear strategy, though, "it can be a recipe for really great long-term success on the data modeling front" [00:18].

Over the next few videos he walks through a "pre-recorded training where I walk through the steps to create your own what I call warehouse layer in your project through DBT and deploying it into a database" [00:30]. This first installment covers dimension tables; the next two will tackle the fact table and baseline tests.

### Core concepts

**Revisiting the plan.** Before writing any SQL, Kahan opens a `plan.txt` file he keeps in the repo and walks through the star schema he laid out earlier: a central fact surrounded by dimensions, the list of expected metrics, and the keys that will join the fact to each dimension [01:38]. He "encourage[s] you to do something similar for this as you're going through and planning just to help keep you guided" [01:29].

**Surrogate keys (SKs).** The joins in the plan are marked `SK`. "Surrogate key is an internal key that we create during our development and it doesn't exist in the real world, but it's for us to better manage our internal architecture. It's a very good practice and I'll show you how to add it" [02:06].

**Staging vs. warehouse layers.** The staging layer (built in earlier chapters) cleans and standardizes raw data. The warehouse layer consumes staging models and reshapes them into dimensions and facts. Kahan mirrors the staging folder layout here: "we're going to have our dims and our facts. And within each of them, we're going to have our schema here" [03:34] — a YAML schema file alongside the SQL models.

**`ref()` and the staging → warehouse chain.** Warehouse models don't read raw sources directly. Instead, each one selects from staging models via `{{ ref('stg_...') }}`. Two benefits:

- Readability — "this is a nice way to understand where the data is coming from strictly by looking at the name. We can very quickly see that this is a staging model" [04:32].
- Portability — using the ref "is going to allow it to compile through those different environments and use all the functionality of dbt" [04:59] rather than hardcoding a table name.

**Dimension table structure.** Kahan advocates a consistent template for every dim model, split into commented sections:

1. **Surrogate key** — "the primary unique value for that table for a given record" [05:13]. It is a hash of one or more natural-key columns and is what the fact table will join against.
2. **Descriptive values** — the actual dimension payload: descriptions, booleans, names, flags. "That's what a dimension is for" [05:36].
3. **DW (data warehouse) values** — metadata columns like `active`, `deleted_at`, `updated_at`. "This is more for if you're doing the slowly changing dimension and you want to keep track of when things were updated, when they were inactivated or deleted" [05:51]. In this project they are left null but the section is still carved out "for structure" [06:18].

**CTE-style organization.** Each model starts with a block of CTEs that wrap `select * from {{ ref('stg_...') }}` — "this can be seen as similar to importing modules if you're doing stuff on Python" [04:12]. The final `select` then references those CTE aliases instead of the long ref call, "just keep[ing] things cleaner while also quickly understanding what's being included" [04:26].

**Materialization.** Staging is materialized as views; the warehouse is different: "we want these deployed as tables because these are our warehouse tables. We don't want them to be views" [09:49]. Materialization is set project-wide in `dbt_project.yml`.

**`dbt_utils` package.** Two macros from the `dbt_utils` package carry the chapter: `generate_surrogate_key` (hashes a list of columns into a deterministic SK) and `date_spine` (generates one row per date across a range, for the calendar dimension). "DBT provides public packages for anybody to use... so you can bring them into your project to simplify things to avoid reinventing the wheel" [07:16]. You browse them on `hub.getdbt.com` [07:25].

### End-to-end example: building the three dimensions

Target schema: `dim_teams`, `dim_games`, `dim_calendar_dates`. The fact table is deferred to the next chapter.

**1. Pull and branch.** From `main`, Kahan runs `git pull` then cuts a feature branch:

```bash
git branch add-warehouse
git checkout add-warehouse
```

[02:41]

**2. Create the warehouse folder structure.** Under `models/`, alongside the existing `staging/` directory, add a `warehouse/` directory and inside it two subfolders — `dimensions/` and `facts/` — mirroring the staging layout. "With dbt it's totally fine to keep drilling in further if you need to. So this helps us stay organized" [03:19].

**3. Create `dim_teams.sql`.** Under `models/warehouse/dimensions/`, add `dim_teams.sql`. `dim_teams` is picked first "because this one has a little bit more going on in it" [03:55] — it joins four staging models: the team list plus franchise actives, GMs, and head coaches.

```sql
with teams as (
    select * from {{ ref('stg_nba__teams') }}
),

franchises as (
    select * from {{ ref('stg_gsheets__franchise_actives') }}
),

general_managers as (
    select * from {{ ref('stg_gsheets__franchise_general_managers') }}
),

head_coaches as (
    select * from {{ ref('stg_gsheets__franchise_head_coaches') }}
),

dim_teams as (

    select
        -- Surrogate Key
        {{ dbt_utils.generate_surrogate_key([
            'teams.team_id',
            'general_managers.general_manager_id',
            'head_coaches.head_coach_id'
        ]) }} as team_sk,

        -- Descriptive Values
        teams.team_id,
        teams.team_name,
        franchises.franchise_name,
        general_managers.general_manager_name,
        head_coaches.head_coach_name,
        -- ... other descriptive columns

        -- DW Values
        null as active,
        null as deleted_at,
        null as updated_at

    from teams
    left join franchises        on teams.team_id = franchises.team_id
    left join general_managers  on teams.team_id = general_managers.team_id
    left join head_coaches      on teams.team_id = head_coaches.team_id

)

select * from dim_teams
```

*Exact syntax — refer to video.*

The surrogate key is deliberately a combination of IDs that should be unique per record: "for example the coach ID or the GM ID may change over time. So if it does, it'll get a different SK" [06:27].

**4. Hit the missing-package error.** Compiling the project fails: "here we can see `dbt_utils is undefined`. It's calling a macro that does not exist. Check for typos or install package dependencies" [07:03].

**5. Add `packages.yml` at the project root.** Browse to `hub.getdbt.com`, find `dbt_utils` by dbt Labs, and copy the install snippet:

```yaml
packages:
  - package: dbt-labs/dbt_utils
    version: [">=1.0.0", "<2.0.0"]
```

*Exact syntax — refer to video.*

"What this is saying is here's a package that we want to import into our project and here's the version" [08:33].

**6. Install the package.**

```bash
dbt deps
```

"There's one more command we have to run to essentially trigger the import and that is `dbt deps`" [08:42]. This populates the `dbt_packages/` directory.

**7. Compile to verify.** `dbt compile` now succeeds. The compiled output resolves `ref()` calls into fully qualified table names and expands `generate_surrogate_key` into the underlying SQL: "it's concatenating all the different columns for it. It's making sure they're all formatted as strings. It's doing a lot of stuff behind the scenes to make sure it works properly" [09:37].

**8. Change the warehouse materialization to `table` in `dbt_project.yml`.**

```yaml
models:
  ssp_analytics:
    staging:
      +materialized: view
      +schema: staging
    warehouse:
      +materialized: table
      +schema: warehouse
```

*Exact syntax — refer to video.*

"Instead of staging, we want it to go to everything in warehouse... we don't want it as a view. We want it as a table" [10:07].

**9. Run `dim_teams` and verify in the database.**

```bash
dbt run -s dim_teams
```

[10:48]

"We can see it created a table this time, not a view. And there were 32 rows" [10:59].

**10. Create `dim_games.sql`.** Same template, driven by a single staging model (`stg_nba__games`). Add section comments for booleans, dates, descriptive values, and keys — "I have a separate section for dates. I didn't have that for teams because we didn't have that columns" [11:54].

```bash
dbt run -s dim_games
```

**11. Create `dim_calendar_dates.sql` using `dbt_utils.date_spine`.** The calendar dim doesn't come from a staging table — it's generated. `date_spine` creates "an entire table full of records of each individual date for a given time period" [08:01]:

```sql
with calendar_dates as (

    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2000-01-01' as date)",
        end_date="cast('2030-01-01' as date)"
    ) }}

),

dim_calendar_dates as (

    select
        {{ dbt_utils.generate_surrogate_key(['date_day']) }} as date_sk,
        date_day                                              as calendar_date,
        extract(year  from date_day)                          as year_number,
        extract(month from date_day)                          as month_number,
        extract(day   from date_day)                          as day_of_month_number,
        extract(dow   from date_day)                          as day_of_week_number,
        extract(doy   from date_day)                          as day_of_year_number,
        extract(quarter from date_day)                        as quarter_number,
        to_char(date_day, 'Mon')                              as short_month_name,
        concat(to_char(date_day, 'Mon'), ' ',
               extract(year from date_day))                   as short_month_year
        -- ... any other custom date formats your team wants

    from calendar_dates

)

select * from dim_calendar_dates
```

*Exact syntax — refer to video.*

Rationale: "we don't have to reinvent the wheel every time we want to get a new part of a date. We can set it once and just grab from it" [12:44].

```bash
dbt run -s dim_calendar_dates
```

**12. Commit in logical chunks.** Kahan splits the work into three commits: one for `packages.yml`, one for the `dbt_project.yml` change, one for the three new dim models. "The reason I'm breaking this up is again so we have that log of commits" [13:45].

### Summary (this video)

| Concept | Purpose | How it shows up in dbt |
| --- | --- | --- |
| Warehouse layer | Reshape staging data into star-schema tables | New `models/warehouse/` directory with `dimensions/` and `facts/` subfolders |
| Staging CTEs | Pull each source staging model into the top of a warehouse query for readability | `with <alias> as (select * from {{ ref('stg_...') }})` blocks |
| `ref()` | Wire models together across environments without hardcoding | `{{ ref('stg_nba__teams') }}` instead of `dev_user.stg_nba__teams` |
| Dimension template | Keep every dim consistent and self-documenting | Sections: surrogate key, descriptive values, DW values |
| Surrogate key | Internal unique ID per dimension record, used for joins to the fact | `{{ dbt_utils.generate_surrogate_key([...]) }}` |
| `packages.yml` + `dbt deps` | Install external dbt packages | Declare `dbt_utils` in `packages.yml`, run `dbt deps` |
| Materialization override | Warehouse should persist as tables, not views | `+materialized: table` under the `warehouse:` key in `dbt_project.yml` |
| Custom schema | Route warehouse models to a `warehouse` schema in prod | `+schema: warehouse` paired with the `generate_schema_name` macro |
| `dbt_utils.date_spine` | Generate a calendar dimension without a source table | Wrap inside a CTE and extend with derived date columns |
| Targeted runs | Build only the model you're iterating on | `dbt run -s dim_teams` |
| Commit hygiene | Keep history reviewable | Three separate commits: packages, config, models |

---

## 13. Creating a Data Model w/ dbt: Facts

*Duration: 8:40 · [Watch on YouTube](https://www.youtube.com/watch?v=SGMnsP7M3Tc)*

### Intro

In Chapter 12 we built the dimension side of the warehouse layer — `dim_games`, `dim_teams`, `dim_calendar_dates` — each with a surrogate key generated by `dbt_utils.generate_surrogate_key`. This chapter bolts the fact table on top so the star schema becomes usable.

> "Now that we have our dimensions set, let's look at how to bring it all together into a fact table and create that full star schema." [00:27]

The worked example continues to be the NBA games project, and the fact table being built is `fct_games_played`.

### Core concepts

**A fact table is grain + measures + dimension keys.** "Unlike the dimension, in the fact we are focused just on really the numeric values and the keys — what happened, what were the actual metrics that occurred in that action, and then you just link to the different dimensions to get context" [01:04].

**Pull measures from staging, not from dims.** "You're still mainly pulling from staging models to get new data… You don't really want to pull from a dimension to get certain values because you want to derive it based on what it is today. The only reason we're bringing in dimensions is so that we can get the associated surrogate key so we can figure out the joins" [01:21]. That rule keeps the fact grain anchored to the raw event and keeps dims strictly contextual.

**Fact surrogate key is technically optional.** "Technically, you don't really need this for a fact table because by default, assuming you're modeling and thinking about this correctly, it should always be unique. You should never have duplicates here… But I still like to do it anyway just to keep my warehouse looking consistent" [02:01]. Kahan still calls `dbt_utils.generate_surrogate_key` on the fact's natural-key columns to produce a `fact_games_played_sk`.

**Three column buckets.** The model is laid out in named CTEs / sections:
1. Surrogate key (the fact SK itself).
2. Dimension keys — `game_sk`, `home_team_sk`, `away_team_sk`, `game_date_sk`. These are the star-schema joins.
3. Numeric values / measures — raw scores plus derived columns.

**Derived measures belong here.** [02:41] shows `home_team_score_total`, `away_team_score_total` pulled straight from the staged game, then a custom computed column:

> "I'm creating a new column called `average_home_points_per_quarter`… I wanted to show you how you would create something custom, not just pull from the source because this is usually what'll happen." [02:43]

And a pre-aggregation helper:

> "I have a column here called `home_win_count`. In the future, you might want to be able to calculate how many games were won by the home team… this will be a really quick way to aggregate it up because you could just summarize this column." [02:56]

Structurally that `home_win_count` is a `CASE WHEN home_team_score_total > away_team_score_total THEN 1 ELSE 0 END` style expression. *Exact syntax — refer to video at [05:16].*

**Dates: the pragmatic exception.** "Typically you don't do [put a raw date in a fact]. You could put it in a dimension, but it's a gray area… If it's a common date that I'll probably be using a lot, then I don't want to have to constantly be joining to the dim calendar table. So I'll just add it here so it's instantly available" [03:10]. `fct_games_played` carries both a raw `game_date` column *and* a `game_date_sk` foreign key.

**Surrogate-key joins to dimensions — this is where the model earns its keep.** "You're basically creating the joins on behalf of your company. You're going to do it here once and those joins will be in place so people don't have to keep joining together later" [03:58].

**Role-playing dimensions.** `dim_teams` gets joined twice — once aliased `home_teams`, once `away_teams` — to resolve both sides of the game:

> "I'm joining twice actually to dim teams because I want to be able to identify the unique value for both the home team as well as the away team… we don't need multiple dim teams tables. It's just how we're joining it and how the relationships work." [05:10]

**SCD-aware joins (forward reference).** "If you have the data warehouse values and you have an active versus inactive record… if you just do it like this, you're going to get duplicates because what if you have a history of 10 records and nine of them are inactive. The way that you'll likely do this would be to add another condition where it's `dim_active`… basically making sure you're only joining the most active record" [04:35]. Pattern: `LEFT JOIN dim_x ON fact.nk = dim_x.nk AND dim_x.is_active`.

**Date SK is special — regenerate, don't join.** "Dates are a little different because it's very clear how the SK is being generated. It's just the date and the date is not going to change. Whereas the teams and the games, if we were to do this same process, we'd have to have access to all of this underlying data just to recreate it" [06:01]. So instead of joining `dim_calendar_dates`, regenerate the surrogate key macro over the game date directly:

```sql
{{ dbt_utils.generate_surrogate_key([
    "cast(games.game_at as date)"
]) }} as game_date_sk
```

That value is guaranteed to match the SK already stored on `dim_calendar_dates`, because the macro is deterministic on its inputs.

**`ref()` binds the DAG.** Every dimension pulled in for its SK is referenced as `{{ ref('dim_games') }}`, `{{ ref('dim_teams') }}`, etc. "This is why we create the dimension tables first because we need to refer to them here… when you run it on a daily basis, the dimensions are going to run first and then the fact table" [07:08].

**Materialization.** The model is configured as a table (same pattern as dims — see Chapter 12's `dbt_project.yml`). Incremental models are not used in this chapter; the author flags tests as the next gap to close.

### End-to-end example — building `fct_games_played`

**1. Create the fact file.** Under `models/warehouse/facts/` add `fct_games_played.sql`. "I'm creating these with the specific prefixes to make it clear of what that table represents… dims and then fact is FCT. I like the three letters to keep them the same length" [00:39].

**2. Stage the raw event CTE.**

```sql
with games as (
    select * from {{ ref('stg_nba_games') }}
),
```

**3. Pull each dimension you'll need — only for its SK.**

```sql
dim_games as (
    select * from {{ ref('dim_games') }}
),
home_teams as (
    select * from {{ ref('dim_teams') }}
),
away_teams as (
    select * from {{ ref('dim_teams') }}
)
```

Note the aliasing trick: one physical `dim_teams`, referenced twice under different CTE names so the joins can distinguish home vs. away ([05:10]). `dim_calendar_dates` is intentionally *not* brought in — its SK will be regenerated inline (step 6).

**4. Build the final SELECT — fact SK first.**

```sql
final as (
    select
        {{ dbt_utils.generate_surrogate_key([
            "games.game_id"
        ]) }} as fact_games_played_sk,
```

*Exact natural-key column list — refer to video at [01:56].*

**5. Add the dimension keys by joining on the natural key and selecting the dim's SK.**

```sql
        dim_games.game_sk,
        home_teams.team_sk  as home_team_sk,
        away_teams.team_sk  as away_team_sk,
```

with corresponding joins at the bottom of the CTE:

```sql
    from games
    left join dim_games
        on games.game_id = dim_games.game_id
    left join home_teams
        on games.home_team_id = home_teams.team_id
    left join away_teams
        on games.away_team_id = away_teams.team_id
```

**6. Regenerate the date SK inline — no join.**

```sql
        {{ dbt_utils.generate_surrogate_key([
            "cast(games.game_at as date)"
        ]) }} as game_date_sk,
```

"Here I'm just converting a date column to a date and running the same macro. And I know that the value of this will match some date in [dim_calendar_dates] because it's already been handled and that's never going to change" [06:35].

**7. Add the numeric measures — raw and derived.**

```sql
        games.home_team_score_total,
        games.away_team_score_total,
        round(games.home_team_score_total / 4, 2)
            as average_home_points_per_quarter,
        round(games.away_team_score_total / 4, 2)
            as average_away_points_per_quarter,
        games.home_team_score_overtime,
        games.away_team_score_overtime,
        case
            when games.home_team_score_total
               > games.away_team_score_total
            then 1 else 0
        end as home_win_count,
```

*Exact measure list and expressions — refer to video.*

**8. Add the convenience date column.**

```sql
        cast(games.game_at as date) as game_date
    from games
    left join dim_games  on ...
    left join home_teams on ...
    left join away_teams on ...
)

select * from final
```

That raw `game_date` is the "gray area" addition from [03:10] — it duplicates information already in `dim_calendar_dates` but avoids a join for the most common slice.

**9. Run the model.**

```bash
dbt run --select fct_games_played
```

[07:03] "dbt run fact games played." The dependency graph means dims have already been built. "We have that unique fact SK… We have our game SK, home team SK… and you can see this one has similar ones because there's multiple games on the same day. And here we can see it's all numeric values until we get to that one date at the end" [07:34].

**10. Commit and flag tests as the next step.** "Let's go back here and add fact table and push this through. Commit that" [08:01]. "There's something important we want to add here because now we're creating our own joins and our own logic. It would be a really good idea to add some baseline tests here to make sure we're not adding duplicate values… there's built-in ways within DBT to help this" [08:11].

### Summary (this video)

| Element | Dimension table | Fact table (`fct_games_played`) |
|---|---|---|
| **Grain** | One row per entity (team, game, date) | One row per business event (one game played) |
| **Primary columns** | Descriptive attributes | Numeric measures / metrics |
| **Surrogate key** | Required — other tables join to it | Technically optional, included for consistency [02:01] |
| **Foreign keys** | None (dims don't reference other dims here) | One SK per related dimension: `game_sk`, `home_team_sk`, `away_team_sk`, `game_date_sk` |
| **Source of columns** | Staging | Staging for measures; dims only for their SKs [01:21] |
| **Role-playing pattern** | N/A | `dim_teams` joined twice, aliased `home_teams` / `away_teams` [05:10] |
| **Date handling** | `dim_calendar_dates` with a date-based SK | Regenerate `game_date_sk` inline via `dbt_utils.generate_surrogate_key` on the cast date; also carry a raw `game_date` column for convenience [06:01][03:10] |
| **SCD join safeguard** | N/A | Add `and dim_x.is_active` to each join when the dim carries history [04:35] |
| **dbt wiring** | `ref()` target | `ref()` consumer — dims build first automatically [07:08] |
| **Materialization** | table | table (incremental not used in this chapter) |
| **Quality gates** | — | Tests required next — uniqueness on the fact SK, not-null on FK columns [08:11] |

---

## 14. Creating a Data Model w/ dbt: Tests

*Duration: 5:30 · [Watch on YouTube](https://www.youtube.com/watch?v=qBGA9Yy2PY0)*

### Intro

This chapter wraps up the three-part dbt miniseries. You've built staging models (Chapter 12) and a star schema with dimensions and facts (Chapter 13) — now it's time to put guardrails around them. "Creating the tables alone is really just the first step because as most of us probably know, data and the custom logic we build is rarely ever 100% perfect, which is why having processes to test the quality of the data is incredibly important as well" [00:07]. dbt ships with built-in test scaffolding that lets you declare data-quality assertions with just a few lines of YAML — and fail fast the moment something drifts.

### Core concepts

**Why tests belong in the warehouse layer.** Before pushing warehouse models to production, you want baseline quality checks — especially on surrogate keys. "In particular, we're going to focus on adding a unique and not null check to our primary keys just to sanity check to make sure we're not introducing some obvious issues to our data" [00:54]. If your dim's surrogate key isn't unique, every fact join downstream is suspect; if it's null, rows will silently drop out of reports.

**Generic data tests.** dbt ships with four generic tests out of the box that you can attach declaratively — no SQL required. "What we're going to do is use some of the built-in generic data tests which allow you to add this test object here and declare which tests you want to run. And if you add this here, DBT will understand it and compile some small codes of SQL to check this for you" [01:15].

| Test | What it asserts |
|---|---|
| `unique` | No duplicate values in the column |
| `not_null` | No NULLs in the column |
| `accepted_values` | Every value belongs to a supplied list |
| `relationships` | Every value exists in a referenced column on another model (referential integrity) |

For primary-key checks, Kahan focuses on the first two — "two of the ones I'm concerned with here are unique and not null. And they're really good checks for primary keys. And that's how we're going to double check our surrogate keys" [01:35].

**Where tests live: `schema.yml` files.** "You may have been wondering when are we going to put this to use. And we're not going to use it for the staging models, but you could. We're going to do the same idea here, but we're going to do `_dimensions_models`... and we're going to do the same for fact... `_facts_models`" [01:48]. One schema file per layer, listing models and their column-level tests.

**How tests run.** "When you run this `dbt test` command under the hood, it's going to compile a different script of SQL, send it to your database, run it, and make sure that things pass" [02:45]. Each generic test compiles into a small query that counts offending rows — zero rows returned means pass.

**`dbt build` — the one-command shortcut.** "Rather than running both of those commands every time, dbt has another command called build... and what this will do is deploy and test all at once in one single command" [04:09].

### End-to-end example: add tests to dims and facts, then run them

**1. Open (or create) `_dimensions_models.yml` under the warehouse/dimensions folder.**

**2. Declare each dim and attach `unique` + `not_null` tests to its surrogate key column.** "You could technically list out all of your columns and add all sorts of tests, but that's not really necessary right now and probably not really helpful. So the only column we're listing is team SK" [02:27].

```yaml
# models/warehouse/dimensions/_dimensions_models.yml
version: 2

models:
  - name: dim_teams
    columns:
      - name: team_sk
        tests:
          - unique
          - not_null

  - name: dim_games
    columns:
      - name: game_sk
        tests:
          - unique
          - not_null

  - name: dim_calendar_dates
    columns:
      - name: calendar_date_sk
        tests:
          - unique
          - not_null
```

*Exact syntax — refer to video.*

The intent: "we're going to do this for the SK because we are basically asserting that this should always be unique, and we don't want any records that don't have it. So if either of those scenarios are true where there's a duplicate or one is null then fail the test and we should be notified immediately" [02:54].

**3. Do the same for the fact table in `_facts_models.yml`.**

```yaml
# models/warehouse/facts/_facts_models.yml
version: 2

models:
  - name: fct_games_played
    columns:
      - name: fct_games_played_sk
        tests:
          - unique
          - not_null
```

*Exact syntax — refer to video.*

**4. Run the tests.**

```bash
dbt test
```

"The command to run will be `dbt test` and it's going to look for any YAML files with this test flag in it. And it's very quick. You can see they all pass" [03:13].

Example output:

```
1 of 6 PASS not_null_dim_calendar_dates_calendar_date_sk ........ [PASS in 0.20s]
...
3 of 3 PASS unique_fct_games_played_fct_games_played_sk ......... [PASS in 0.20s]
```

**5. Inspect the compiled test SQL (optional but educational).** dbt writes compiled queries into the `target/` folder. "If you click on one of these, you can see the code that was compiled... it's trying to count how many records fit or don't fit that scenario. And depending on the result, it's either going to pass or fail" [03:32].

**6. Run deploy + test together with `dbt build`.**

```bash
dbt build --select warehouse
```

"We can do `dbt build` and let's just do warehouse. So we'll do everything within the warehouse... it deployed them all. It tests them all and everything passed" [04:15].

**7. Watch a failure happen.** Kahan deliberately hardcodes a surrogate-key column to `null` to demonstrate: "we're going to test this again, but I've hardcoded this to be null. So that means the notnull test should fail because they're all null" [04:30].

```bash
dbt build --select fct_games_played
```

"It should deploy it with the null and then test it. And now it fails. So we can see the notnull failed here" [04:47]. "If you were running this in an automation, it would quickly fail and you'd figure it out right away" [05:01].

**8. Add a referential-integrity test between the fact and a dim.** Use the `relationships` generic test on the fact's FK column:

```yaml
# models/warehouse/facts/_facts_models.yml
version: 2

models:
  - name: fct_games_played
    columns:
      - name: fct_games_played_sk
        tests:
          - unique
          - not_null
      - name: team_sk
        tests:
          - not_null
          - relationships:
              to: ref('dim_teams')
              field: team_sk
      - name: game_sk
        tests:
          - not_null
          - relationships:
              to: ref('dim_games')
              field: game_sk
```

*Exact syntax — refer to video.*

**9. Re-run and commit.** "Let's go ahead and merge these changes. So now we have our tests. So we'll call this add data quality tests and commit" [05:06].

### Summary (this video)

| Generic test | Catches | Typical target |
|---|---|---|
| `unique` | Duplicate rows on a column that should be a key | Surrogate keys on dims and facts |
| `not_null` | NULLs that will break joins or drop rows | Surrogate keys, required FKs, business-critical attributes |
| `accepted_values` | Unexpected category values (typos, new codes) | Status, type, enum-like columns |
| `relationships` | Orphan foreign keys in the fact — referential integrity | Fact FKs pointing at dim SKs |

**What you have at the end of the miniseries.** "At this point now in our development environment we have our staging models we have that are all views and we have our initial star schema built around the fact games played fact table and with our associated dimensions and they each also have some data quality checks" [05:15]. Staging layer, warehouse layer with a star schema, surrogate keys, and now automated quality gates — a solid, production-shaped foundation.

---

## 15. 3 Reasons Data Modeling Gets Attention

*Duration: 6:43 · [Watch on YouTube](https://www.youtube.com/watch?v=7gHvukKP1zE)*

### Intro
Data modeling "gets a lot of attention in our world of data engineering and for good reason. It's an area where we spend a lot of our time and can really make or break the success of a team and an architecture" [00:02]. This chapter walks through "three different reasons why data modeling is so important for any team and why you might want to consider giving it that attention if you're not already" [00:16].

### Core concepts

#### Reason 1 — Organization [00:22]
**Definition.** A deliberate structure (e.g., facts and dimensions) that governs where business logic lives and how entities relate.

**Context.** Without it, "you have a random assortment of business logic in queries... lack any sort of consistency... it just gets really messy and chaotic long term until the point where you need to start over and rebuild" [00:33].

**Example.** Committing to a modeling approach means "establishing relationships... establishing granularity of things" [01:11] so "the more structured and organized your entire project's going to be. You'll understand where things are, why they're in a certain place" [01:26]. It takes effort up front, "but it's worth it" [01:51].

#### Reason 2 — Control [01:54]
**Definition.** Authority over naming, logic, and relationships on the analytics side, independent of source-system conventions.

**Context.** Teams often fall into "the trap of thinking that whatever the source system is telling us, we have to exactly match that in our analytic side of things" [02:05]. Instead, "the analytics side of the house of data is your place as a data team to structure it... for the business and the reporting and analytics. You're not intended to be the back end of the application" [02:28].

**Example.** "Some business application... has a table called users, but what's referred to as a user over here is actually an employee... that would be a simple opportunity for you to create potentially a dim employees table, but it's sourced from a users table" [03:23]. You also "have to take control over what the logic is, what takes precedence" [03:59] when combining multiple sources.

#### Reason 3 — Scalability [04:30]
**Definition.** The ability to cheaply extend the warehouse — adding sources on the input side and reports on the output side — because the model's patterns are established.

**Context.** "You're able to more easily add new sources... because you know, at least directionally and conceptually, where things will go" [04:37]. On the consumption side, "creating new presentation tables or connecting and creating new reports based on that data actually becomes really easy because the model is solid. You have good granularity" [04:58].

**Example.** On an early team, they converted "a bunch of ad hoc stored procedures, custom queries" into "a brand new data model, data warehouse from scratch, built around facts and dimensions" [05:19]. Reports that once required custom queries were "now just pulling a few columns and making simple joins from the warehouse tables" [05:40].

### End-to-End Example
*No end-to-end example built in this lesson.* The scalability section includes a brief real-world anecdote [05:17–05:58] but not a worked build.

### Summary (this video)
| Reason | Why It Matters |
|---|---|
| Organization [00:22] | Prevents a "random assortment of business logic in queries" [00:35]; keeps projects "structured and organized" long term [01:26]. |
| Control [01:54] | Lets the analytics layer reflect the business, not the source system — e.g., renaming `users` to `dim_employees` [03:23] — and arbitrate logic across multiple sources [03:59]. |
| Scalability [04:30] | Makes "adding new sources" [04:37] and building new reports "really easy because the model is solid" [05:01], as in the stored-procedure-to-warehouse migration [05:19]. |

---

## 16. The Struggle of Data Modeling

*Duration: 6:49 · [Watch on YouTube](https://www.youtube.com/watch?v=bNuWBZIItko)*

### Intro
"If I had to pick just one area that I find data teams struggle with the most, it would definitely be data modeling" [00:01]. Despite years of content and AI tools, "it still continues to be an area that gives teams a lot of trouble" [00:11]. This lesson is less about modeling strategies and more about "how to think about it" [00:18] — reframings that "can unlock some understanding." The discussion centers on "the difference between facts and dimensions in the typical star schema approach" [00:27], covering purpose, a grammar-style analogy, table contents, and why the discipline pays off.

### Core concepts

**Struggle 1 — Confusing the purpose of fact vs. dimension tables**
"A fact table is at the center of this star schema and is really focused on a business action" — sales, transactions, orders, invoices [00:48]. "A dimension table represents the context around that business action" — customer, product, date [01:21]. Why it's hard: "they see these typical examples… and they might think I don't have anything like that" [01:05]. Mitigation: "think about what is the actual action happening here. What is taking place? And that is what is going to be tracked in a fact table" [01:12].

**Struggle 2 — Lacking an intuitive mental model**
"A verb verse a noun or an adjective" [01:55]. Facts are verbs — "it's something that happened. You're doing something. So you're making a sale. You're sending an invoice" [02:05]. Dimensions are adjectives/nouns — "things like type, detail, color, location, name" [02:27]. Why it's hard: pure definitions feel abstract. Mitigation: use the sentence analogy even though "this may not be a perfectly technically correct way of thinking about it" [02:39] — it sticks and is teachable to others.

**Struggle 3 — Deciding what content belongs in each table**
Fact tables should hold "keys to the different dimensions… and then numeric metrics" [03:09] — counts, aggregates, quantity. "They are numbers. So you're not typically going to have descriptions or type things like that" [03:27]. Dimensions hold "a unique key… attributes and descriptions" [04:07] — name, type, detail, color, size, booleans, dates. Why it's hard: wide denormalized tables invite mixing. Mitigation: allow only a truly unique timestamp (e.g. create date) in the fact; offload other dates to dimensions.

**Struggle 4 — Blurring the lines over time**
"It's going to be very tempting and very easy to just combine some of these concepts to add just maybe one description in the fact table" [04:34]. Why it's hard: "if you just give yourself a little bit of leeway on that, it's eventually going to get even bigger and become more blurred" [04:45]. Mitigation: "be kind of a stickler when it comes to determining what goes in a fact and what goes in a dimension" [04:53] to protect the model from fanning out.

**Struggle 5 — Questioning why modeling is worth it**
"Why do we care about all this stuff?… Isn't it easier to just create custom queries or just make one big table?" [05:38]. Why it's hard: modeling "may not feel like the most fun thing to do in the moment" [06:20]. Mitigation: remember the three payoffs — "organization and structure" [05:53], "control of the logic" (not "relying solely on what the source system is telling you" [06:05]), and scalability through "conventions… a clear strategy. You're doing it on purpose" [06:10].

### End-to-end example
*No end-to-end example built in this lesson.* The video is conceptual — reframings and principles for thinking about fact vs. dimension tables, without a worked schema.

### Summary (this video)

| Struggle | How to mitigate |
|---|---|
| Confusing purpose of fact vs. dimension | Fact = the business action; dimension = context (who/what/when) around it |
| No intuitive mental model | Fact = verb (something happened); dimension = adjective/noun (describing it) |
| Deciding table contents | Fact: dimension keys + numeric metrics only; dimension: surrogate key + attributes/descriptions |
| Blurring lines as model grows | Be a "stickler" — refuse to sneak descriptions into facts or metrics into dimensions |
| Doubting modeling's value | Remember three payoffs: organization/structure, control of logic, scalability through conventions |

---

## 17. The 4 Common Types of Dimensions

*Duration: 11:14 · [Watch on YouTube](https://www.youtube.com/watch?v=WiRsPQcJUCA)*

### Intro

Kahan opens by framing the reality of warehouse work: "Building a data warehouse as a data team is rarely straightforward. Each company has unique nuances and business logic that they need to account for" [00:01]. In a star schema the fact table holds the business action and measures; dimensions provide the "context descriptions around it" [01:13] — who the customer was, what the product was. Beyond a typical dimension, four specialized patterns show up again and again. This chapter walks each in turn: role-playing, conformed, junk, and degenerate [00:10], with when to use, a small example, and why it matters.

### Core concepts

#### Role-playing dimension [01:22]

**Definition.** "One dimension table gets joined to the same fact table multiple times playing a different role each time" [01:24].

**When to use.** Reuse within one fact. The classic case is `dim_date` with an order date, a ship date, and a delivery date — "they're all dates, but you don't need to create different dimensions for each one of those" [02:04].

**Example.** One physical `dim_date`, three aliased joins on three different date keys in `fact_orders`:

| fact_orders key | alias | role |
|---|---|---|
| order_date_key | `od` | order date |
| ship_date_key | `sd` | ship date |
| delivery_date_key | `dd` | delivery date |

```sql
JOIN dim_date od ON f.order_date_key    = od.date_key
JOIN dim_date sd ON f.ship_date_key     = sd.date_key
JOIN dim_date dd ON f.delivery_date_key = dd.date_key
```

**Why it matters.** "Save storage... consistent definitions... a date is a date regardless of the role" [02:28]. **Pitfall:** forgetting aliases — without them the SQL is ambiguous and BI tools can't distinguish order-week from ship-week.

#### Conformed dimension [02:49]

**Definition.** "A single dimension that's shared and consistent across multiple fact tables" [03:12]. Same keys, same attributes, same definitions everywhere.

**When to use.** Any time a concept like customer, product, or date is reused across several facts. Kahan's example: `fact_sales`, `fact_tickets`, `fact_marketing_emails` all joining to the same `dim_customer` [03:30].

**Example schema.**

```mermaid
flowchart LR
  DC[dim_customer] --- FS[fact_sales]
  DC --- FT[fact_support_tickets]
  DC --- FM[fact_marketing_emails]
```

**Why it matters.** Enables cross-process questions like "Do customers who open more emails file fewer tickets?" **Pitfall:** "Without a conformed dimension, every mart is going to have its own definition of a customer and then the join breaks" [04:13]. Duplicating `dim_customer` per fact "opens yourself up to conflicts" [04:25] — centralize it instead.

#### Junk dimension [04:50]

**Definition.** "Bundling small, low-cardinality flags or columns together into an isolated [dimension]" [04:53]. A catch-all for fields with "a small amount of options or different variations" [05:10].

**When to use.** When you'd otherwise create several tiny one-column dimensions, or jam raw flags into the fact. Classic case: an order has `is_gift` (Y/N, 2 values), `payment_method` (~5 values), `order_channel` (~3 values) [05:16].

**Example.** Pre-compute every realistic combination of flags and give each row a surrogate key:

| indicator_key | is_gift | payment_method | order_channel |
|---|---|---|---|
| 1 | Y | credit_card | web |
| 2 | N | credit_card | web |
| 3 | N | paypal | mobile |
| ... | ... | ... | ... |

`fact_orders` then carries one `indicator_key` FK instead of three raw columns.

**Why it matters.** "Keeps the fact table narrow instead of having three different dimensions... three different keys, three different joins" [06:55]. **Pitfall:** using it as a dumping ground for high-cardinality columns — the combination explosion defeats the purpose.

#### Degenerate dimension [07:22]

**Definition.** "The dimension attribute actually does live in the fact table" [07:32]. The "dimension" is conceptual; physically it's just a column.

**When to use.** "There's just no other attributes worth describing around this. There's nothing else that warrants making a full table around it" [07:45]. Classic case: `order_number`, `invoice_number` — you group and filter by it, "but there's nothing else to know about it: no description, no category, no hierarchy" [08:56].

**Example.** After the customer, product, date, and location dimensions are already handled, the leftover `order_number` stays on the fact:

| order_key | customer_key | product_key | date_key | order_number | quantity | amount |
|---|---|---|---|---|---|---|
| 1 | 42 | 17 | 20260430 | ORD-10045 | 2 | 59.98 |
| 2 | 99 | 04 | 20260430 | ORD-10046 | 1 | 12.00 |

**Why it matters.** "Building a dimension where... the only column that's key is kind of wasteful" [09:06]. Skip the join, save the SQL and storage. **Pitfall:** using it when the ID actually does have attributes worth describing — that's a real dimension, not a degenerate one.

### The mental shortcut [09:52]

Kahan groups the four into two pairs:

- **Role-playing and conformed** are about **reusing a dimension** — "same dim, different join contexts." Role-playing reuses it inside a single fact; conformed reuses it across many facts.
- **Junk and degenerate** are about **what to do when a dimension is too small to deserve its own table** [10:20]. Junk combines several low-variation columns into one table; degenerate puts the value directly on the fact.

### End-to-end example

*No end-to-end example built in this lesson.* Kahan walks each pattern with its own mini-schema rather than assembling them into one unified model.

### Summary (this video) [10:44]

| Type | Where it lives | When to use | Canonical example |
|---|---|---|---|
| Role-Playing | One dim table, joined multiple times in one fact | Same concept used in multiple roles within a single fact table | `dim_date` as order / ship / delivery |
| Conformed | One dim table, used by many facts | Consistent definitions across the warehouse so cross-fact joins work | `dim_customer` across sales, tickets, emails |
| Junk | A dim table of flag combinations | Low-cardinality flags that don't deserve their own dim each | `dim_order_indicators` |
| Degenerate | A column on the fact table | A "dimension" with nothing to describe but itself | `order_number` on the fact |

Kahan's closing nudge: "This is a thinking exercise. You have to go through the process, talk through it as an engineer, with your team, with your business... model around what makes sense" [09:32].

---

## Playlist-Level Summary: Concept → When to Use

The dimensional-modelling concepts introduced across all 17 videos, in the order they first appear, with the lesson that introduces each.

### Architecture & strategy

| Concept | When to use | First appears |
|---|---|---|
| Why data modelling still matters | Always — organization, control, scalability | [Ch. 1](#1-data-modeling-in-the-modern-data-stack), reinforced in [Ch. 15](#15-3-reasons-data-modeling-gets-attention) |
| Normalized modelling (Inmon) | Single source of truth mirroring source systems with per-department marts | [Ch. 1](#1-data-modeling-in-the-modern-data-stack), [Ch. 3](#3-comparing-3-types-of-data-modeling) |
| Denormalized / star schema (Kimball) | Analytics-first layer with flattened fact + dims | [Ch. 1](#1-data-modeling-in-the-modern-data-stack), walkthrough in [Ch. 2](#2-data-modeling-tutorial-star-schema) |
| Data Vault (hubs, links, satellites) | Auditable warehouses for many sources needing non-destructive raw loads | [Ch. 1](#1-data-modeling-in-the-modern-data-stack), [Ch. 3](#3-comparing-3-types-of-data-modeling) |
| One Big Table (OBT) | Small/fast teams on cloud warehouses willing to trade compute for simplicity | [Ch. 1](#1-data-modeling-in-the-modern-data-stack) |
| Hybrid (OBT marts + star core) | BI and reverse-ETL ergonomics with dimensional structure underneath | [Ch. 1](#1-data-modeling-in-the-modern-data-stack) |
| Team ownership split (DE vs AE) | Assigning the modelling layer to data engineers and marts to analytics engineers | [Ch. 1](#1-data-modeling-in-the-modern-data-stack) |
| Modern Data Warehouse 5-stage pipeline | Batch-only workloads: Sources → Lake → Warehouse → Models → Analytics | [Ch. 4](#4-data-architecture-101-the-modern-data-warehouse) |
| Lambda architecture | Batch alone is too slow; need near-real-time alongside batch | [Ch. 5](#5-data-architecture-101-the-lambda-strategy) |
| Streaming ingestion (Kafka / CDC) | Event sources or row-level change propagation | [Ch. 5](#5-data-architecture-101-the-lambda-strategy) |
| Staging layer | Always — first, strictly 1:1 layer after raw sources | [Ch. 6](#6-the-missing-piece-in-many-data-pipelines), applied in [Ch. 12](#12-creating-a-data-model-w-dbt-dimensions) |
| Marts / presentation layer | Expose joined, aggregated, user-facing models to BI | [Ch. 2](#2-data-modeling-tutorial-star-schema), [Ch. 4](#4-data-architecture-101-the-modern-data-warehouse) |
| Analytics (OLAP, columnar) DB | Large-scale aggregation workloads over many sources | [Ch. 11](#11-what-is-an-analytics-database) |
| Application (OLTP, row-based) DB | Small quick transactions powering an application | [Ch. 11](#11-what-is-an-analytics-database) |
| Keep analytics separate from the app DB | Always — avoid bottlenecks and schema mismatch | [Ch. 11](#11-what-is-an-analytics-database) |

### Core modelling primitives

| Concept | When to use | First appears |
|---|---|---|
| Fact table | Measurable business event at a declared grain | [Ch. 2](#2-data-modeling-tutorial-star-schema), sharpened in [Ch. 16](#16-the-struggle-of-data-modeling) |
| Declaring the grain | Before anything else in fact design — anchors the whole table | [Ch. 2](#2-data-modeling-tutorial-star-schema) |
| Lowest possible grain | Default — preserves the ability to roll up | [Ch. 2](#2-data-modeling-tutorial-star-schema), [Ch. 8](#8-3-data-modeling-mistakes-that-can-derail-a-team) |
| Dimension table | Descriptive attributes users slice and filter by | [Ch. 2](#2-data-modeling-tutorial-star-schema), sharpened in [Ch. 16](#16-the-struggle-of-data-modeling) |
| Denormalized (wide) dim | Flatten related lookups (city/state/zip) into one dim | [Ch. 2](#2-data-modeling-tutorial-star-schema) |
| Fact = verb, dim = noun/adjective | Mental model when classifying a new column | [Ch. 16](#16-the-struggle-of-data-modeling) |
| App vs analytics schema separation | Don't let source schema dictate analytics schema | [Ch. 7](#7-how-would-you-model-this-data), [Ch. 11](#11-what-is-an-analytics-database) |
| Star schema (no dim-to-dim joins) | Analytics default — fact joins directly to each dim | [Ch. 2](#2-data-modeling-tutorial-star-schema), [Ch. 7](#7-how-would-you-model-this-data) |
| Snowflake schema | 3NF / Inmon projects; avoid in star schemas | [Ch. 7](#7-how-would-you-model-this-data) |

### Dimension patterns

| Concept | When to use | First appears |
|---|---|---|
| Role-playing dimension | One dim joined multiple times in one fact with different aliases | [Ch. 13](#13-creating-a-data-model-w-dbt-facts), [Ch. 17](#17-the-4-common-types-of-dimensions) |
| Conformed dimension | Same dim shared across multiple facts with consistent definitions | [Ch. 2](#2-data-modeling-tutorial-star-schema), detailed in [Ch. 17](#17-the-4-common-types-of-dimensions) |
| Junk dimension | Bundle several low-cardinality flags into one small dim | [Ch. 17](#17-the-4-common-types-of-dimensions) |
| Degenerate dimension | A "dim" with nothing to describe but itself (e.g. order_number) lives on the fact | [Ch. 17](#17-the-4-common-types-of-dimensions) |
| Slowly Changing Dimension (SCD) | Dim attributes change over time and history matters | [Ch. 2](#2-data-modeling-tutorial-star-schema), deep dive in [Ch. 9](#9-how-to-track-history-in-a-data-warehouse) |
| SCD Type 1 (overwrite) | History doesn't matter — only current value | [Ch. 9](#9-how-to-track-history-in-a-data-warehouse) |
| SCD Type 2 (keep both) | Point-in-time / historical analysis required | [Ch. 9](#9-how-to-track-history-in-a-data-warehouse) |
| `ACTIVE_FROM` / `ACTIVE_TO` | Effective-date window per row in a Type 2 | [Ch. 9](#9-how-to-track-history-in-a-data-warehouse) |
| `IS_ACTIVE` flag | Cheap "latest version" filter on a Type 2 | [Ch. 9](#9-how-to-track-history-in-a-data-warehouse) |
| `IS_DELETED` / `DELETED_AT` | Distinguish "deleted in source" from "updated" | [Ch. 9](#9-how-to-track-history-in-a-data-warehouse) |
| Surrogate key (hash of natural keys) | Unique per dim row, required for SCD Type 2 joins | [Ch. 2](#2-data-modeling-tutorial-star-schema), recommended everywhere in [Ch. 9](#9-how-to-track-history-in-a-data-warehouse), built via `dbt_utils` in [Ch. 12](#12-creating-a-data-model-w-dbt-dimensions) |

### Common mistakes & anti-patterns

| Mistake | How to avoid | First appears |
|---|---|---|
| Blending facts and dimensions | Facts = keys + numeric aggregables; dims = descriptions/booleans | [Ch. 8](#8-3-data-modeling-mistakes-that-can-derail-a-team), [Ch. 16](#16-the-struggle-of-data-modeling) |
| Wrong (too coarse) grain | Prefer the lowest grain that still answers the question | [Ch. 8](#8-3-data-modeling-mistakes-that-can-derail-a-team) |
| No clear logic flow | Staging → warehouse → marts; at minimum add a 1:1 staging layer | [Ch. 6](#6-the-missing-piece-in-many-data-pipelines), [Ch. 8](#8-3-data-modeling-mistakes-that-can-derail-a-team) |
| Copying source schema into analytics | Model around business, not the source | [Ch. 7](#7-how-would-you-model-this-data), [Ch. 15](#15-3-reasons-data-modeling-gets-attention) |
| Letting lines blur over time | Be a "stickler" about what goes in a fact vs a dim | [Ch. 16](#16-the-struggle-of-data-modeling) |
| Many-to-many dim→dim joins | Join fact directly to each dim instead | [Ch. 7](#7-how-would-you-model-this-data) |

### dbt implementation

| Concept | When to use | First appears |
|---|---|---|
| dbt vs stored procedures | Prefer dbt for version control, testing, docs, portability | [Ch. 10](#10-dbt-vs-stored-procedures) |
| Jinja templating in dbt | Compile-time logic, config re-use, dynamic SQL | [Ch. 10](#10-dbt-vs-stored-procedures) |
| `ref()` wiring | Always — binds the DAG, keeps env-portable | [Ch. 6](#6-the-missing-piece-in-many-data-pipelines), [Ch. 12](#12-creating-a-data-model-w-dbt-dimensions) |
| Staging naming (`stg_<source>__<table>`) | Every staging model — predictable and self-describing | [Ch. 6](#6-the-missing-piece-in-many-data-pipelines) |
| `packages.yml` + `dbt deps` | Import external dbt packages (e.g. `dbt_utils`) | [Ch. 12](#12-creating-a-data-model-w-dbt-dimensions) |
| `dbt_utils.generate_surrogate_key` | Deterministic hash surrogate keys | [Ch. 12](#12-creating-a-data-model-w-dbt-dimensions), [Ch. 13](#13-creating-a-data-model-w-dbt-facts) |
| `dbt_utils.date_spine` | Generate a calendar dimension without a source table | [Ch. 12](#12-creating-a-data-model-w-dbt-dimensions) |
| Materialization override (view/table) | Staging as views, warehouse as tables | [Ch. 12](#12-creating-a-data-model-w-dbt-dimensions) |
| Regenerate date SK inline vs join | Dates are deterministic — skip the join to `dim_calendar_dates` | [Ch. 13](#13-creating-a-data-model-w-dbt-facts) |
| Generic tests: `unique`, `not_null` | Every surrogate key on every dim and fact | [Ch. 14](#14-creating-a-data-model-w-dbt-tests) |
| Generic test: `accepted_values` | Enum/status columns | [Ch. 14](#14-creating-a-data-model-w-dbt-tests) |
| Generic test: `relationships` | Fact FK → dim SK referential integrity | [Ch. 14](#14-creating-a-data-model-w-dbt-tests) |
| `dbt build` | Deploy + test in one command | [Ch. 14](#14-creating-a-data-model-w-dbt-tests) |

### Closing

The arc of the playlist: Kahan frames *why* modelling matters (Ch. 1, 15, 16), walks through the three competing schools (Ch. 3), builds a live star schema (Ch. 2), names the modelling mistakes to avoid (Ch. 8, 16), bolts on history handling via SCDs (Ch. 9), lands on a modern warehouse architecture (Ch. 4, 5, 11), defends staging as the forcing function (Ch. 6), and finally builds the full dims-facts-tests stack in dbt (Ch. 12–14) — with a final survey of four specialized dimension types (Ch. 17).

If you're just starting: watch Ch. 1 → 16 → 2 → 6 → 8 → 9 → 17 → 12 → 13 → 14.

---
