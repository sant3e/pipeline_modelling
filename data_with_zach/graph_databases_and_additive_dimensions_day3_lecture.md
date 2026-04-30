# Dimensional Data Modeling — Day 3: Graph Databases & Additive Dimensions

**Source:** [Data Modeling - Day 3 Lecture — DataExpert.io Free Boot Camp](https://youtu.be/XWaJFretFec) — Data with Zach (34:07)
**Method:** Native English captions + tesseract OCR over **512 sampled frames (one every 4 seconds)** — 260 distinct slide-states. Slide text is reproduced verbatim where OCR was clean; the caption transcript disambiguates OCR noise. No executable SQL on any slide — the accompanying lab (referenced 6+ times) is where the code lives. Schema *definitions* (column lists with types) are reproduced verbatim.

## Slide inventory

| # | First seen | Title (verbatim) |
|---|---|---|
| 0 | 00:00 | DataExpert.io intro card + music |
| 1 | 00:06 | **Dimensional Data Modeling — Day 3 Lecture** (title card) |
| 1b | 00:16 | Subtitle: *More Relationship focused and less Entity focused* |
| 2 | 01:12 | **What are we talking about today?** (4-bullet agenda) |
| 3 | 02:32 | **What makes a dimension additive?** |
| 4 | 04:40 | **The essential nature of additivity** |
| 5 | 06:08 | **How does additivity help?** |
| 6 | 10:28 | **When should you use enums?** |
| 7 | 11:32 | **Why should you use enums?** |
| 8 | 14:44 | **Enumerations and subpartitions** |
| 9 | 17:44 | **Little Book of Enums** (diagram: multiple sources → shared ETL → subpartitioned output) |
| 10 | 21:44 | **What type of use cases is this enum pattern useful?** (Airbnb / Netflix / Facebook examples) |
| 11 | 23:12 | **How do you model data from disparate sources into a shared schema? → Flexible schema!** |
| 12 | 24:28 | **Flexible schemas** (benefits / drawbacks) |
| 13 | 27:12 | **How is graph data modeling different?** (Vertex schema) |
| 14 | 29:36 | **How is graph data modeling different?** (Edge schema) |
| 15 | 32:00 | **Graph Diagram** (Michael Jordan / John Stockton / Chicago Bulls / Utah Jazz example) |
| 16 | 34:00 | **The lab today** |

---

## 1. Intro — the problem this lecture solves

The instructor's framing in the first ~90 seconds:

> "Graph data modeling is significantly different than dimensional or relational data modeling in the fact that it is more relationship focused and less entity focused. So if you're looking at how things are connected, that is going to be where graph data modeling truly shines. But it comes with a tradeoff where you don't really have as much of a schema around the properties. The schemas are very very flimsy and flexible." [00:09]

> "I worked a lot with graph data modeling when I worked at Netflix — we built graphs that had 70-80 different types of things in them so that we can understand how everything is connected. You might end up ultimately loading the stuff into a graph database, but in today's lecture we're going to be talking about just the data layer and how to build a data-agnostic graph data model." [00:42]

### 1.1 Today's agenda (slide at [01:12])

> **What are we talking about today?**
> - Additive vs non-additive dimensions
> - The power of Enums
> - When should you use flexible data types?
> - Graph data modeling

**Only `map` is truly flexible** [01:50]:
- `struct` is **not** flexible — you must define every key and every type at schema time.
- `array` is only partially flexible — you can grow it, but every element must be the same type.
- `map<string, string>` is the flexible one — "agnostic; you can create all sorts of interesting data with that."

---

## 2. Additive vs. Non-Additive Dimensions

### 2.1 The core definition slide (verbatim, [02:32])

> **What makes a dimension additive?**
> - Additive dimensions mean that you don't "double count"
> - For example, age is additive
>   - The population is equal to 20 year olds + 30 year olds + 40 year olds
> - Application interface is NOT additive
>   - The number of active users != # of users on web + # of users on Android + # of users on iPhone
> - Counting drivers by cars is NOT additive
>   - The number of Honda drivers != # of Civic drivers + # of Corolla driver + # of Accord drivers

### 2.2 Why the car example breaks additivity

> "What if I own a Civic and a Corolla? Then the problem is I'm going to be double counted because I'll be a Civic driver and a Corolla driver — I'll be in both buckets. But you don't want to double count me. I'm just one Honda driver." [03:45]

**The fix is a subtle wording change:**
> "If you slightly tweaked this — instead of the number of Honda *drivers* you say the number of Honda *cars* — then you're fine, because a car can't be two cars at the same time. But a driver can drive two different cars." [04:06]

### 2.3 The formal rule (verbatim, [04:40])

> **The essential nature of additivity**
> A dimension is additive over a specific window of time, if and only if, the grain of data over that window can only ever be one value at a time!

Time-scale insight:
> "On a small enough time scale, you could say that the number of Honda drivers is equal to the number of Civic + Corolla + that, because in one second I can only be the driver of one car. But once you get it to a big enough time scale, it no longer is additive." [05:02]

**Rule of thumb [08:50]:** *Can a user be in two of these buckets at the same time in a given day? If yes → not additive.*

### 2.4 How additivity helps (slide at [06:08])

> **How does additivity help?**
> - You don't need to use `COUNT(DISTINCT)` on preaggregated dimensions
> - Remember non-additive dimensions are usually only non-additive with respect to `COUNT` aggregations but not `SUM` aggregations

What breaks when a dimension isn't additive:
> "If the dimension isn't additive then you have to essentially do a `COUNT(DISTINCT)` over the entire data set. You can't have that partially aggregated data — you have to go all the way back to the row-level data to get the grand total, because you don't know how much overlap there is between the Civic and Corolla drivers." [06:29]

**`SUM` survives non-additivity.** Example:
> "The number of miles driven by Honda drivers is equal to the number of miles driven by Civic drivers + Corolla drivers + Accord drivers — it all adds up, because I can't drive a mile in two cars at the same time." [07:19]

**Ratio metrics break again:**
> "Imagine you have `miles driven per driver` — then you're back to a metric that is non-additive. If you compose these metrics together you're still back into the nasty additive-vs-non-additive thing where you have to worry about `COUNT(DISTINCT)`." [08:09]

### 2.5 Another non-additive example — platforms

Active users on an app:
> "The number of users on your app is NOT equal to the number of iPhone + Android users, because there's some people that are on both iPhone and Android." [09:17]

### 2.6 Pitfalls the instructor called out

- **Facebook built a whole framework ("Milky Way") around this** because it kept showing up in growth analytics. [09:47]
- **`COUNT` is the main failure mode.** `SUM` is safe.
- **Ratio metrics are composed `COUNT` metrics in disguise** — check the denominator.

---

## 3. The Power of Enums

### 3.1 When should you use them? (slide at [10:28])

> **When should you use enums?**
> - Enums are great for low-to-medium cardinality
> - Country is a great example of where Enums start to struggle

Rule of thumb the instructor gives:
> "A good rule of thumb is: is it less than 50? If it's less than 50 it's probably a good idea. Country is one where some junior data engineers might say 'yeah we should throw country in an enum' — and it's like n dog, that's too many, that's like 200." [11:12]

### 3.2 Why use enums (slide at [11:32])

> **Why should you use enums?**
> - Built in data quality
> - Built in static fields
> - Built in documentation

**Built-in data quality:** "If you model a field as an enum, if you get a value that doesn't fit in the enum, then the pipeline fails. You get very good data quality in your pipeline automatically." [11:39]

**Built-in static fields** — each enum value can carry static attributes:
> "In unit economics I had an enum for all of the different line items, and one of the static fields was: is this a revenue or a cost? Each line item — fees are a revenue, coupons are a cost. You can bring those in in a more efficient way than even a broadcast join, because they're just in the code already. You can ship the enum and all of the static fields with your code." [12:15]

**Built-in documentation:** "If you have a list and you know what all the possible values can be, that shows people 'hey, I know what are the possible values here.' Whereas if it's a string you don't get that." [13:01]

**Facebook notification example** [13:45]:
> "We had this notion of a channel — how we sent someone a notification — which was either SMS, email, or push. And there was also one that was logged-out push... because in the developing world they actually share phones, so you can get notifications when you're logged out for a different user."

---

## 4. Enumerations & Subpartitions

### 4.1 The slide (verbatim, [14:44])

> **Enumerations and subpartitions**
> - Enumerations make amazing subpartitions because
>   - You have an exhaustive list
>   - They chunk up the big data problem into manageable pieces
> - The little book of pipelines example

Why this works:
> "Instead of just partitioning on date, we partitioned on date and channel. That's why enums are so powerful — if you have the exhaustive list of all of the possible values for a partition, you can build a pipeline that covers everything and actually gets all the possible values and doesn't miss any data." [15:13]

### 4.2 Thrift for cross-layer schema sharing [16:02]

> "Thrift is a way to manage schema in your logging as well as your ETLs, and you can share the schema across the board — you can share enums, you can share all sorts of different things. That's very powerful so that the logging and the pipeline are on the same page in terms of what the enum values are, because sometimes the enum values will change."

---

## 5. The Little Book of Enums pattern

### 5.1 The diagram slide (verbatim title + layout at [17:44])

The slide is titled **"Little Book of Enums"**. Rendered as Mermaid:

```mermaid
flowchart LR
    E[("Enum<br/>(Little Book)<br/>fees, coupons,<br/>credits, taxes,<br/>infra cost, ...")]
    S1[Source 1]
    F1[Source<br/>Function 1]
    S2[Source 2]
    F2[Source<br/>Function 2]
    S3[Source 3]
    F3[Source<br/>Function 3]
    ETL[Shared<br/>Logic ETL]
    OUT[(Subpartitioned<br/>Output)]
    E -. enum value .-> F1
    E -. enum value .-> F2
    E -. enum value .-> F3
    E -. DQ checks per enum value .-> ETL
    S1 --> F1 --> ETL
    S2 --> F2 --> ETL
    S3 --> F3 --> ETL
    ETL --> OUT
```

### 5.2 How the pattern works

The instructor's step-by-step:
1. **Enum holds the set of values** — e.g. at Airbnb Unit Economics: fees, coupons, infrastructure cost. [17:59]
2. **Enum is pushed into the source functions** — each source function maps its own source data into the shared schema. [18:29]
3. **The shared-logic ETL** calls each source function and merges into the output. [18:38]
4. **Per-enum-value DQ checks** live in the book alongside the enum values:
   > "What is anomalous for fees and what is anomalous for coupons is probably different. Even if you have a shared schema, you can have customized data quality checks on each partition depending on whatever's in that little book." [19:04]
5. **Output is subpartitioned** by `date + enum_value`. [19:32]

**How the book is implemented [20:40]:**
> "It's usually going to be an enumeration defined in either Python or Scala. But then you have a job that essentially turns that enumerated list into a table. That table will be tiny — maybe 20 or 30 or 40 rows, however many values in the enum you have. And that's how you can share it between your DQ checks and your source functions. In the source functions you pass it as Python; in the DQ checks you pass it as a table and you join."

### 5.3 When to reach for this pattern (slide at [21:44])

> **What type of use cases is this enum pattern useful?**
> - Whenever you have tons of sources mapping to a shared schema
> - **Airbnb:** Unit Economics (fees, coupons, credits, insurance, infrastructure cost, taxes, etc)
> - **Netflix:** Infrastructure Graph (applications, databases, servers, code bases, CI/CD jobs, etc)
> - **Facebook:** Family of Apps (oculus, instagram, facebook, messenger, whatsapp, threads, etc)

The pattern's promise:
> "If you need a new source, you just add another value to the enum — done. Then you get your DQ checks and you just have to add the source function and everything else will just work. When you implement this pattern, the quality of these pipelines goes up dramatically, and you also get documentation for free because people can query the little book and see what are the possible partitions." [20:03]

---

## 6. Flexible Schemas

### 6.1 The motivating question (slide at [23:12])

> **How do you model data from disparate sources into a shared schema?** → **Flexible schema!**

Why not just flatten everything:
> "You don't want to just bring in all the columns from all 40 tables and have one table with 500 columns where most of them are null all the time — that's not a usable table." [23:27]

### 6.2 The benefits/drawbacks slide (verbatim, [24:28])

> **Flexible schemas**
> - **Benefits**
>   - You don't have to run `ALTER TABLE` commands
>   - You can manage a lot more columns
>   - Your schemas don't have a ton of "NULL" columns
>   - "Other_properties" column is pretty awesome for rarely-used-but-needed columns
> - **Drawbacks**
>   - Compression is usually worse, (especially if you use JSON)
>   - Readability, queryability

### 6.3 Map limits and the "other_properties" idiom

> "Maps in Spark I think can have like 65,000 keys — that limit comes from the byte length or some Java limit. But I've never had that many — I've maybe had a thousand keys in my map at one time." [24:49]

> "Companies have this column called `other_properties` — if you want to bring more columns into the table that aren't going to be queried much, you don't want to do the modeling of them because 'why bring them in and get weird questions about what does this column mean.' They just throw it into `other_properties` and call it a day." [25:36]

### 6.4 Why compression is worse

> "Maps are going to be pretty much the worst compression of all the data types — only JSON might be worse. In the old world if you have a column header for every column, the header is only listed once. But if you put it in the map, now the header is in every single row and that's stored as data. The header is now data instead of being just part of the schema." [26:14]

---

## 7. Graph Data Modeling

### 7.1 The vertex schema slide (verbatim, [27:12])

> **How is graph data modeling different?**
> - Graph modeling is RELATIONSHIP focused, not ENTITY focused
> - Because of this, you can do a very poor job at modeling the entities
> - Usually the model looks like
>   - `Identifier: STRING`
>   - `Type: STRING`
>   - `Properties: MAP<STRING, STRING>`

The instructor's framing:
> "I'm about to give you the super secret sauce to all graph data modeling — every graph database that I've ever made (probably three or four in my career) — they all have the same schema. Always. It's spooky how they all have the exact same schema." [27:29]

> "For an entity in a graph you have three columns: an identifier, a type, and properties of that vertex (or node). In our examples today we're going to have a type like `player`, the identifier is their name, and in the properties might be their height, weight, draft year." [28:06]

**Family-of-apps example [28:41]:** "You would have a user ID of type `user`, or `whatsapp_user`, or `instagram_user`, and a graph that maps how these properties are connected — because maybe this Instagram user has a connection to that WhatsApp user because they're the same person."

### 7.2 The edge schema slide (verbatim, [29:36])

> **How is graph data modeling different?**
> - Graph modeling is RELATIONSHIP focused, not ENTITY focused
> - The relationships are modeled a little bit more in depth
> - Usually the model looks like
>   - `subject_identifier: STRING`
>   - `Subject_type: VERTEX_TYPE`
>   - `Object_identifier: STRING`
>   - `Object_type: VERTEX_TYPE`
>   - `Edge_type: EDGE_TYPE`
>   - `Properties: MAP<STRING, STRING>`

**`Edge_type` is always a verb** [30:07]: `is a`, `plays with`, `plays against`, `plays on`, `has a`.

**Example: player plays on team** [30:58]:
| Column | Value |
|---|---|
| `subject_identifier` | player name (e.g. `"Michael Jordan"`) |
| `subject_type` | `player` |
| `object_identifier` | team name (e.g. `"Chicago Bulls"`) |
| `object_type` | `team` |
| `edge_type` | `plays_on` |
| `properties` | `{years_played: 13, first_year: 1984, ...}` |

### 7.3 The Graph Diagram slide (visual rendering, [32:00])

The slide is titled **"Graph Diagram"** and shows a small example graph with two players, two teams, and three edges:

```mermaid
graph LR
    MJ("Michael<br/>Jordan<br/>[player]")
    JS("John<br/>Stockton<br/>[player]")
    CB(("Chicago<br/>Bulls<br/>[team]"))
    UJ(("Utah<br/>Jazz<br/>[team]"))
    MJ -- "plays against" --- JS
    MJ -- "plays on" --> CB
    JS -- "plays on" --> UJ
```

> "Michael Jordan and John Stockton are two famous NBA players who played against each other in the 1990s in the NBA finals. They play against each other because they're on different teams. But then John Stockton is connected to the Utah Jazz because he plays on the Utah Jazz. This is exactly what kind of modeling you're going to expect when you're building out graph databases." [32:22]

### 7.4 Why graph-shaped data beats relational for traversal queries

> "When you're in that relational database world, a lot of the queries you're trying to do — these graph traversal queries — they get messy because you have to create all these crazy joins and bring all the vertex data together. Once you get the data in this [graph] format then you can start traversing and seeing how things are connected in a lot more of an efficient way." [33:09]

---

## 8. End-to-end worked example — an NBA graph

The lab builds this from the NBA dataset used throughout the bootcamp [34:00]. As a followable step list based on the schemas and the diagram:

1. **Decide on vertex types.** For NBA: `player`, `team`. (Later you can add `game`, `season`, etc.)
2. **Build the vertices table** with the 3-column schema:
   - `identifier: STRING` — player name (or team name)
   - `type: STRING` — `player` or `team`
   - `properties: MAP<STRING, STRING>` — height, weight, draft year (for players); city, founded (for teams)
3. **Decide on edge types (verbs).** For the lecture's example: `plays_on` (player → team), `plays_with` (player ↔ player, teammates), `plays_against` (player ↔ player, opponents in at least one game).
4. **Build the edges table** with the 6-column schema:
   - `subject_identifier`, `subject_type`, `object_identifier`, `object_type`, `edge_type`, `properties`
5. **Derive edges from the NBA relational data.** For every `plays_on`, join player → team over the season history; properties capture `years_played`, `first_year`.
6. **Derive the `plays_with` / `plays_against` edges** from game-by-game box scores: two players on the same team in the same game → `plays_with`; on opposing teams → `plays_against`. Aggregate over all games to dedupe.
7. **Subpartition by edge_type** (an enum!) using the little-book-of-enums pattern from §5 — each edge type gets its own DQ checks and its own source function.
8. **Queries.** Once loaded, traversal queries (`who did Jordan play against the most?`, `teammates-of-teammates`) become graph walks instead of multi-join SQL.

---

## 9. Summary — concept → when to use it

| Concept | When to use it |
|---|---|
| **Additive dimension** | Dimensions where one entity can only take one value at a time in the aggregation window (age, gender at a point in time). Safe to preaggregate and `SUM` the subtotals. |
| **Non-additive dimension** | Dimensions where one entity can span multiple values in the window (cars owned, devices used, app platforms). Requires `COUNT(DISTINCT)` at the row-level — can't preaggregate for counts. |
| **`SUM` over a non-additive dim** | Still works — the metric is additive even if the partitioning dimension isn't (e.g. miles driven per car type). |
| **Ratio metric** | Treat as non-additive; the denominator is usually a count distinct in disguise. |
| **Enum** | Low-to-medium cardinality set (< ~50 values) that benefits from type-safe data quality, static attributes, and documentation. |
| **Enum as subpartition** | Pipelines that need to chunk big-data workloads by an exhaustive set (channel, line item, app family). |
| **Little Book of Enums pattern** | Pipelines consuming N disparate sources into one shared schema, with per-source DQ checks. Scales by adding an enum value + source function. |
| **Flexible schema (`map<string,string>`)** | Disparate-source merges where rigid columns would produce mostly-null tables; also "other_properties" for rarely-used columns. |
| **`other_properties` column** | Columns you want available but don't want to document / explain / model first-class. |
| **Graph vertex (3-col schema)** | Any entity that participates in relationships: `identifier`, `type`, `properties`. |
| **Graph edge (6-col schema)** | Any relationship between two vertices: `subject_identifier`, `subject_type`, `object_identifier`, `object_type`, `edge_type`, `properties`. |
| **Graph model over relational** | When your queries are traversal-shaped ("friends of friends", "teammates of teammates", "path from A to B") — avoids the exploding join count. |

---

## Pitfalls the instructor called out (consolidated)

- **Double-counting in `COUNT` aggregations over non-additive dimensions.** Entity belongs to multiple buckets → bucket sizes don't sum to the grand total. [03:45]
- **Additivity depends on the time window.** What's additive at 1 second may not be additive at 1 day. [05:02]
- **Ratio metrics smuggle non-additivity back in** via their denominator. [08:09]
- **Enums with high cardinality (>~50) are a bad idea** — "country" is the canonical example. [11:12]
- **Maps have the worst compression** among composite types (only JSON is worse) because the column headers get stored as data on every row. [26:14]
- **Maps in Spark cap around 65k keys** — rare to hit, but exists. [24:49]
- **Graph data models neglect entities** — you can do a poor job modeling the entities themselves because the focus is on relationships. (From the vertex schema slide, [27:12].)
- **Graph traversal queries on relational data are a join nightmare** — this is the main reason to reach for graph shape. [33:09]

---

**End of lecture at 34:05.** The lab builds a graph model out of the NBA dataset, with `plays_on`, `plays_with`, and `plays_against` edges.
