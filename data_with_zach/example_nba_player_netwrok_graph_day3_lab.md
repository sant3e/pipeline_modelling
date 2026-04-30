# Dimensional Data Modeling — Day 3 Lab: NBA Player-Network Graph

**Source:** [Data Modeling - Day 3 Lab — DataExpert.io Free Boot Camp](https://youtu.be/8J1uOJI2HFE) — Data with Zach (46:14)
**Method:** Native English captions + tesseract OCR over **694 sampled frames (1 every 4 seconds)** — 680 distinct slide-states. This is a live-coding lab in a Postgres SQL editor, so almost every frame is different. SQL is reconstructed from OCR-readable stable states and cross-checked against the instructor's spoken commentary.

## What you'll build

A single graph data model, in vanilla Postgres, that captures every **player**, **team**, and **game** from an NBA dataset plus every **plays_in**, **plays_against**, and **shares_team** relationship between them. By the end you can run graph-traversal queries like "for every player Jordan played against, how many games did they share and how many points did each score?" without writing a join over the raw event data every time.

## Prerequisites

From the instructor's intro [00:29]:
- **Docker** installed and running
- The course **repo cloned** (link in the video description)
- A SQL client that can talk to the Postgres container — **DataGrip, DBeaver, or DB Visualizer** are the recommended ones; `psql` or PG Admin work too

The repo's seed data provides `games`, `game_details`, `teams`, and `players_seasons` tables. This lab only uses `games`, `game_details`, and `teams`.

---

## Step 1 — Define the enums (vertex and edge types)

The instructor starts by defining the fixed set of vertex types and edge types as Postgres `ENUM`s. From §3.1 of the day-3 lecture, enums on low-cardinality sets give you built-in data quality, static fields, and documentation — and they're exactly the right shape for `vertex_type` and `edge_type` in a graph schema.

Slides at [02:32] and [05:00]:

```sql
CREATE TYPE vertex_type AS ENUM('player', 'team', 'game');

CREATE TYPE edge_type AS ENUM(
    'plays_against',
    'shares_team',
    'plays_in',
    'plays_on'
);
```

> "If you get a value that doesn't fit in the enum, then the pipeline fails — you get very good data quality in your pipeline automatically." (from the lecture — still true here)

---

## Step 2 — Create the `vertices` table

Three columns, per the lecture's vertex schema (`identifier`, `type`, `properties`). The `properties` map becomes a Postgres `JSON` column. Primary key is `(identifier, type)` — the same identifier can repeat across different vertex types.

Slide at [02:24]:

```sql
CREATE TABLE vertices (
    identifier TEXT,
    type vertex_type,
    properties JSON,
    PRIMARY KEY (identifier, type)
);
```

**Pitfall the instructor hit [01:24]:** `CREATE TABLE` fails if `vertex_type` doesn't exist yet. Either create the enum first, or when iterating during development:
```sql
DROP TYPE vertex_type CASCADE;
DROP TABLE vertices;
```
The `CASCADE` matters — the enum is referenced by the table.

---

## Step 3 — Create the `edges` table

Six columns, per the lecture's edge schema. Primary key is all five identity columns (everything except `properties`). Every edge is uniquely identified by its endpoints + type.

Slide at [07:00]:

```sql
CREATE TABLE edges (
    subject_identifier TEXT,
    subject_type vertex_type,
    object_identifier TEXT,
    object_type vertex_type,
    edge_type edge_type,
    properties JSON,
    PRIMARY KEY (
        subject_identifier,
        subject_type,
        object_identifier,
        object_type,
        edge_type
    )
);
```

---

## Step 4 — Load games as vertices

The simplest vertex type to populate — `games` is already at the right grain (one row per game). The `CASE` expression flattens the "home wins vs visitor wins" boolean into a single `winning_team` id in the JSON.

Slide at [12:00]:

```sql
INSERT INTO vertices
SELECT
    game_id AS identifier,
    'game'::vertex_type AS type,
    json_build_object(
        'pts_home', pts_home,
        'pts_away', pts_away,
        'winning_team', CASE WHEN home_team_wins = 1
                             THEN home_team_id
                             ELSE visitor_team_id
                        END
    ) AS properties
FROM games;
```

---

## Step 5 — Load players as vertices (aggregated)

Players need aggregation first — `game_details` is at the player-game grain, but a player vertex is at the player grain. Aggregate with `COUNT`, `SUM`, `ARRAY_AGG(DISTINCT ...)`, then build the JSON.

Slides at [14:00] and [16:00]:

```sql
INSERT INTO vertices
WITH players_agg AS (
    SELECT
        player_id AS identifier,
        MAX(player_name) AS player_name,
        COUNT(1) AS number_of_games,
        SUM(pts) AS total_points,
        ARRAY_AGG(DISTINCT team_id) AS teams
    FROM game_details
    GROUP BY player_id
)
SELECT
    identifier,
    'player'::vertex_type,
    json_build_object(
        'player_name', player_name,
        'number_of_games', number_of_games,
        'total_points', total_points,
        'teams', teams
    )
FROM players_agg;
```

`MAX(player_name)` is the instructor's trick to surface the name without adding it to `GROUP BY` — names should be stable per `player_id`, so `MAX` is deterministic enough.

---

## Step 6 — Load teams as vertices

Similar shape to games — `teams` is already at the right grain.

Slide at [18:00]:

```sql
INSERT INTO vertices
SELECT
    team_id AS identifier,
    'team'::vertex_type AS type,
    json_build_object(
        'abbreviation', abbreviation,
        'nickname',     nickname,
        'city',         city,
        'arena',        arena,
        'year_founded', yearfounded
    ) AS properties
FROM teams;
```

---

## Step 7 — Load `plays_in` edges (player → game)

This is the first edge type — links a player vertex to the game vertex where they played. Properties include what the player did in that specific game.

**Data-quality gotcha [23:01]:** the source `game_details` has **duplicated rows** — up to 6× per `(player_id, game_id)` pair, from import errors. The instructor diagnosed it live:

> "Why is there a dupe? ... Okay there's not two records, there's freaking six! There's always three essentially — so when I was importing some of this data in Postgres, it duplicated again." [23:40]

The fix is `ROW_NUMBER() OVER (PARTITION BY player_id, game_id)` to keep only the first copy:

Slides at [22:00]–[25:00]:

```sql
INSERT INTO edges
WITH deduped AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY player_id, game_id) AS row_num
    FROM game_details
)
SELECT
    player_id AS subject_identifier,
    'player'::vertex_type AS subject_type,
    game_id AS object_identifier,
    'game'::vertex_type AS object_type,
    'plays_in'::edge_type AS edge_type,
    json_build_object(
        'start_position',    start_position,
        'pts',               pts,
        'team_id',           team_id,
        'team_abbreviation', team_abbreviation
    ) AS properties
FROM deduped
WHERE row_num = 1;
```

> "The cool thing about this though is that even if there are no dupes, this query still runs." [24:55]

---

## Step 8 — Load `plays_against` and `shares_team` edges (player ↔ player)

This is the heart of the lab — one self-join over `game_details` builds both the "played against each other in this game" and "were on the same team this game" edges in a single pass. The `CASE` expression picks which `edge_type` each pair gets.

Two details worth flagging before the SQL:

1. **`f1.player_id > f2.player_id`** halves the work and deduplicates the undirected relationship — without it, you'd get `(A, B)` and `(B, A)` as separate edges. [37:00]
2. **Aggregate first, then insert.** One row in the edges table per unordered player pair per edge type, not one row per shared game.

Slides assembled from [30:00]–[42:00]:

```sql
INSERT INTO edges
WITH deduped AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY player_id, game_id) AS row_num
    FROM game_details
),
filtered AS (
    SELECT * FROM deduped WHERE row_num = 1
),
aggregated AS (
    SELECT
        f1.player_id   AS subject_player_id,
        f1.player_name AS subject_player_name,
        f2.player_id   AS object_player_id,
        f2.player_name AS object_player_name,
        CASE
            WHEN f1.team_abbreviation = f2.team_abbreviation
                THEN 'shares_team'::edge_type
            ELSE 'plays_against'::edge_type
        END AS edge_type,
        COUNT(1)       AS num_games,
        SUM(f1.pts)    AS subject_points,
        SUM(f2.pts)    AS object_points
    FROM filtered f1
    JOIN filtered f2
        ON f1.game_id = f2.game_id
       AND f1.player_name <> f2.player_name
    WHERE f1.player_id > f2.player_id
    GROUP BY
        f1.player_id,
        f1.player_name,
        f2.player_id,
        f2.player_name,
        CASE
            WHEN f1.team_abbreviation = f2.team_abbreviation
                THEN 'shares_team'::edge_type
            ELSE 'plays_against'::edge_type
        END
)
SELECT
    subject_player_id AS subject_identifier,
    'player'::vertex_type AS subject_type,
    object_player_id AS object_identifier,
    'player'::vertex_type AS object_type,
    edge_type,
    json_build_object(
        'num_games',      num_games,
        'subject_points', subject_points,
        'object_points',  object_points
    )
FROM aggregated;
```

---

## Step 9 — Traversal queries (the payoff)

With vertices and edges loaded, you can now ask "graph-y" questions with a single join. The shape of every such query: **join vertices to edges on `identifier + type`, filter by `edge_type` or `object_type`, then pull properties from both sides with `->>`**.

### 9.1 Who did a player play against, and how does their scoring compare?

Slide at [45:00]:

```sql
SELECT
    v.properties->>'player_name',
    e.object_identifier,
    CAST(v.properties->>'number_of_games' AS REAL) /
        CASE
            WHEN CAST(v.properties->>'total_points' AS REAL) = 0 THEN 1
            ELSE CAST(v.properties->>'total_points' AS REAL)
        END,
    e.properties->>'subject_points',
    e.properties->>'num_games'
FROM vertices v
JOIN edges e
    ON v.identifier = e.subject_identifier
   AND v.type       = e.subject_type
WHERE e.object_type = 'player'::vertex_type;
```

What each column means:
- `v.properties->>'player_name'` — subject player's name
- `e.object_identifier` — opponent player's id
- The division — player's **career average: games / total_points** (inverse of points per game; guarded against zero with the `CASE`)
- `e.properties->>'subject_points'` — how many points this player scored across all games vs. this specific opponent
- `e.properties->>'num_games'` — how many games they met in

> "You can see like 'oh this player actually is playing better than average or worse than average' — who when he plays with these people or against these people, what is the better kind of approach? You can get all sorts of comparisons of like global averages versus playing with this person's average — like oh how does Michael Jordan play with Scottie Pippen, or all sorts of different connections with all these different edge types." [44:44]

### 9.2 Why this is fast

> "You see how this query in comparison to the last query — this query is instant. Because we aggregated all the big data. Now that it's actually aggregated up — you don't have to crunch that row-level data anymore, you can actually crunch at this higher level." [45:31]

The raw `game_details` is ~big — filtering + self-joining is slow. The edges table stores the already-aggregated player-pair counts. A traversal query never touches `game_details` again.

---

## Step 10 (optional) — Load `plays_on` edges (player → team)

Not built live in this lab but follows directly from the vertex schema and the instructor's mention of `plays_on` in the edge_type enum. The pattern:

```sql
-- sketch — not verified on screen in this lab
INSERT INTO edges
WITH player_team_games AS (
    SELECT
        player_id,
        team_id,
        team_abbreviation,
        COUNT(DISTINCT game_id) AS games_on_team,
        MIN(game_id) AS first_game_id,
        MAX(game_id) AS last_game_id
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY player_id, game_id) AS row_num
        FROM game_details
    ) deduped
    WHERE row_num = 1
    GROUP BY player_id, team_id, team_abbreviation
)
SELECT
    player_id AS subject_identifier,
    'player'::vertex_type AS subject_type,
    team_id   AS object_identifier,
    'team'::vertex_type AS object_type,
    'plays_on'::edge_type AS edge_type,
    json_build_object(
        'games_on_team',     games_on_team,
        'team_abbreviation', team_abbreviation,
        'first_game_id',     first_game_id,
        'last_game_id',      last_game_id
    )
FROM player_team_games;
```

---

## Verification

After loading, sanity-check the graph:

```sql
-- Row counts by vertex type
SELECT type, COUNT(*)
FROM vertices
GROUP BY type;

-- Row counts by edge type
SELECT edge_type, COUNT(*)
FROM edges
GROUP BY edge_type;

-- Spot-check one famous player's opponents
SELECT
    e.edge_type,
    v2.properties->>'player_name' AS opponent,
    e.properties->>'num_games'    AS games,
    e.properties->>'subject_points' AS my_points,
    e.properties->>'object_points'  AS their_points
FROM vertices v1
JOIN edges    e  ON v1.identifier = e.subject_identifier
                AND v1.type       = e.subject_type
JOIN vertices v2 ON v2.identifier = e.object_identifier
                AND v2.type       = e.object_type
WHERE v1.properties->>'player_name' = 'Michael Jordan'
  AND e.edge_type IN ('plays_against'::edge_type, 'shares_team'::edge_type)
ORDER BY (e.properties->>'num_games')::int DESC
LIMIT 20;
```

---

## Pitfalls the instructor called out

- **Create `vertex_type` before `vertices`.** `CASCADE` is your friend when iterating. [01:24]
- **`game_details` has silent duplicates.** Always dedupe with `ROW_NUMBER() OVER (PARTITION BY player_id, game_id)` before building edges or player aggregates. [23:40]
- **Self-joins on player pairs need `f1.player_id > f2.player_id`** to avoid double-counting the undirected edge. [37:00]
- **Store pre-aggregated stats in edge `properties`.** A traversal query that re-aggregates `game_details` is slow; one that just reads the edge's JSON is instant. [45:31]
- **`MAX(player_name)`** is a clean way to pass a stable-per-id string column through a `GROUP BY` without inflating the key. [14:00]
- **Guard against divide-by-zero** when computing rate metrics from JSON properties — the `CASE WHEN total_points = 0 THEN 1` pattern in §9.1.

---

## Summary — patterns → when to use them

| Pattern | When to use it |
|---|---|
| `vertex_type` / `edge_type` as Postgres `ENUM` | Low-cardinality, fixed set of types. Free data quality + documentation. |
| `identifier + type` as composite primary key on `vertices` | Same id can repeat across types (e.g. a team_id and a player_id could theoretically collide as integers). |
| `json_build_object(...)` as the `properties` column | Flexible schema — different vertex types carry different properties without separate tables. |
| `ROW_NUMBER()` + `WHERE row_num = 1` | Defensive dedup on any source table with suspected duplicates. Runs the same whether dupes exist or not. |
| Self-join on `game_id` with `player_id > player_id` | Undirected pair edges, deduplicated, one pass. |
| `CASE` producing two edge types from one self-join | Emits both `shares_team` and `plays_against` rows from the same aggregation. |
| Aggregated counts stored in edge `properties` | Traversal queries stay O(edges), never re-scan the event log. |
| `v.properties->>'key'` in traversal queries | Extract JSON values with the textual-extract operator; `CAST(... AS REAL)` when you need to do math. |

---

**End of lab at 46:11.** The final query ([45:00] in the video) demonstrates the payoff: a single 12-line SQL statement over `vertices` + `edges` returns the per-opponent scoring profile that would otherwise require a multi-way join over `game_details` every time.
