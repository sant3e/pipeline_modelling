# Dimensional Data Modeling — Day 1 Lab: Cumulative Dimensions, Struct & Array

**Source:** [Data Modeling - Cumulative Dimensions, Struct and Array - Day 1 Lab - DataExpert.io Free Boot Camp](https://youtu.be/dWj8VeBEQCc) — Data with Zach (41:17)
**Coverage:** Tutorial transcribed from full native English captions plus **1 frame every 4 seconds** at 1024 px wide (619 keyframes over 41:17) — dense enough that every intermediate edit in the DataGrip editor, every result grid, and every error message is captured. PostgreSQL in Docker; dataset is `player_seasons` (one row per NBA player-season from 1996-97 onward).

---

## 1. The problem this lab solves

The Day 1 **lecture** covered cumulative table design conceptually. This **lab** builds one end-to-end in Postgres. The instructor's framing:

> "Every row here is one player in the NBA and then they'll have their seasons and their stats. One of the things that is rough about this table is that we have that temporal problem with this table, where if we ended up joining this table with a downstream table it would cause that shuffling to happen and then we would lose compression. So what we want to do is we want to create a table that has one row per player and then it has an array of all of their seasons, so that we essentially remove the temporal component — or we push it into its own kind of data type inside." [01:22]

Two fundamental problems with a flat `player_seasons`:

1. **Shuffle on join.** Joining a date-grained table against a downstream player-grained table forces a sort/shuffle on the join key, destroying the natural sort order and with it the run-length encoding that keeps Parquet/ORC files small.
2. **Column duplication.** Player-level attributes (`player_name`, `player_height`, `college`, `country`, `draft_year`, `draft_round`, `draft_number`) are repeated on every row the player appears in.

The fix: one row per player per as-of snapshot, with the full career pushed into a PostgreSQL **struct type** wrapped in an **array**. The cumulative table is compact, joinable at player grain, and still lets analysts recover the flat shape with `UNNEST` when they need it.

---

## 2. Prerequisites — what the lab assumes [00:07–01:02]

> "Make sure to clone the GitHub repo in the description below. Make sure that you have Docker installed and be able to spin up your Postgres instance via Docker. And make sure you also have a SQL client installed — like we're going to be using DataGrip in the lab today, but DataGrip is paid after a 30-day free trial, so you might want to use something else." [00:17]

- PostgreSQL running in Docker.
- A SQL client. Instructor uses **DataGrip** (paid, 30-day trial); he calls out **DBeaver** and **DB Visualizer** as free alternatives [00:42]. He notes they are "not as good."
- The `player_seasons` dataset loaded. On-screen the columns visible in the result grid are:
  `player_name, age, player_height, player_weight, college, country, draft_year, draft_round, draft_number, gp, pts, reb, ast, net_rating, oreb_pct, dreb_pct, usg_pct, ts_pct, ast_pct, season`.
- If you want hands-on cloud exercises, he pitches the DataExpert community [00:55].

---

## 3. Core concepts, in the order the lab introduces them

### 3.1 Deciding what belongs at the *player* grain vs. the *season* grain [02:06–02:57]

The instructor walks the column list and labels each one. The labels matter because they drive which columns go on the player-grain table and which go inside the per-season struct.

| Column | Grain | Note |
|---|---|---|
| `player_name` | player | attribute of the player [02:17] |
| `player_height` | player | "doesn't change" [02:25] |
| `college` | player | fixed [02:28] |
| `country` | player | fixed |
| `draft_year`, `draft_round`, `draft_number` | player | fixed at draft [02:32] |
| `age`, `player_weight` | *actually per-season* | instructor drops them [05:30] |
| `gp`, `pts`, `reb`, `ast`, `season` | season | "the actual attributes of the season" [02:57] |
| `net_rating`, `oreb_pct`, `dreb_pct`, `usg_pct`, `ts_pct`, `ast_pct` | season | "super nerdy" — instructor skips these to keep the struct small [03:56] |

> "Once we get to GP — which is games played — now we are in the actual attributes of the season." [02:55]

**Pitfall the instructor calls out:** `draft_year`, `draft_round`, `draft_number` look numeric but the dataset uses the literal value `"undrafted"`, so they must be `TEXT`, not `INTEGER` [06:12]:

> "Draft year is also a text, even though it looks like an int, because you have 'undrafted' here. Draft year is a text, and then you have draft round which is a text, and draft number also a text because you have 'undrafted' is also a value." [06:14]

**`age` is a deliberate omission.** Age belongs to a season, not to the player (it changes every year), but instead of putting it in the struct the instructor drops it:

> "Age is an interesting one right — because age is technically actually a property of the season. It's not actually a property of the player because it really depends on the season value. But we can also figure that out based on what their first age was. So we're just going to ignore age for now." [05:30]

### 3.2 The `season_stats` struct [03:10–04:40]

**Definition (instructor).** A PostgreSQL composite type (`CREATE TYPE`) — a struct that groups scalar fields always travelling together.

**When to use.** Multiple related scalars associated with one conceptual event (here, one season's box-score line). Putting them in a struct lets you later wrap the whole thing in an array and collapse rows.

**Worked example — typed live:**

```sql
CREATE TYPE season_stats AS (
    season INTEGER,
    gp     INTEGER,
    pts    REAL,
    reb    REAL,
    ast    REAL
);
```

> "We need to create a struct. We're going to call this season stats. So in Postgres you can do `create type`. The first thing we're going to have here is a season, and this is going to be an integer." [03:13]

> "Games played is also an integer because you can't play half a game. Then you have points which is going to be a real. You have reb which is a real, and you have assists which is a real. And I think that's it." [04:02]

**Syntax pitfall the instructor hits live:** he first types field names with `:` instead of space+type, Postgres complains, he fixes it — struct field syntax is `name TYPE` (space-separated), not `name: TYPE` [03:32]:

> "Oh yeah, I forget — you got to do… oh yeah, there's no colon, there we go." [03:32]

### 3.3 The cumulative `players` table — schema and primary key [04:41–07:50]

**Definition.** One row per player per as-of snapshot. `season_stats` holds the whole career array; `current_season` marks when this snapshot was produced.

**When to use.** When you need to remove a time dimension from a grain but keep the full history queryable.

**Worked example (initial version, before adding scoring class/recency):**

```sql
CREATE TABLE players (
    player_name    TEXT,
    height         TEXT,
    college        TEXT,
    country        TEXT,
    draft_year     TEXT,
    draft_round    TEXT,
    draft_number   TEXT,
    season_stats   season_stats[],
    current_season INTEGER,
    PRIMARY KEY (player_name, current_season)
);
```

Two design decisions the instructor explains:

**`current_season` has to be on the table even though the array already has seasons.**

> "This is going to be an integer. Um because we are going to be developing this table cumulatively. And so the current season is what, like as we do the full outer joins between the tables, this current season will just be whatever the latest value in seasons in the seasons table is." [07:08]

**Primary key is `(player_name, current_season)`**, not just `player_name`, because each cumulation step inserts a new snapshot row per player [07:34]:

> "The primary key here is going to be player name, comma, current season." [07:34]

**Pitfall:** you could be tempted to drop `current_season` (the array has the seasons already). Don't — it's what lets you do `WHERE current_season = 2001` to pull the "as of 2001" snapshot without exploding the array.

Shape-wise, the transformation looks like:

```mermaid
flowchart LR
    A["player_seasons<br/>grain: player × season<br/>N seasons = N rows per player<br/>player attrs duplicated"] -->|cumulate year by year| B["players<br/>grain: player × current_season<br/>season_stats: season_stats[]<br/>one row per player per snapshot"]
```

### 3.4 The `today` / `yesterday` FULL OUTER JOIN pattern [08:06–11:43]

**Definition.** The cumulation step. `yesterday` = the previous cumulative snapshot (all `players` rows with `current_season = N-1`). `today` = one new year of source data (`player_seasons` filtered to `season = N`). Merge with `FULL OUTER JOIN ON player_name`.

First, find the earliest source year:

```sql
SELECT MIN(season) FROM player_seasons;
-- → 1996
```

So `N-1 = 1995` for the seed run; `yesterday` will be empty.

The skeleton CTE:

```sql
WITH yesterday AS (
    SELECT * FROM players
    WHERE current_season = 1995
),
today AS (
    SELECT * FROM player_seasons
    WHERE season = 1996
)
SELECT *
FROM today t
FULL OUTER JOIN yesterday y
    ON t.player_name = y.player_name;
```

Running this at the seed step: `y.*` is all NULL because no `players` row with `current_season = 1995` exists. That's the signature of a seed query:

> "As expected, everything from yesterday is just null. You see — that just null, like as we would expect, because it's just all null. Which is great — that means now what we want to do is the first thing you want to do is you want to coalesce the values that are not temporal." [09:37]

> "Since it's null, that's what makes it the seed query. And that's why the full outer join here is just taking everything from today. But that won't be the case as we build this up, as we cumulate more and more." [11:33]

### 3.5 COALESCE the non-temporal columns [09:58–10:55]

Player-grain columns are identical on both sides of the join (or one side is null at seed), so pick whichever is non-null:

```sql
COALESCE(t.player_name,  y.player_name)  AS player_name,
COALESCE(t.height,       y.height)       AS height,
COALESCE(t.college,      y.college)      AS college,
COALESCE(t.country,      y.country)      AS country,
COALESCE(t.draft_year,   y.draft_year)   AS draft_year,
COALESCE(t.draft_round,  y.draft_round)  AS draft_round,
COALESCE(t.draft_number, y.draft_number) AS draft_number,
```

> "The first thing we want to do here is we want to say `coalesce t.player_name, y.player_name`. And this is as player name. And then what we want to do is essentially copy this guy a lot of times, because we're going to do boom boom boom boom, and then we're going to do all of these right — we have like height, height, height, then we have college, college, college, and then draft year, draft year, draft year, and then draft round, draft round, draft round, and then one more here — that's a draft number, draft number, draft number." [10:09]

### 3.6 The three-case array CASE — the lab's key invariant [11:51–15:03]

This is the most important piece of the lab. The instructor writes it in stages — a simpler two-case version that's wrong, then adds the third case.

The three distinct cases:

- **Case 1 (seed):** `y.season_stats IS NULL` — the player didn't exist yesterday. Build a single-element array.
- **Case 2 (active today):** `t.season IS NOT NULL` — the player played today. Append today's row to yesterday's array.
- **Case 3 (retired):** `t.season IS NULL` and `y.season_stats IS NOT NULL` — the player existed yesterday but didn't play today. Carry yesterday's array forward unchanged; **do not** append a NULL stats row.

The live-typed final expression:

```sql
CASE
    WHEN y.season_stats IS NULL THEN
        ARRAY[ROW(t.season, t.gp, t.pts, t.reb, t.ast)::season_stats]
    WHEN t.season IS NOT NULL THEN
        y.season_stats || ARRAY[ROW(t.season, t.gp, t.pts, t.reb, t.ast)::season_stats]
    ELSE
        y.season_stats
END AS season_stats,
```

Why `ROW(...)::season_stats`?

> "This colon-colon here will cast it as the type that you're looking for — it will take this row and turn it into the actual struct type that we defined." [13:17]

**Why the third case matters (the pitfall):** if you just use `ELSE` (naïve two-case), retired players keep getting NULL stat rows appended every year forever. You need the middle `WHEN t.season IS NOT NULL` branch to stop appending once the player retires:

> "There's actually one more case here — because of the fact that like we don't want to add to the array if today's value is null for a player that has retired, because we want to hold on to that player's data but we don't want to keep adding more nulls to the array. So this is not an else here — this is actually we're going to say when t.season is not null then — and then we have one last else here, and the else here is y.season_stats, so that we don't add a bunch of nulls that we don't want to add to." [14:08]

> "So this is going to cover all three cases. If it's null we create the initial array with one value. If today is not null we create the new value. And then otherwise we just carry the history forward — and this means this is like a retired player who doesn't have any new seasons." [15:00]

### 3.7 Derive `current_season` with COALESCE [15:25–16:17]

The as-of marker advances by one each cumulation step, unless `today` has a real season for this player:

```sql
COALESCE(t.season, y.current_season + 1) AS current_season
```

> "If t.season is not null then t.season, and otherwise y.current_season plus one." [15:38]

The instructor initially writes this as a full `CASE`, then realizes `COALESCE` is cleaner:

> "Oh there's actually a way to do this that's — that's an ugly way to do it. What we can say is `coalesce t.season, y.current_season + 1 as current_season`. This is much nicer." [15:58]

### 3.8 Seeding the table — the first INSERT [16:39–17:32]

Wrap the CTE in an `INSERT INTO players (...)` and run it. On the first attempt Postgres throws an error the instructor fixes live — it's illustrative of column-order traps:

```
column season_stats is of type season_stats[] but expression is of type integer
```

He scans the SELECT list and sees a missing column (`country`), which has shifted every subsequent column one position left, causing `country`'s text value to land in the `season_stats` slot and integers to land in the `current_season` slot:

> "You what did I miss a — I must have missed something. College, high college — oh it's because I missed country." [17:05]

**Pitfall:** `INSERT INTO <table>` without an explicit column list maps SELECT expressions to table columns positionally. If you're COALESCE'ing several columns, a single missed column silently shifts all the later columns — and when the types are incompatible you get a cryptic "is of type X but expression is of type Y" error. Add an explicit column list or count carefully.

After fixing, re-run. Verify:

```sql
SELECT * FROM players WHERE current_season = 1996;
```

Every row: one player, one-element `season_stats` array, `current_season = 1996`.

### 3.9 Run the pipeline incrementally [17:32–21:10]

Bump both filters (`yesterday → next year`, `today → year after`) and re-run the `INSERT`. The instructor cycles through:

- 1995→1996 (seed)
- 1996→1997
- 1997→1998
- 1998→1999
- 1999→2000
- 2000→2001

After each step, query the snapshot:

```sql
SELECT * FROM players WHERE current_season = 1997;
-- season_stats arrays of length 1 (rookies or retirees) or 2 (continuing vets)
```

> "You see how this now has an array of two values, and we pull these players forward. And see this 1997 guy — he just joined this year, right, so he's not even like… he's like a rookie probably. And you'll see some players will have two records, some players will have one — and that's pretty common, and that's because we're holding on to the players. There's going to be some people in here who will have just a 1996 record because they retired — they played last year but they haven't played in 1997. So now we're holding on to more players and we're going to keep holding on to more of history." [18:46]

### 3.10 The Michael Jordan payoff — retirement gap preserved [19:53–21:40]

At `current_season = 2001`, pull Jordan's row:

```sql
SELECT * FROM players
WHERE current_season = 2001
  AND player_name = 'Michael Jordan';
```

His `season_stats` array shows **three** elements — seasons 1996, 1997, and 2001 — with a visible gap across 1998–2000, which is when he was retired before un-retiring to play for the Wizards [20:01]:

> "He had a gap where he was gone for a couple years. And so that can be a big metric that you can also add into this kind of — like you can cumulate and add more metrics into this table that can illustrate like how long it's been since someone retired, or like years since retirement, stuff like that. You don't just have to collect this array — that can be another big thing that you can add into this table." [21:36]

Which foreshadows §3.14 (`years_since_last_season`).

### 3.11 Flatten back — `UNNEST` + `(struct).*` [22:12–26:00]

**Definition.** `UNNEST(array)` returns one row per element. `(struct_col).*` expands a struct value into its component columns. Together they rebuild the flat row-per-season shape from a cumulative row.

**When to use.** Downstream analyst/BI consumers that expect the old flat grain. You do the fast join at player grain first, then explode.

**First attempt (just unnest):**

```sql
SELECT player_name, UNNEST(season_stats) AS season_stats
FROM players
WHERE current_season = 2001
  AND player_name = 'Michael Jordan';
-- 3 rows, season_stats column shows "(1996,82,30.4,6.6,4.3)" as opaque text
```

**Then explode the struct** — and this is the step where Postgres diverges from Presto/Spark:

```sql
WITH unnested AS (
    SELECT player_name,
           UNNEST(season_stats)::season_stats AS season_stats
    FROM players
    WHERE current_season = 2001
      AND player_name = 'Michael Jordan'
)
SELECT player_name, (season_stats::season_stats).*
FROM unnested;
```

The instructor wrestles with this live — tries `UNNEST(season_stats).*` directly, tries `season_stats.ast` on the unnested column, gets errors, eventually lands on the CTE-plus-recast pattern:

> "I think PostgreSQL is strange, and like because what I want to do is I want to show how you can actually explode it back out and get the columns here. So I think what you can do is if you put this in a CTE… okay, so in this case what I want to do is I want to say season_stats.star. Yeah, it does work, awesome!" [23:51]

> "PostgreSQL is strange — but if you do it that way… can you do a dot-star like that though? Because really you should be able to do dot-star, like I know in Spark and Presto and stuff like that you can do dot-star like this and it will — ah, it does work, okay cool. That's the query, that's the syntax right." [25:31]

**Pitfall:** The re-cast inside the CTE (`UNNEST(season_stats)::season_stats`) is necessary — without it Postgres treats the unnested value as an opaque record and rejects the `.*` expansion.

### 3.12 The run-length-encoding payoff [26:31–27:36]

Because every player's whole career lives in one row, when you `UNNEST` across the table the player-name sort stays intact. You get contiguous runs of identical `player_name` values with their seasons in order — which is exactly what Parquet/ORC run-length encoding wants.

> "Now all of these player names — at least for that, you know, that run-length encoding problem that I was talking about — you'll see how there's all these players in here and then like all their years and they're all kept together. And so that is the powerful thing that you get access to with cumulative table design. Now if you have this temporal component — in this case, the season component — that now can be if you have a join or anything like that, you do the join, awesome, get the new things that you want for player. But then after that you can unnest this and then everything will stay nice and compressed because it keeps all of the temporal pieces together, and you don't have to worry about messing up sorting." [26:44]

**When it matters:** any storage format that benefits from RLE (Parquet, ORC) — a cumulative table's natural layout is RLE-friendly without any explicit `ORDER BY`.

### 3.13 ENUM type — `scoring_class` [28:24–29:08]

**Definition.** Postgres `ENUM` — a fixed, ordered set of string labels, validated at write time.

**When to use.** A closed-vocabulary categorical attribute where you want type-level validation.

```sql
CREATE TYPE scoring_class AS ENUM ('star', 'good', 'average', 'bad');
```

> "We're going to say `create type scoring_class`. This is going to be as `enum`. And then enum values here — I'm going to say star, good, average, and we'll say bad. Go with that. So this enumerated type is going to be all of — and we will come up with a definition of what each one of these things mean." [28:54]

### 3.14 Extend the `players` table — add two columns [29:20–29:48]

Drop and recreate `players` with two new columns, positioned after `season_stats` and before `current_season`:

```sql
DROP TABLE players;

CREATE TABLE players (
    player_name             TEXT,
    height                  TEXT,
    college                 TEXT,
    country                 TEXT,
    draft_year              TEXT,
    draft_round             TEXT,
    draft_number            TEXT,
    season_stats            season_stats[],
    scoring_class           scoring_class,
    years_since_last_season INTEGER,
    current_season          INTEGER,
    PRIMARY KEY (player_name, current_season)
);
```

### 3.15 `years_since_last_season` — recency metric [30:27–31:53]

Zero while a player is active this season; `+1` each inactive year; resets to zero on a comeback.

```sql
CASE
    WHEN t.season IS NOT NULL THEN 0
    ELSE y.years_since_last_season + 1
END AS years_since_last_season
```

> "If the current season is not null, that means they played this season. Otherwise it's been one more year since they've played. And as they've retired, this number will keep incrementing and incrementing. And then if they come back though, it will go back to zero. And so that's how this cumulation works." [31:37]

**Pitfall (self-corrected live):** The instructor initially wraps the else branch in `COALESCE(y.years_since_last_season, 0) + 1` to protect against a null on first insert. Then realizes it can't be null by construction — the seed-case branch always populates it, and every subsequent cumulation keeps it populated — so he deletes the `COALESCE`:

> "Um, otherwise uh, they — the years since last season — this might be null. Uh, actually wait. It should never be null right? Because it should — because the first year that they're in, it should be there, and then it will always be populated after that. So yeah, actually this coalesce, this is not necessary. You can just put the plus one and that will work." [31:21]

### 3.16 `scoring_class` — points-bucketed enum with carry-forward [32:02–33:27]

Active this season → bucket by points. Retired → inherit yesterday's class.

```sql
CASE
    WHEN t.season IS NOT NULL THEN
        CASE
            WHEN t.pts > 20 THEN 'star'
            WHEN t.pts > 15 THEN 'good'
            WHEN t.pts > 10 THEN 'average'
            ELSE 'bad'
        END::scoring_class
    ELSE y.scoring_class
END AS scoring_class
```

> "If the season is not null but then there's going to be an else here — and in this case what we're going to do is we're just going to pull in last year's scoring class. So like whatever their most recent season — if they're retired, the scoring class will just be pulled in from their most recent season. And that's going to be how this kind of scoring class works." [33:00]

**Pitfall:** cast the inner `CASE` result to `::scoring_class`. Without the cast Postgres sees a plain TEXT literal and the `INSERT` rejects it — the ENUM column will not auto-cast.

### 3.17 The full cumulation query after adding the two columns

Putting §3.4–3.7 + §3.15 + §3.16 together, the instructor's final cumulation query (example shown at 2000→2001):

```sql
INSERT INTO players
WITH yesterday AS (
    SELECT * FROM players
    WHERE current_season = 2000
),
today AS (
    SELECT * FROM player_seasons
    WHERE season = 2001
)
SELECT
    COALESCE(t.player_name,  y.player_name)  AS player_name,
    COALESCE(t.height,       y.height)       AS height,
    COALESCE(t.college,      y.college)      AS college,
    COALESCE(t.country,      y.country)      AS country,
    COALESCE(t.draft_year,   y.draft_year)   AS draft_year,
    COALESCE(t.draft_round,  y.draft_round)  AS draft_round,
    COALESCE(t.draft_number, y.draft_number) AS draft_number,
    CASE
        WHEN y.season_stats IS NULL THEN
            ARRAY[ROW(t.season, t.gp, t.pts, t.reb, t.ast)::season_stats]
        WHEN t.season IS NOT NULL THEN
            y.season_stats || ARRAY[ROW(t.season, t.gp, t.pts, t.reb, t.ast)::season_stats]
        ELSE y.season_stats
    END AS season_stats,
    CASE
        WHEN t.season IS NOT NULL THEN
            CASE
                WHEN t.pts > 20 THEN 'star'
                WHEN t.pts > 15 THEN 'good'
                WHEN t.pts > 10 THEN 'average'
                ELSE 'bad'
            END::scoring_class
        ELSE y.scoring_class
    END AS scoring_class,
    CASE
        WHEN t.season IS NOT NULL THEN 0
        ELSE y.years_since_last_season + 1
    END AS years_since_last_season,
    COALESCE(t.season, y.current_season + 1) AS current_season
FROM today t
FULL OUTER JOIN yesterday y
    ON t.player_name = y.player_name;
```

### 3.18 Analytics without a GROUP BY [35:48–41:04]

The headline result. "Most improved player" computed from first-vs-latest array elements — no aggregation, no shuffle.

```sql
SELECT
    player_name,
    season_stats[1]                              AS first_season,
    season_stats[CARDINALITY(season_stats)]      AS latest_season,
    (season_stats[CARDINALITY(season_stats)]::season_stats).pts
    /
    CASE
        WHEN (season_stats[1]::season_stats).pts = 0 THEN 1
        ELSE (season_stats[1]::season_stats).pts
    END
FROM players
WHERE current_season = 2001
  AND scoring_class  = 'star'
ORDER BY 2 DESC;
```

Notes from the live run:

- `season_stats[1]` = first element, `season_stats[CARDINALITY(season_stats)]` = last element — Postgres array indexing is 1-based [36:11].
- Division-by-zero guard matters because some rookies had zero points their first season [37:23].
- Sample result: **Don MacLean** came out as a ~13× improvement star [38:43]. Kobe Bryant ~60%, Dirk Nowitzki and Tracy McGrady appear nearby.
- Michael Jordan is classified `star` at 2001 (he averaged 22.9 pts that year [35:18]).

Why the instructor ends the lab here:

> "One of the things that I want to really emphasize with y'all here is this query doesn't have a group by. So there's no group by — but it seems like normally you would have a group by here because you would have to have both of those and you need to subtract them or do an aggregation of some kind where you do like a min and a max and then you group by. Right — that's how you would do this. But this query has nothing. No group by. So this query is actually insanely fast. It's a very, very, very fast query. Order-by part is the slowest part of this query, but without the order-by this is like you can do this query with no shuffle. Very, very fast." [36:53]

> "This cumulative pattern that you can use is very powerful. It incrementally builds up history; it gives you access to historical analysis — like for example, if we just put in one thing in here — let's put in `scoring_class = 'star'` so that we only look at… these names are looking a little bit more common. So Tracy McGrady, Dirk Nowitzki, oh there's Kobe Bryant — so he did like 60% better. And then you see all sorts of players where you can filter it down to the current players and you can — these names all are looking very familiar now. But like that's the idea here: you can easily do historical analyses on cumulative tables and you don't have to do any shuffle, any group-bys." [39:37]

> "Because the thing is — if you don't have a group by, and everything can happen just in the map step and there's no reduce step, then this can be as parallelizable as you want it to be. Like this can be — what I call — infinitely parallelizable. So this query can be as fast as you want it to be, essentially. And so that is one of the things that can be really, really powerful in creating these queries." [40:50]

**When this pattern applies:** any first-vs-Nth (or first-vs-latest) comparison over a dimension you've already cumulated. Works whenever you can express your analytic as array indexing rather than aggregation.

---

## 4. Full end-to-end pipeline — step-by-step

Follow these in order against a fresh Postgres with `player_seasons` already loaded.

1. **Create the struct type.** (§3.2)
   ```sql
   CREATE TYPE season_stats AS (
       season INTEGER, gp INTEGER, pts REAL, reb REAL, ast REAL
   );
   ```

2. **Create the scoring class enum.** (§3.13)
   ```sql
   CREATE TYPE scoring_class AS ENUM ('star', 'good', 'average', 'bad');
   ```

3. **Create the cumulative `players` table with all seven player-level columns, the struct array, and the two enrichment columns.** (§3.14)
   ```sql
   CREATE TABLE players (
       player_name             TEXT,
       height                  TEXT,
       college                 TEXT,
       country                 TEXT,
       draft_year              TEXT,
       draft_round             TEXT,
       draft_number            TEXT,
       season_stats            season_stats[],
       scoring_class           scoring_class,
       years_since_last_season INTEGER,
       current_season          INTEGER,
       PRIMARY KEY (player_name, current_season)
   );
   ```

4. **Find the seed year.**
   ```sql
   SELECT MIN(season) FROM player_seasons;  -- 1996
   ```

5. **Seed insert — 1995 → 1996.** Run the INSERT in §3.17 with `yesterday.current_season = 1995` (empty) and `today.season = 1996`. Verify:
   ```sql
   SELECT * FROM players WHERE current_season = 1996;
   ```

6. **Cumulate year by year.** Bump both filter values (`1996→1997`, `1997→1998`, …, `2000→2001`) and re-run the same INSERT. After each run:
   ```sql
   SELECT * FROM players WHERE current_season = <year>;
   ```

7. **Sanity-check the retirement-gap case.**
   ```sql
   SELECT * FROM players
   WHERE current_season = 2001
     AND player_name = 'Michael Jordan';
   -- season_stats array has 3 elements: {1996, 1997, 2001} — the 1998–2000 gap is preserved
   -- scoring_class = 'star', years_since_last_season = 0 (active in 2001)
   ```

8. **Flatten back for downstream use.** (§3.11)
   ```sql
   WITH unnested AS (
       SELECT player_name,
              UNNEST(season_stats)::season_stats AS season_stats
       FROM players WHERE current_season = 2001
   )
   SELECT player_name, (season_stats::season_stats).*
   FROM unnested;
   ```

9. **Most-improved-stars analytic (no GROUP BY).** (§3.18)
   ```sql
   SELECT
       player_name,
       season_stats[1]                         AS first_season,
       season_stats[CARDINALITY(season_stats)] AS latest_season,
       (season_stats[CARDINALITY(season_stats)]::season_stats).pts
       / CASE WHEN (season_stats[1]::season_stats).pts = 0 THEN 1
              ELSE (season_stats[1]::season_stats).pts END AS improvement
   FROM players
   WHERE current_season = 2001
     AND scoring_class  = 'star'
   ORDER BY 2 DESC;
   ```

---

## 5. Summary — concept → when to use it

| Concept | When to use it |
|---|---|
| Struct type (`CREATE TYPE … AS (…)`) | A group of scalar fields that always travel together; first step toward array-of-struct. |
| Array-of-struct column | Collapse a temporal dimension into one row per entity while keeping full history queryable. |
| Cumulative table with `(entity, current_season)` PK | You want as-of snapshots of an entity per time period without re-scanning source history each run. |
| `today` / `yesterday` FULL OUTER JOIN | Any cumulation step that must handle new entities, continuing entities, and departed entities in one pass. |
| `COALESCE` for non-temporal columns | Columns that don't change over time — pick whichever side of the join is non-null. |
| Three-case array CASE (seed / append / carry-forward) | Building the history array while preventing NULL pollution for retired entities. |
| `COALESCE(t.time, y.current_as_of + 1)` | Advance the as-of marker even for inactive entities so they stay in every snapshot. |
| Incremental `INSERT` loop (year-by-year) | Actually executing the cumulative build — also what a production daily scheduled job looks like. |
| Explicit column list on `INSERT` (safety) | Protect against positional-insert bugs like the "is of type X but expression is of type Y" error the instructor hit live. |
| `UNNEST(array)` + `(struct::type).*` in a CTE | Exploding the cumulative table back to a flat row-per-period shape for BI/ad-hoc consumers. |
| Run-length-encoding preservation | Cumulative arrays keep an entity's temporal run contiguous — avoid shuffle-inducing joins that would destroy it. |
| `ENUM` type | Closed categorical vocabulary with type-level validation (e.g. `scoring_class`). |
| `years_since_last_season` pattern | Recency metric — `0` when active, `+1` per inactive period, resets on return. |
| `scoring_class` carry-forward | Classify on new data; carry yesterday's class forward for retirees so they retain their last known category. |
| Analytics via `array[1]` / `array[cardinality(…)]` | First-vs-latest comparisons with **no GROUP BY, no shuffle** — infinitely parallelizable map-only queries. |
