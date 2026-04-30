# Testing Apache Spark Jobs in CI/CD

**Source:** [Unit/Integration Testing Apache Spark — DataExpert.io Free Boot Camp](https://youtu.be/QH1339Fy40Y) — Data with Zach (68:58)
**Method:** Native English captions + tesseract OCR over **1034 sampled frames (1 every 4 seconds)** — 695 distinct slide-states. Slide bullets reproduced verbatim. The lab portion from ~41:40 onward is live-coded Python + pytest; code blocks below are reconstructed from OCR-readable stable states and cross-checked against the spoken transcript.

## What this course covers

From the opening slide ([00:08]), verbatim:

> **Unit/Integration Testing**

Instructor's framing [00:05]:
> "In this course we're going to be covering all of the things you need to know to test your pipelines in development. Too many quality errors are caught in production, or even later in a dashboard. We're going to be talking about how to unit test and integration test your Spark pipelines so that you catch the errors in development before you deploy to production."

---

## 1. Where quality bugs can be caught

### 1.1 The slide (verbatim, [00:44])

> **Where can you catch quality bugs?**
> - **In development (best case)**
> - In production, but not showing up in tables (still good)
> - In production, in production tables (terrible and destroys trust)

### 1.2 The three scenarios

**Dev (best case)** — the bug never existed from anyone else's perspective:
> "The bug never surfaced to anyone... you don't have to talk about the bug, you don't have to do a postmortem about the bug — you can just fix it in development and be on your merry way. I love catching bugs in development because that just means it's one less bug in production." [00:58]

**Production, caught by write-audit-publish** — staging table gets audited before the switch; publish is blocked if audits fail. Painful but contained [01:35].

**Production, in live tables** — the analyst finds it first. Worst case.

### 1.3 The worst-case slide (verbatim, [08:04])

> **Data analyst finds bugs in production and yells at you**
> - Ruins trust
> - Ruins mood
> - Nobody wins

---

## 2. How to catch bugs in dev (slide at [04:16])

> **How do you catch bugs in dev?**
> - Unit tests and integration tests of your pipelines!

## 3. How to catch bugs in production (slide at [07:12])

> **How do you catch bugs in production?**
> - Use the write-audit-publish pattern!

---

## 4. Why software engineering has higher quality standards than data engineering

### 4.1 The slide (verbatim, [11:24])

> **Software engineering has higher quality standards than data engineering!**
> - **Why?**
> - **Risks**
>   - Server going down bigger impact than pipeline delay
>   - Frontend being non-responsive stops the business too
> - **Maturation**
>   - Software engineering is a more mature field
>   - Test-driven development and behavior-driven development are new in data engineering
> - **Talent**
>   - Data engineers come from a much more diverse background than SWEs

### 4.2 How data engineering becomes riskier (slide at [16:28])

> **How will data engineering become riskier**
> - Data delays impact machine learning
>   - Every day that notification ML was behind resulted in a ~10% drop in effectiveness and click through rates
> - Data quality bugs impact experimentation
> - As trust rises in data, risk rises too

### 4.3 Why most orgs miss the mark (slide at [20:52])

> **Why do most organizations miss the mark on data engineering quality?**
> - **When I worked at Facebook**
>   - I didn't write a data quality check or unit test in my first 18 months on the job
> - **What's happening here?**
>   - Data analytics doesn't have a culture of automated excellence
>   - "This chart looks weird" is enough for an alarming number of analytics organizations

---

## 5. The business-velocity / sustainability tradeoff

Slide at [24:12]:

> **The tradeoff between business velocity and sustainability**
> - Business wants answers fast
> - Engineers don't want to die from a mountain of tech debt
> - **Who WINS?**
> - Depends on the strength of your engineering leaders and how much you push back!
> - Don't cut corners to go faster in a more sustainable fashion!

---

## 6. DATA ENGINEERING IS ENGINEERING

Slide at [27:36]:

> **DATA ENGINEERING IS ENGINEERING**

### 6.1 Data engineering capability standards will increase over time (slide at [29:00])

> **Data engineering capability standards will increase over time**
> - **Latency**
>   - Solved with streaming pipelines and microbatch pipelines
> - **Quality**
>   - Solved with best practices and frameworks like Great Expectations
> - **Completeness**
>   - Solved with communication with domain experts
> - **Ease-of-access and usability**
>   - Solved by data products and proper data modeling

---

## 7. How to do data engineering with a software engineering mindset

### 7.1 The slide (verbatim, [34:08])

> **How to do data engineering with a software engineering mindset**
> - Code is 90% read by humans and 10% executed by machines
> - Silent failures are your enemy
> - Loud failures are your friend
> - Fail the pipeline when bad data is introduced
> - Loud failures are accomplished by testing and CI/CD

### 7.2 More software-engineering mindset (slide at [37:48])

> **How to do data engineering with a software engineering mindset**
> - DRY code and YAGNI principles
>   - SQL and DRY are very combative
> - Design documents are your friend
> - Care about efficiency
>   - Data structures and algorithms
>   - Understanding JOIN and shuffle

### 7.3 Should data engineers learn SWE best practices? (slide at [39:08])

> **Should data engineers learn software engineering best practices?**
> - **Short answer, YES!**
> - LLMs and other things will make the analytics and SQL layer of data engineering job more susceptible to automation
> - If you don't want to learn these things
>   - **GO INTO ANALYTICS ENGINEERING**

Key framing [40:27]:
> "LLMs are going to be better at the analytics and SQL layer of the pipeline than they are going to be at other pieces — like the testing and the optimization layers. That stuff is going to take LLMs a little bit longer to figure out because it's more nuanced and it really does depend on the data shape. Learning this stuff is how you can really kind of fend off the LLM's ability to automate your job."

---

## 8. The lab — PySpark testing with pytest + chispa

The rest of the course [41:40 onward] is live-coded against the `data-engineer-handbook` repo, in the `bootcamp/materials/3-spark-fundamentals` folder (or `3-infrastructure-track-data-quality` in a slightly different cut).

### 8.1 Setup

Dependencies (in `requirements.txt`):
- `chispa` — DataFrame equality assertions for PySpark
- `pytest` — the test runner
- `pyspark`, `pyspark-sql`

```bash
git clone <repo-url>
cd bootcamp/materials/3-spark-fundamentals
pip3 install -r requirements.txt

# Run all tests
python3 -m pytest
# Or, equivalent once installed:
pytest
```

Expected output on a clean repo [47:00]:

```
test session starts
platform darwin -- Python 3.8.3, pytest-7.3.1, pluggy-1.0.0
rootdir: /Users/zachwilson/Documents/code/bootcamp/3-infrastructure-track-data-quality
plugins: celery-4.4.2
collected 2 items

src/tests/test_monthly_user_site_hits.py .                          [ 50%]
src/tests/test_player_scd.py .                                      [100%]

2 passed in 10.29s
```

### 8.2 Repo layout

- `src/jobs/` — actual Spark jobs (one file per pipeline)
- `src/tests/` — pytest tests, one file per job
- `src/tests/conftest.py` — shared pytest fixtures (notably the `spark` fixture)

---

## 9. The testability pattern — split transformation from I/O

**The single most important idea in the lab** [44:00]:

> "One of the things that you can do to make Spark jobs more testable is you create another function outside of where you build and write that just does the transformation logic. Because if you do that, then in your test code you can test just the transformation logic. We don't probably need to test if the Spark session is created or if the data was written out — the main thing we want to test 99 times out of 100 is just 'does the logic work?'"

### 9.1 The pattern (job file)

```python
# src/jobs/players_scd_job.py
from pyspark.sql import SparkSession

query = """
WITH streak_started AS (
    SELECT player_name,
           current_season,
           scoring_class,
           LAG(scoring_class, 1) OVER
               (PARTITION BY player_name ORDER BY current_season) <> scoring_class
             OR LAG(scoring_class, 1) OVER
               (PARTITION BY player_name ORDER BY current_season) IS NULL
               AS did_change
    FROM players
),
streak_identified AS (
    SELECT
        player_name,
        scoring_class,
        current_season,
        SUM(CASE WHEN did_change THEN 1 ELSE 0 END)
            OVER (PARTITION BY player_name ORDER BY current_season) AS streak_identifier
    FROM streak_started
),
aggregated AS (
    SELECT
        player_name,
        scoring_class,
        streak_identifier,
        MIN(current_season) AS start_date,
        MAX(current_season) AS end_date
    FROM streak_identified
    GROUP BY 1, 2, 3
)
SELECT player_name, scoring_class, start_date, end_date
FROM aggregated
"""


def do_player_scd_transformation(spark, dataframe):
    """Pure function: input DataFrame -> output DataFrame. Testable."""
    dataframe.createOrReplaceTempView("players")
    return spark.sql(query)


def main():
    """I/O wrapper: not tested."""
    spark = SparkSession.builder \
        .master("local") \
        .appName("players_scd") \
        .getOrCreate()

    output_df = do_player_scd_transformation(spark, spark.table("players"))
    output_df.write.mode("overwrite").insertInto("players_scd")
```

The `do_*_transformation(spark, dataframe) -> DataFrame` shape is the contract. Every test asserts on what this function returns — nothing else.

### 9.2 Why it works

- No reading from real tables — the test passes the input DataFrame in directly.
- No writing to real tables — the test just gets the DataFrame back.
- The `SparkSession` comes from a fixture, so tests share one session across the whole suite (fast).
- The transformation is a **pure function of its inputs**, which is the only thing that matters for correctness testing.

---

## 10. Writing the tests — namedtuples as fixtures

The lab uses Python `namedtuple`s to define clean typed fixtures. They're far more readable than raw dicts, they auto-provide `__repr__` for failure messages, and they round-trip cleanly through `spark.createDataFrame()`.

### 10.1 Test 1: SCD generation (`test_player_scd.py`)

```python
# src/tests/test_player_scd.py
from collections import namedtuple
from ..jobs.players_scd_job import do_player_scd_transformation
from chispa.dataframe_comparer import assert_df_equality

PlayerSeason = namedtuple("PlayerSeason", "player_name current_season scoring_class")
PlayerScd    = namedtuple("PlayerScd",    "player_name scoring_class start_date end_date")


def test_scd_generation(spark):
    source_data = [
        PlayerSeason("Michael Jordan", 2001, 'Good'),
        PlayerSeason("Michael Jordan", 2002, 'Good'),
        PlayerSeason("Michael Jordan", 2003, 'Bad'),
        PlayerSeason("Someone Else",   2003, 'Bad')
    ]
    source_df = spark.createDataFrame(source_data)

    actual_df = do_player_scd_transformation(spark, source_df)

    expected_data = [
        PlayerScd("Michael Jordan", 'Good', 2001, 2002),
        PlayerScd("Michael Jordan", 'Bad',  2003, 2003),
        PlayerScd("Someone Else",   'Bad',  2003, 2003)
    ]
    expected_df = spark.createDataFrame(expected_data)

    assert_df_equality(actual_df, expected_df, ignore_nullable=True)
```

**What this test proves:**
- Michael Jordan's two consecutive "Good" seasons collapse into a single SCD row (2001-2002).
- The moment his scoring_class changes to "Bad" (2003), a new SCD row starts.
- A second player with an unrelated scoring_class history is handled correctly (no cross-contamination from the window function).

### 10.2 Test 2: Monthly site hits (`test_monthly_user_site_hits.py`)

```python
# src/tests/test_monthly_user_site_hits.py
from collections import namedtuple
from ..jobs.monthly_user_site_hits_job import do_monthly_user_site_hits_transformation
from chispa.dataframe_comparer import assert_df_equality

MonthlySiteHit = namedtuple(
    "MonthlySiteHit",
    "month_start hit_array date_partition"
)
MonthlySiteHitsAgg = namedtuple(
    "MonthlySiteHitsAgg",
    "month_start num_hits_first_day num_hits_second_day num_hits_third_day"
)


def test_monthly_site_hits(spark):
    new_month_start = "2023-04-01"
    ds = new_month_start

    input_data = [
        # Make sure basic case is handled gracefully
        MonthlySiteHit(
            month_start=ds,
            hit_array=[0, 1, 3],
            date_partition=ds
        ),
        MonthlySiteHit(
            month_start=ds,
            hit_array=[1, 2, 3],
            date_partition=ds
        ),
    ]
    input_df = spark.createDataFrame(input_data)

    actual_df = do_monthly_user_site_hits_transformation(spark, input_df)

    expected_data = [
        MonthlySiteHitsAgg(
            month_start=ds,
            num_hits_first_day=1,
            num_hits_second_day=3,
            num_hits_third_day=6,
        )
    ]
    expected_df = spark.createDataFrame(expected_data)

    assert_df_equality(actual_df, expected_df, ignore_nullable=True)
```

The underlying transformation uses `COALESCE(hit_array[N], 0)` to safely sum positional values in the hit array:

```sql
-- excerpt from src/jobs/monthly_user_site_hits_job.py
SELECT
    month_start,
    SUM(COALESCE(hit_array[0], 0)) AS num_hits_first_day,
    SUM(COALESCE(hit_array[1], 0)) AS num_hits_second_day,
    SUM(COALESCE(hit_array[2], 0)) AS num_hits_third_day
FROM monthly_user_site_hits
WHERE date_partition = '{ds}'
GROUP BY month_start
```

### 10.3 Test 3: Team vertex generation with dedup (`test_team_vertex_job.py`)

This one's the most interesting — it's the test the instructor builds **live** in the lab [56:00–66:00], including watching it fail and iterating.

```python
# src/tests/test_team_vertex_job.py
from collections import namedtuple
from ..jobs.team_vertex_job import do_team_vertex_transformation
from chispa.dataframe_comparer import assert_df_equality

TeamVertex = namedtuple("TeamVertex", "identifier type properties")
Team = namedtuple(
    "Team",
    "team_id abbreviation nickname city arena yearfounded"
)


def test_vertex_generation(spark):
    input_data = [
        Team(1, "GSW", "Warriors",     "San Francisco", "Chase Center", 1900),
        # Second row with the same team_id — the transformation should dedup it.
        Team(1, "GSW", "Bad Warriors", "San Francisco", "Chase Center", 1900),
    ]
    input_dataframe = spark.createDataFrame(input_data)

    actual_df = do_team_vertex_transformation(spark, input_dataframe)

    expected_output = [
        TeamVertex(
            identifier=1,
            type='team',
            properties={
                'abbreviation':  'GSW',
                'nickname':      'Warriors',
                'city':          'San Francisco',
                'arena':         'Chase Center',
                'year_founded':  '1900',   # cast to string — see §11.3
            }
        )
    ]
    expected_df = spark.createDataFrame(expected_output)

    assert_df_equality(actual_df, expected_df, ignore_nullable=True)
```

And the job being tested:

```python
# src/jobs/team_vertex_job.py
from pyspark.sql import SparkSession

query = """
WITH teams_deduped AS (
    SELECT *,
           ROW_NUMBER() OVER(PARTITION BY team_id ORDER BY team_id) AS row_num
    FROM teams
)
SELECT
    team_id AS identifier,
    'team' AS `type`,
    map(
        'abbreviation', abbreviation,
        'nickname',     nickname,
        'city',         city,
        'arena',        arena,
        'year_founded', CAST(yearfounded AS STRING)
    ) AS properties
FROM teams_deduped
WHERE row_num = 1
"""


def do_team_vertex_transformation(spark, dataframe):
    dataframe.createOrReplaceTempView("teams")
    return spark.sql(query)
```

---

## 11. Three failure modes the instructor hit live — and how he fixed them

This section is the *actual* lesson of the lab. The test-driven workflow is: write the test → run it → read the error → fix either the test or the job → re-run. Each failure teaches you something about Spark semantics that you would otherwise never notice.

### 11.1 `ROW_NUMBER() OVER` requires an `ORDER BY` in Spark [60:29]

First failure:
```
window function row_number requires window to be ordered
```

In Postgres, `ROW_NUMBER() OVER (PARTITION BY team_id)` is valid — ordering is optional. **Spark requires `ORDER BY`** in the window spec:

```sql
-- WRONG (Postgres-friendly, Spark-hostile)
ROW_NUMBER() OVER (PARTITION BY team_id) AS row_num

-- RIGHT
ROW_NUMBER() OVER (PARTITION BY team_id ORDER BY team_id) AS row_num
```

Order by the partition key if you don't care about which of the duplicates wins — the point is just to get deterministic dedup.

### 11.2 `struct(...)` vs `map(...)` schema mismatch [61:35]

Second failure from `chispa`:
```
chispa.schema_comparer.SchemasNotEqualError:
    StructField('properties', StructType(...), True)  vs  StructField('properties', MapType(StringType, StringType, True), True)
```

The Spark SQL function `struct('abbreviation', abbreviation, 'nickname', nickname, ...)` returns a `STRUCT<abbreviation:STRING, nickname:STRING, ...>`. The Python test used a `dict` for `properties`, which `createDataFrame` inferred as `MAP<STRING, STRING>`. Struct ≠ Map at schema level, even if the contents look identical.

**Fix:** use `map()` in SQL instead of `struct()`:

```sql
-- WRONG (produces a StructType)
struct('abbreviation', abbreviation, 'nickname', nickname, ...)

-- RIGHT (produces a MapType)
map('abbreviation', abbreviation, 'nickname', nickname, ...)
```

**But then** — `map(k, v, k, v, ...)` requires **all values to be the same type**. `abbreviation` is a STRING but `yearfounded` is a `LONG`. So either cast everything to string in SQL, or drop `yearfounded` from the map. The instructor chose to cast:

```sql
map(
    'abbreviation', abbreviation,
    ...,
    'year_founded', CAST(yearfounded AS STRING)
)
```

### 11.3 `nullable` mismatch between expected and actual [64:18]

Third failure:
```
StructField('type', StringType(), False)  vs  StructField('type', StringType(), True)
```

A literal `'team' AS type` in Spark SQL has `nullable = false` (it's a literal — it can't be null). But the Python `TeamVertex` namedtuple's `type` field was inferred as `nullable = true` by `createDataFrame`.

**Fix:** pass `ignore_nullable=True` to `assert_df_equality`:

```python
assert_df_equality(actual_df, expected_df, ignore_nullable=True)
```

Instructor's reaction [65:37]:
> "Sometimes you just don't Google stuff. Ignore nullable — there we go. We want to change this to true. Now if we run this we should get a pass."

### 11.4 Key naming typo [66:37]

Fourth issue: the job produced the key `'year_founded'` (with an underscore) and the test expected `'yearfounded'` (no underscore) — or vice versa. The `chispa` row-equality error surfaced this.

**Fix:** normalize the key names. The instructor ultimately kept `'year_founded'` in both, reasoning that `yearfounded` was a historical oddity of the source CSV.

---

## 12. The full TDD loop demonstrated in the lab

The instructor does this entire loop live in ~6 minutes [60:00 → 66:50]:

```
1. Write failing test with namedtuple fixture
2. Run pytest
3. Read the error
4. Fix EITHER the test OR the job
5. Re-run pytest
6. Repeat until green
```

Each iteration surfaces a real Spark semantic you wouldn't notice any other way — `ORDER BY` requirement, struct-vs-map schema coupling, value-type homogeneity in `map()`, nullable inference from Python inputs. **These aren't bugs in the test framework — they're real gotchas that would have shipped to production without the test suite.**

Instructor's framing [62:57]:
> "The idea here is we're trying to iterate and we're doing test-driven development right now. I'm hoping y'all see the value here in that we can actually both test our code and make sure that it's running, a lot of times."

---

## 13. Summary — pattern → when to use it

| Pattern | When to use it |
|---|---|
| **Split `do_X_transformation(spark, df)` from `main()`** | Every Spark job that you want testable. The I/O stays in `main()`; the logic goes in the pure function. |
| **`namedtuple`-based fixtures** | All Spark tests. Type-safe input/output, clean `__repr__`, round-trips through `createDataFrame`. |
| **`chispa.dataframe_comparer.assert_df_equality`** | Comparing actual vs expected DataFrames. Don't roll your own. |
| **`ignore_nullable=True`** | Default on unless the nullability of a specific column is part of the contract you want to enforce. |
| **`ROW_NUMBER() OVER (PARTITION BY x ORDER BY x)`** | Dedup by a key in Spark when you don't care which row wins. The `ORDER BY` is required even when semantically pointless. |
| **`map()` over `struct()`** | When the output schema needs to match a Python `dict` input fixture. Cast all values to a single type. |
| **`CAST(col AS STRING)` inside `map()`** | When source types are heterogeneous but you need a uniform value type for the map. |
| **`python3 -m pytest` (over bare `pytest`)** | Makes sure you're using the right Python + sys.path. Safer default. |
| **Run all tests on every PR (CI/CD)** | This is the whole point. Bugs caught in CI/CD never reach production. |
| **Write-audit-publish for bugs that slip through** | Production-side safety net. Audits fail → publish blocked → you investigate before the data hits the live table. |

---

## Pitfalls the instructor called out

- **Notebook-only development hides bugs.** Test-drive your transformations outside the notebook before deploying. [02:32 in HP Spark — still relevant here]
- **SQL and DRY don't mix well.** Accept repetition in SQL; don't over-abstract it. [37:48]
- **"This chart looks weird" is not a quality gate.** Build automated data quality checks instead. [21:27]
- **Don't test the `SparkSession` builder or the `write.insertInto` step.** Test the transformation logic. Almost all bugs live there. [44:00]
- **Spark requires `ORDER BY` in window functions where Postgres doesn't.** Common Postgres→Spark porting bug. [60:29]
- **`struct()` and `map()` produce different Spark types** even for identical key-value content. Match the one `createDataFrame` will infer from your Python fixture — usually `map()` if the fixture uses a `dict`. [61:35]
- **`map(k, v, k, v, ...)` requires all values to be the same type.** Cast aggressively. [62:26]
- **Python-defined DataFrames have `nullable=True` everywhere by default;** Spark SQL literals have `nullable=False`. Use `ignore_nullable=True` or you'll chase your tail. [64:18]
- **LLMs won't save you on testing and optimization.** The SQL layer will get automated faster than the testing layer. Learn the tests. [40:27]

---

**End of lab at 68:31.** The instructor ends by noting the SCD and cumulative-table homework exercises in the repo will stretch these patterns further — in particular, tests with **two** input DataFrames (for cumulative joins) introduce left-join / right-join / null-matching edge cases that single-input tests don't exercise.
