---
title: "SQL vs Big Data Systems"
tags:
  - bda
  - sql
  - comparative-analytics
  - spark
  - mapreduce
date: 2026-05-03
related:
  - "[[MapReduce-Programming-Model]]"
  - "[[Apache-Spark-and-RDD]]"
  - "[[MongoDB-and-NoSQL]]"
  - "[[Hadoop-Ecosystem]]"
source-count: 2
---

# SQL vs Big Data Systems

## What it is

SQL (Structured Query Language) is the standard language for querying relational databases. It provides a declarative interface — you describe *what* data you want, not *how* to retrieve it — and the database engine's query planner decides the execution strategy. SQL excels at structured data with well-defined schemas, complex multi-table relationships, and transactional integrity.

Big data systems like Hadoop MapReduce and Apache Spark are designed for a different regime: datasets so large that a single machine cannot store or process them, data arriving faster than a relational database can ingest it, or data that is too heterogeneous to fit a fixed relational schema. These systems process data in parallel across distributed clusters.

The critical tension explored in CMP604 Lab 09 is not "which is better" but "which is appropriate for which problem." Both SQL and big data systems can answer the same analytical questions about the IPL dataset — but the implementation complexity, verbosity, scalability, and performance characteristics differ dramatically between them. Understanding these trade-offs is core to designing real-world data architecture.

## How it works

**SQL strengths for analytics:**

SQL's **window functions** are powerful for analytical queries. `RANK() OVER (PARTITION BY ...)` computes rankings within groups without collapsing rows (unlike GROUP BY which reduces rows to one per group). This is the natural way to express "top 5 batsmen per season":

```sql
SELECT season, batsman, runs, rnk
FROM (
  SELECT season, batsman, SUM(total_runs) AS runs,
  RANK() OVER (PARTITION BY season ORDER BY SUM(total_runs) DESC) AS rnk
  FROM deliveries d JOIN matches m ON d.match_id = m.match_id
  GROUP BY season, batsman
) ranked
WHERE rnk <= 5;
```

**Conditional aggregation** with `CASE WHEN` eliminates the need for multiple self-joins:
```sql
SELECT team1 AS team,
  COUNT(CASE WHEN winner = team1 THEN 1 END) AS home_wins,
  COUNT(CASE WHEN winner = team2 THEN 1 END) AS away_wins
FROM matches GROUP BY team1;
```

**UNION ALL** stacks results from multiple queries into a single result set — useful for combining "home wins" and "away wins" perspectives per team.

**SQL limitations at scale:**

1. **Single-node execution:** Standard relational databases execute queries on one machine. For large datasets, the query planner has access to CPU and RAM of only that machine. Even with indexing and query optimisation, processing hundreds of millions of rows hits hard memory and CPU limits.

2. **Verbosity for complex analytics:** SQL becomes unwieldy for multi-step computations. The momentum shift analysis (finding matches where the team with fewer runs after 10 overs wins) requires a self-join on `deliveries`, two subqueries, and careful NULL handling — code that would be more naturally expressed as a sequence of Spark transformations.

3. **No iterative computation:** SQL has no built-in support for iterative algorithms. Running 100 gradient descent steps (machine learning training) in SQL requires 100 separate queries — impossible to express as a single SQL statement. Spark handles this naturally with a loop of RDD transformations.

**Spark equivalents for each SQL construct:**

| SQL | Spark RDD / PySpark |
|-----|---------------------|
| `FROM deliveries` | `sc.textFile("deliveries.csv")` |
| `WHERE over BETWEEN 1 AND 6` | `.filter(lambda x: int(x[5]) <= 6)` |
| `GROUP BY season, batsman` | `.reduceByKey(lambda a, b: a + b)` |
| `JOIN matches ON match_id` | `.join(match_season)` |
| `RANK() OVER (PARTITION BY season)` | `.groupByKey().mapValues(lambda v: sorted(v, ...)[:5])` |
| `ORDER BY runs DESC LIMIT 10` | `.sortBy(lambda x: -x[1]).take(10)` |

**Quantitative comparison from Lab 09:**

The observation table records query length (lines of code), number of joins, execution time, difficulty level (1–5), and Spark equivalent complexity for each of the 5 problems. Key insight: SQL queries for P1 (top batsmen) require ~15 lines and 1 join; equivalent Spark code requires ~10 lines but involves `.join()`, `.reduceByKey()`, `.groupByKey()`, and `.mapValues()` — more operations but each individually simpler. For P5 (momentum shift), the SQL self-join approach becomes very verbose and slow at scale, while Spark's window-based approach is more natural.

**When to use which:**

| Choose SQL | Choose Spark/MapReduce |
|------------|----------------------|
| Dataset fits in one machine's RAM | Dataset spans terabytes across a cluster |
| Fixed, well-defined schema | Semi-structured or schema-on-read data |
| Complex multi-table JOINs | Iterative algorithms (ML) |
| ACID transactions required | Near-real-time stream processing |
| Team has strong SQL expertise | Batch analytics on HDFS data |
| Low infrastructure cost priority | Speed/scalability is critical |

## Why it matters

The SQL vs Big Data comparison matters because architectural decisions about which system to use have enormous consequences for cost, complexity, and capability. A team that tries to run billion-row analytics on a single PostgreSQL instance will face multi-hour query times and frequent out-of-memory errors. A team that moves all their 10,000-row reporting queries to Spark will pay massive infrastructure costs for no performance benefit.

Lab 09's final reflection question — "Would you implement IPL analytics on 1 TB data using SQL?" — is designed to provoke this intuition. The answer reveals the core insight: SQL is appropriate for the 10 GB IPL dataset on a modern laptop, but a 1 TB dataset requires distributed processing. The choice is not philosophical — it is determined by data volume, query complexity, and infrastructure constraints.

Understanding both systems also makes you a more effective data engineer: Spark SQL lets you write SQL-like syntax that executes in a distributed Spark engine, bridging the two worlds. Hive on Hadoop translates SQL queries into MapReduce jobs. The conceptual boundaries between "SQL" and "Big Data" are increasingly blurred by modern systems.

## Concrete examples

**Example 1: P1 — Top 5 Batsmen per Season**
SQL approach uses a subquery with `RANK() OVER (PARTITION BY season)` to assign per-season rankings, then filters `WHERE rnk <= 5`. This is concise (under 15 lines) and reads naturally. The Spark equivalent (`combineByKey` + `mapValues(sorted[:5])`) achieves the same result but requires understanding RDD transformations and how to express partitioned sorting without a dedicated `RANK` function.

**Example 2: P4 — Home vs Away Win Analysis**
SQL uses `UNION ALL` to stack home-win and away-win counts from two separate subqueries:
```sql
SELECT team1 AS team, COUNT(*) AS home_wins, 0 AS away_wins
FROM matches WHERE winner = team1 GROUP BY team1
UNION ALL
SELECT team2 AS team, 0, COUNT(*)
FROM matches WHERE winner = team2 GROUP BY team2
```
The Spark equivalent in Lab 08's `ipl_analysis.py` uses `flatMap` to emit both home and away records per match in a single pass, then `reduceByKey` to aggregate. The Spark version is more efficient (single scan of matches) but less readable to a SQL-native developer.

**Example 3: P5 — Momentum Shift Analysis**
SQL requires a self-join: join `deliveries` against itself once for innings 1 and once for innings 2, then compute `run_diff`:
```sql
SELECT a.match_id, a.innings_runs AS inn1_runs, b.innings_runs AS inn2_runs
FROM (SELECT match_id, SUM(total_runs) AS innings_runs FROM deliveries WHERE inning=1 GROUP BY match_id) a
JOIN (SELECT match_id, SUM(total_runs) AS innings_runs FROM deliveries WHERE inning=2 GROUP BY match_id) b
ON a.match_id = b.match_id
ORDER BY ABS(inn1_runs - inn2_runs) DESC;
```
Lab 09 notes this "is verbose and slow in SQL; Spark handles it more naturally with window operations." The Spark version filters, groups, joins with a winners RDD, and applies a `find_momentum()` function in a single chain — no self-join needed.

## Evidence from sources

Lab 09 (SQL vs Big Data Systems) provides direct comparison: "SQL executes on a single node; for large datasets this becomes a bottleneck as all computation is limited to one machine's memory and CPU." And: "Hadoop MapReduce can scale horizontally — adding more nodes improves throughput linearly. The tradeoff is verbosity: a simple GROUP BY + ORDER BY in SQL can require 30–50 lines of Java MapReduce code."

On Spark's advantage: "Spark's DataFrame API mirrors SQL syntax but executes in a distributed manner — ideal for large-scale analytics. Complex operations like momentum analysis or rolling aggregates that are awkward in SQL are naturally expressed as Spark transformations."

Lab 08 (Spark exercise) frames the business decision: "Choose Apache Spark if: You need real-time insights, are running iterative machine learning models, or want a unified engine for streaming and batch tasks. Choose MapReduce if: You are doing large-scale batch processing where speed isn't critical and you want to keep infrastructure costs low by using standard disk storage."

> "SQL is not preferred for distributed analytics. Relational databases do not distribute computation across multiple nodes by default."
> — BDA_Lab_09_Manual.docx, Theory section

## Connections to other concepts

- [[MapReduce-Programming-Model]] — MapReduce can express any SQL analytical query but requires 10–50× more code; it trades readability for scalability
- [[Apache-Spark-and-RDD]] — Spark RDDs provide a middle ground: distributed like MapReduce, but more concise; Spark SQL/DataFrames add SQL syntax on top
- [[MongoDB-and-NoSQL]] — MongoDB's aggregation pipeline is an alternative to both SQL and Spark for document-based analytics

## Common misconceptions

- **Misconception:** Spark SQL replaces traditional SQL databases.
  **Reality:** Spark SQL is optimised for analytical queries (OLAP) on large datasets. It lacks the ACID transaction guarantees, row-level locking, and write optimisations of relational databases needed for transactional workloads (OLTP). They serve different purposes.

- **Misconception:** SQL window functions are only available in advanced databases.
  **Reality:** All major modern relational databases (PostgreSQL, MySQL 8+, SQL Server, SQLite 3.25+) support window functions. They have been in the SQL standard since SQL:2003. The Lab 09 queries using `RANK() OVER (PARTITION BY ...)` run on SQLite.

- **Misconception:** You must choose between SQL and Spark.
  **Reality:** Modern data architectures use both together. Raw data lands in HDFS or cloud object storage, Spark or MapReduce processes it into curated datasets, and those datasets are made available via SQL interfaces (Hive, Presto, BigQuery, Redshift) for analysts who are more comfortable with SQL than Python.

## Questions to explore

- How does Apache Hive translate SQL queries into MapReduce or Spark jobs under the hood?
- What is Spark SQL's Catalyst optimizer, and how does it improve on raw RDD performance for query-like workloads?
- When would you choose Presto/Trino (interactive SQL over HDFS) over Spark SQL for analytics?
