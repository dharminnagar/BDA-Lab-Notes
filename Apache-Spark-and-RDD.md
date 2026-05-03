---
title: "Apache Spark and RDD"
tags:
  - bda
  - spark
  - rdd
  - in-memory-processing
date: 2026-05-03
related:
  - "[[DAG-in-Spark]]"
  - "[[MapReduce-Programming-Model]]"
  - "[[Hadoop-Ecosystem]]"
  - "[[HDFS-Architecture]]"
source-count: 4
---

# Apache Spark and RDD

## What it is

Apache Spark is an open-source, unified distributed computing engine for large-scale data processing. It was originally developed at UC Berkeley's AMPLab and is now maintained by the Apache Software Foundation. Spark's defining characteristic is **in-memory processing**: rather than writing intermediate results to disk after every operation (as Hadoop MapReduce does), Spark keeps data in RAM across the cluster, enabling iterative algorithms, interactive queries, and real-time stream processing at speeds up to 100× faster than MapReduce for in-memory workloads.

Spark is "unified" because it provides a single engine for multiple workloads: batch processing, SQL queries (Spark SQL), real-time streaming (Spark Streaming / Structured Streaming), machine learning (MLlib), and graph computation (GraphX) — all in one framework with a consistent API. This contrasts with the Hadoop ecosystem where each workload type (Hive for SQL, Storm for streaming, Mahout for ML) required a separate system.

The core data abstraction that makes Spark's in-memory model possible is the **RDD (Resilient Distributed Dataset)** — an immutable, distributed, fault-tolerant collection of objects that can be operated on in parallel. Everything in Spark, including DataFrames and Datasets, is built on top of RDDs internally.

## How it works

**RDD (Resilient Distributed Dataset)** has four key properties:

1. **Immutable:** Once created, an RDD cannot be modified. Transformations produce new RDDs; the original is unchanged. This immutability is what enables safe parallel reads without synchronisation overhead and is the foundation of Spark's fault-tolerance model.

2. **Distributed:** An RDD is partitioned across multiple nodes in the cluster. Each partition is a logical chunk of the data. The number of partitions determines the degree of parallelism — one task per partition per stage.

3. **Fault-tolerant via lineage:** Spark does not replicate RDD data by default. Instead, it records the sequence of transformations used to create each RDD (the lineage or DAG). If a partition is lost (due to a node failure), Spark recomputes only that partition by replaying the relevant portion of the lineage from the last stable point.

4. **Lazy evaluation:** Transformations on RDDs are not executed when they are defined. Spark builds a logical plan (the DAG) and only triggers computation when an **action** is called. This allows the optimizer to combine multiple operations into efficient pipeline stages.

**Transformations vs Actions:**

- **Transformations** are lazy operations that produce a new RDD. They are not executed until an action is called. Examples: `map()`, `filter()`, `flatMap()`, `reduceByKey()`, `groupByKey()`, `join()`, `sortBy()`.
  - *Narrow transformations* (no shuffle): each input partition maps to exactly one output partition. Examples: `map()`, `filter()`, `union()`. These can be pipelined within a single stage.
  - *Wide transformations* (shuffle required): data from multiple input partitions is combined into output partitions. Examples: `reduceByKey()`, `groupByKey()`, `join()`, `sortBy()`. Wide transformations create stage boundaries in the DAG.

- **Actions** trigger computation and either return data to the driver or write it to storage. Examples: `collect()`, `count()`, `take(n)`, `saveAsTextFile()`, `first()`.

**Caching and Persistence:**
By default, Spark recomputes an RDD from scratch every time an action triggers it. For RDDs used multiple times, this is wasteful. Caching stores the RDD in memory:
- `cache()` — stores in memory only (MEMORY_ONLY). Fastest but evicted if memory is insufficient.
- `persist(StorageLevel)` — configurable: `MEMORY_ONLY`, `MEMORY_AND_DISK`, `DISK_ONLY`. `MEMORY_AND_DISK` is safer for large RDDs that may not fit entirely in RAM.

**Why `reduceByKey()` beats `groupByKey()`:** `reduceByKey()` performs partial aggregation on each partition *before* the shuffle, reducing the volume of data transferred across the network. `groupByKey()` shuffles all raw values first, then aggregates — much more expensive for large datasets.

**PySpark setup** (from Lab 08):
```python
from pyspark import SparkContext
sc = SparkContext('local[*]', 'AppName')
rdd = sc.textFile("hdfs://localhost:9000/input/file.txt")
counts = rdd.flatMap(lambda line: line.split(" ")) \
            .map(lambda word: (word, 1)) \
            .reduceByKey(lambda a, b: a + b)
counts.saveAsTextFile("hdfs://localhost:9000/output/")
```

The Spark UI at `http://localhost:4040` shows jobs, stages, tasks, and DAG visualisations in real time.

## Why it matters

Spark solved MapReduce's two biggest problems: speed and versatility. MapReduce's disk-based shuffle made it 10–100× slower than necessary for iterative algorithms like machine learning (which requires many passes over the same data). MapReduce was also a specialised tool — you needed separate systems for SQL, streaming, and ML. Spark replaced this fragmented ecosystem with a single unified engine.

The practical impact is enormous. A machine learning model that required hours to train with MapReduce can be trained in minutes with Spark. Interactive data exploration that required waiting for batch jobs now feels responsive. This speed difference enabled entirely new categories of big data applications — real-time recommendation systems, fraud detection, and interactive analytics dashboards — that simply were not feasible with MapReduce.

## Concrete examples

**Example 1: In-memory WordCount (Lab 08 Part A)**
The PySpark WordCount loads `input.txt` from HDFS into an RDD, applies `flatMap` (split lines into words), `map` (emit `(word, 1)`), and `reduceByKey` (sum counts). Compared to the MapReduce WordCount job that writes intermediate data to local disk, the PySpark version keeps all data in RAM. For the small `input.txt` used in labs, both are fast, but the performance gap grows dramatically with larger datasets.

**Example 2: IPL Top Scoring Batsmen per Season (Lab 08, ipl_analysis.py)**
The `ipl_analysis.py` script joins two RDDs — `deliveries_rdd` and `matches_rdd` — to associate each delivery with its season. It then uses `reduceByKey` to aggregate runs per `(season, batsman)` pair, groups by season, sorts descending, and takes the top 5. The key transformation chain: `bat_runs.join(match_season)` → `season_bat.reduceByKey(+)` → `by_season.combineByKey(...)` → `mapValues(sort[:5])`. All of this builds a DAG that executes only when `.take(10)` is called.

**Example 3: SparkSession DataFrame API (Lab-8/Part A.py)**
```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("FirstSparkProgram").getOrCreate()
data = [("Alice", 23), ("Bob", 30), ("Charlie", 35)]
df = spark.createDataFrame(data, ["Name", "Age"])
df.show()
```
This demonstrates the higher-level DataFrame API built on top of RDDs. DataFrames provide SQL-like semantics and Spark's Catalyst optimizer can apply query optimisations (predicate pushdown, column pruning) that are not available with raw RDDs.

## Evidence from sources

The Lab 08 docx (`Lab_08_Apache_Spark_RDD.docx`) provides a thorough RDD definition: "RDD (Resilient Distributed Dataset) is the core data abstraction in Apache Spark. It is an immutable, distributed collection of objects that can be processed in parallel across a cluster." It explains fault tolerance: "Lost partitions can be recomputed using lineage (DAG)."

Lab 08 Part A PDF states the core motivation: "While Hadoop MapReduce is powerful for batch processing, it is constrained by high disk I/O latency. Apache Spark addresses this by keeping data in RAM (In-Memory), making it up to 100x faster for certain applications."

The Lab 08 exercise PDF frames the when-to-use decision: "Choose Apache Spark if: You need real-time insights, are running iterative machine learning models (via Spark MLlib), or want a unified engine for streaming and batch tasks. Choose MapReduce if: You are doing large-scale batch processing where speed isn't critical and you want to keep infrastructure costs low."

> "Apache Spark is an open-source, distributed computing system designed for fast, large-scale data processing. Unlike Hadoop MapReduce which writes intermediate results to disk after every operation, Spark processes data in-memory, achieving speeds up to 100x faster for iterative workloads."
> — Lab_08_Apache_Spark_RDD.docx, p.1

## Connections to other concepts

- [[DAG-in-Spark]] — Spark's execution model is built around a DAG of RDD transformations; understanding DAG explains lazy evaluation, stages, and tasks
- [[MapReduce-Programming-Model]] — MapReduce is Spark's conceptual predecessor; contrasting the two makes both models clearer
- [[HDFS-Architecture]] — Spark reads input from and writes output to HDFS, using it as the persistent data layer
- [[Hadoop-Ecosystem]] — Spark runs on YARN (Hadoop's resource manager) and integrates with the entire Hadoop ecosystem

## Common misconceptions

- **Misconception:** Spark always stores all data in RAM.
  **Reality:** Spark is in-memory *by preference* but not by requirement. Without explicit `cache()` or `persist()`, Spark recomputes RDDs from source each time. With `persist(MEMORY_AND_DISK)`, data that doesn't fit in RAM spills to disk. Spark is not a guarantee of RAM storage — it is a preference for RAM over disk.

- **Misconception:** `cache()` and `persist()` are the same.
  **Reality:** `cache()` is shorthand for `persist(MEMORY_ONLY)`. `persist()` accepts a `StorageLevel` argument that controls whether data is stored in memory, on disk, or both, and whether it is serialised. For datasets larger than available RAM, `persist(MEMORY_AND_DISK)` is safer.

- **Misconception:** Spark is always faster than MapReduce.
  **Reality:** For single-pass batch jobs on cold data (first read from disk), MapReduce and Spark have comparable performance. Spark's advantage is most pronounced for iterative algorithms (ML training), interactive queries where the same dataset is queried repeatedly, and complex multi-stage pipelines where MapReduce would require writing to HDFS between each stage.

## Questions to explore

- How does Spark's Catalyst optimizer work for DataFrames vs raw RDD operations?
- What is the difference between `groupByKey()` and `combineByKey()` in terms of shuffle behaviour?
- How does Spark Streaming differ from Spark Structured Streaming in terms of the underlying execution model?
