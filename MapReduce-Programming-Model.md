---
title: "MapReduce Programming Model"
tags:
  - bda
  - mapreduce
  - hadoop
  - parallel-processing
date: 2026-05-03
related:
  - "[[Hadoop-Ecosystem]]"
  - "[[HDFS-Architecture]]"
  - "[[Apache-Spark-and-RDD]]"
  - "[[DAG-in-Spark]]"
source-count: 3
---

# MapReduce Programming Model

## What it is

MapReduce is a programming model and framework for processing large datasets in parallel across a distributed cluster. Originating from a 2004 Google research paper, it implements a "divide and conquer" strategy that abstracts the complexity of distributed computation: the developer writes two simple functions — Map and Reduce — and the framework handles parallelism, fault tolerance, data distribution, and load balancing automatically.

The central insight of MapReduce is that nearly any large-scale data processing problem can be decomposed into two phases: a parallel phase (Map) where each data chunk is independently processed to produce intermediate key-value pairs, and an aggregation phase (Reduce) where all values associated with the same key are collected and merged into a final result. This clean abstraction hides the entire complexity of network communication, task scheduling, and failure recovery from the developer.

In the Hadoop implementation, MapReduce runs on YARN and uses HDFS for both input and output. YARN's ResourceManager allocates cluster resources, and an ApplicationMaster (launched per job) coordinates the actual Map and Reduce tasks that execute inside containers across the cluster's NodeManagers.

## How it works

A MapReduce job flows through five distinct phases:

**1. Input Split:** HDFS divides the input file into InputSplits — logical chunks that by default align with HDFS block boundaries (128 MB). Each InputSplit is processed by exactly one Mapper task. A 1 GB file produces 8 splits → 8 Mappers run in parallel.

**2. Map Phase:** Each Mapper receives one InputSplit as a series of key-value pairs (for text input, the key is the line offset and the value is the line content). The Mapper applies user-defined logic to transform each input record into zero or more intermediate key-value pairs. For the WordCount example: the Mapper tokenises each line and emits `(word, 1)` for every word encountered.

**3. Shuffle and Sort:** This is the most complex internal phase, handled entirely by the framework. The intermediate key-value pairs from all Mappers are partitioned by key, sorted, and transferred across the network to the appropriate Reducer. All pairs with the same key are guaranteed to reach the same Reducer. This phase involves writing intermediate data to local disk (not HDFS) and is the primary source of MapReduce's latency.

**4. Reduce Phase:** Each Reducer receives an iterator over all values for each key it is responsible for. The user-defined Reduce function aggregates these values into a final result. For WordCount: the Reducer sums all the `1`s for each word, emitting `(word, total_count)`.

**5. Output:** Reducers write their output to HDFS, producing files named `part-r-00000`, `part-r-00001`, etc. — one per Reducer.

**Java implementation** requires three classes:
- **Mapper class** extends `Mapper<LongWritable, Text, Text, IntWritable>` and overrides `map()`
- **Reducer class** extends `Reducer<Text, IntWritable, Text, IntWritable>` and overrides `reduce()`
- **Driver class** configures the job: sets the JAR, Mapper, Reducer, output key/value types, and input/output HDFS paths, then calls `job.waitForCompletion(true)`

Running a job: `hadoop jar wc.jar WordCount /wcinput /wcoutput`

Monitoring: The YARN Resource Manager UI at `http://localhost:8088` shows application status, Map/Reduce percentages, and logs in real time.

## Why it matters

MapReduce made large-scale parallel data processing accessible to a generation of engineers who did not have distributed systems expertise. Before MapReduce, processing a petabyte-scale dataset required custom distributed infrastructure, careful management of node failures, and complex network communication code. MapReduce automated all of this: write two functions, run one command, get results from a cluster of hundreds of machines.

MapReduce is also the conceptual foundation for understanding why more modern systems like Spark were built. Every limitation of MapReduce — high disk I/O due to writing intermediate results to HDFS, unsuitability for iterative algorithms (ML requires many passes over data), and high latency for any result — motivated the design of in-memory processing systems like Spark. Understanding MapReduce deeply makes it clear why Spark's DAG-based in-memory model is such a significant improvement.

## Concrete examples

**Example 1: WordCount**
The classic WordCount example from Lab 07. Input file contains: "big data hadoop / big data analytics / hadoop mapreduce". The Mapper emits: `(big,1) (data,1) (hadoop,1) (big,1) (data,1) (analytics,1) (hadoop,1) (mapreduce,1)`. After shuffle and sort, the Reducer receives: `big → [1,1]`, `data → [1,1]`, `hadoop → [1,1]`, `analytics → [1]`, `mapreduce → [1]`. Output: `analytics 1`, `big 2`, `data 2`, `hadoop 2`, `mapreduce 1`.

**Example 2: IPL Top Scoring Batsmen (Task1Mapper in IPLAnalysis.java)**
The `Task1Mapper` class in Lab 07 reads ball-by-ball delivery records from the IPL dataset. For each row, it extracts the batsman name (`f[6]`) and runs scored (`f[9]`), emitting `(batsman, runs)`. The `SumReducer` aggregates all runs per batsman across the dataset, producing total runs per player across all seasons. Filtering and ranking per season then requires a secondary step (or an approach using the Reducer to group by season+batsman).

**Example 3: Performance scaling**
The Lab 07 observation table shows a predictable linear scaling pattern. A 5 MB dataset (1 block) uses 1 Mapper and completes fastest. A 1 GB dataset (8 blocks) uses 8 Mappers running in parallel, completing in roughly the same elapsed time but processing 200× more data. Setting Reducers to 0 is valid for Map-only jobs (pure transformation, no aggregation needed) but means no output files are produced — a common beginner mistake.

## Evidence from sources

Lab 07 (MapReduce Programming Model) defines the data flow explicitly: "MapReduce processes data in two phases: 1. Map: Breaks the input into key-value pairs (e.g., (word, 1)). 2. Reduce: Aggregates the intermediate values to find a final result (e.g., (word, total_count))."

The same lab lists MapReduce's constraints: "MapReduce is excellent for batch processing but is constrained by high disk I/O and is not ideal for real-time low-latency tasks." This constraint drives the adoption of Spark.

The Lab 08 Spark comparison PDF states: "The primary difference between MapReduce and Apache Spark is how they handle data processing: MapReduce is disk-based, writing data to the hard drive after every operation, while Spark is in-memory, keeping data in RAM to achieve speeds up to 100x faster."

Lab 09 (SQL vs Big Data) adds a software engineering cost: "a simple GROUP BY + ORDER BY in SQL can require 30–50 lines of Java MapReduce code" — highlighting MapReduce's verbosity compared to SQL or Spark for analytical queries.

> "Constraints: MapReduce is excellent for batch processing but is constrained by high disk I/O and is not ideal for real-time low-latency tasks."
> — CMP604 Lab 07 - Map Reduce Programming Model, p.1

> "Caution: MapReduce will fail if the output folder already exists. Always specify a new output folder name."
> — CMP604 Lab 07 - Map Reduce Programming Model, p.3

## Connections to other concepts

- [[Hadoop-Ecosystem]] — MapReduce is one of Hadoop's four core modules; it runs on YARN and uses HDFS for I/O
- [[HDFS-Architecture]] — HDFS block count directly determines the number of Mappers; output is written back to HDFS
- [[Apache-Spark-and-RDD]] — Spark was designed as a faster alternative to MapReduce, replacing disk-based shuffle with in-memory RDD operations
- [[DAG-in-Spark]] — MapReduce has a fixed two-stage pipeline (Map → Reduce); Spark's DAG generalises this to arbitrary multi-stage graphs

## Common misconceptions

- **Misconception:** Setting the number of Reducers to 0 will crash the job.
  **Reality:** A Reducer count of 0 is valid — it produces a Map-only job where Mapper output goes directly to the final output. Useful for pure transformations with no aggregation. However, no output will be in HDFS `part-r-*` format.

- **Misconception:** MapReduce writes intermediate data to HDFS between Map and Reduce.
  **Reality:** Intermediate data (Map output after shuffle) is written to each node's *local disk*, not HDFS. It is only the final Reducer output that is written to HDFS. This distinction matters because local disk I/O is still costly but avoids the replication overhead of HDFS writes.

- **Misconception:** More Reducers always means faster execution.
  **Reality:** More Reducers increase parallelism for the Reduce phase but also increase shuffle overhead (more partitions to transfer across the network). The optimal number depends on the data volume and the aggregation logic. Setting too many Reducers for a small dataset can actually slow things down.

## Questions to explore

- What is a Combiner and how does it reduce shuffle traffic in MapReduce?
- How does MapReduce handle speculative execution to deal with slow (straggler) tasks?
- What is InputSplit vs Block — and can they differ in size?
