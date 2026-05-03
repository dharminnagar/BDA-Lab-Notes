---
title: "Hadoop Ecosystem"
tags:
  - bda
  - hadoop
  - big-data
date: 2026-05-03
related:
  - "[[HDFS-Architecture]]"
  - "[[MapReduce-Programming-Model]]"
  - "[[Apache-Spark-and-RDD]]"
source-count: 3
---

# Hadoop Ecosystem

## What it is

Apache Hadoop is an open-source Java-based framework for distributed storage and parallel processing of extremely large datasets across clusters of commodity hardware. It was one of the first major open-source projects in the big data space and is maintained by the Apache Software Foundation. The fundamental insight behind Hadoop is that instead of moving data to the computation, you move the computation to where the data lives — spreading both storage and processing across many inexpensive machines rather than relying on a single expensive server.

Hadoop was designed specifically to address the "Big Data problem": traditional relational databases and single-node processing systems cannot efficiently handle datasets that are measured in terabytes or petabytes, that arrive at high velocity, and that come in varied formats. Hadoop solves this by distributing both the data and the computation, providing fault tolerance through replication, and offering a programming model (MapReduce) that abstracts the complexity of parallel processing from the developer.

The framework scales horizontally — meaning you improve performance by adding more nodes rather than upgrading individual machines. This makes Hadoop a cost-effective option because clusters can be built from commodity server hardware.

## How it works

Hadoop is not a single product but a collection of several components that work together. At its core, it has four main modules:

**1. Hadoop Common** contains the shared Java libraries and utilities that all other Hadoop modules depend on. These libraries provide file system and OS-level abstractions, along with the essential Java files and scripts required to start the framework.

**2. HDFS (Hadoop Distributed File System)** is Hadoop's storage layer. It splits large files into fixed-size blocks (default 128 MB) and distributes those blocks across many machines called DataNodes. A master node called the NameNode manages metadata — it knows where every block is stored but does not hold the actual data. This separation of metadata from data allows the system to scale to millions of files. See [[HDFS-Architecture]] for full detail.

**3. YARN (Yet Another Resource Negotiator)** is the cluster resource management layer introduced in Hadoop 2. YARN separates resource management from data processing by introducing a ResourceManager (global resource scheduler) and NodeManagers (per-machine agents). This decoupling means multiple processing frameworks — not just MapReduce — can run on the same Hadoop cluster simultaneously.

**4. Hadoop MapReduce** is the original batch processing framework built on YARN. It implements the divide-and-conquer strategy: the Map phase breaks large input into key-value pairs processed in parallel, and the Reduce phase aggregates those pairs into final results. See [[MapReduce-Programming-Model]] for implementation details.

Installation requires Java (JDK 8 or later), environment variables (`JAVA_HOME`, `HADOOP_HOME`), and configuration of four XML files: `core-site.xml`, `hdfs-site.xml`, `mapred-site.xml`, and `yarn-site.xml`. On Windows, the `winutils.exe` binary is additionally required to emulate POSIX file permissions that Hadoop's internals expect.

Hadoop supports three operational modes: **Standalone** (single JVM, for testing), **Pseudo-distributed** (all daemons run on one machine but simulate a cluster), and **Fully Distributed** (production multi-node cluster).

## Why it matters

Hadoop democratized big data processing. Before Hadoop, large-scale data analysis required expensive proprietary hardware and software. Hadoop made it possible for organisations of any size to store and process petabytes of data on commodity hardware at a fraction of the cost. Its ecosystem grew into a rich collection of complementary tools: Hive (SQL-on-Hadoop), Pig (data flow scripting), HBase (NoSQL on HDFS), Spark (in-memory processing), Sqoop (RDBMS integration), and many others.

Even though Apache Spark has largely replaced MapReduce for interactive and iterative workloads, HDFS remains the dominant distributed storage layer for big data pipelines. Understanding Hadoop is foundational to understanding the entire modern big data stack — most cloud data platforms (AWS EMR, Azure HDInsight, Google Dataproc) are built on Hadoop-compatible architectures.

## Concrete examples

**Example 1: WordCount on a text corpus**
The canonical Hadoop example counts word frequencies across a large text file. The input file (e.g., `input.txt` containing "big data hadoop / big data analytics / hadoop mapreduce") is uploaded to HDFS. Hadoop's MapReduce examples JAR runs the WordCount job, launching a Mapper that emits `(word, 1)` for every word, shuffles by key, and a Reducer that sums the counts. Output stored in HDFS shows: `big 2`, `data 2`, `hadoop 2`, `analytics 1`, `mapreduce 1`.

**Example 2: IPL dataset analysis at scale**
The CMP604 lab exercises use the IPL Complete Dataset (2008–2020) from Kaggle. Tasks like "top 5 scoring batsmen per season" or "bowler with most wickets per team" map naturally onto MapReduce: the Mapper extracts a key (e.g., batsman name) and value (runs scored) from each ball-by-ball delivery record, and the Reducer aggregates totals per batsman. The performance observation table in Lab 07 shows how the number of Mappers scales with dataset size — a 1 GB file with 128 MB blocks creates 8 Mappers automatically.

**Example 3: HGV telematics fleet monitoring**
Lab 02 applies Pandas (not Hadoop directly) to telematics data from heavy goods vehicles, but the dataset represents exactly the kind of sensor data that a production Hadoop cluster would ingest. Each truck emits readings for Speed, RPM, Brake Temperature, Tire PSI, and Payload. At scale — thousands of trucks generating data continuously — HDFS would store the raw CSV/JSON, and a MapReduce or Spark job would run anomaly detection, integrity checking, and FCR (Fuel Consumption Rate) calculation across the entire fleet.

## Evidence from sources

The CMP604 Lab 01 manual explicitly lists the four Hadoop modules and emphasises that "Hadoop is not actually a single product but instead a collection of several components." It notes Hadoop's popularity stems from its ability to "store, analyze and access large amounts of data, quickly and cost effectively across clusters of commodity hardware."

Lab 06 (HDFS and CLI) states the core architectural principle: "Traditional systems cannot efficiently process massive, diverse, and fast-growing datasets. Hadoop provides: distributed storage, parallel processing, fault tolerance, scalability on commodity hardware." It identifies the Master–Slave architecture where the NameNode is the master and DataNodes are slaves.

Lab 08 (Spark Setup) provides comparative context: "While Hadoop MapReduce is powerful for batch processing, it is constrained by high disk I/O latency." This highlights Hadoop MapReduce's primary limitation — every intermediate result is written to HDFS, causing high disk I/O overhead that makes it unsuitable for iterative algorithms.

The Lab 09 SQL comparative manual adds the scaling argument: "Relational databases do not distribute computation across multiple nodes by default. Complex multi-join queries on millions of rows result in high memory usage and slow execution times."

## Connections to other concepts

- [[HDFS-Architecture]] — Hadoop's storage layer; blocks, NameNode/DataNode model is what makes distributed storage possible
- [[MapReduce-Programming-Model]] — Hadoop's native processing model; runs on YARN using HDFS as both input and output
- [[Apache-Spark-and-RDD]] — Spark replaces MapReduce for iterative/real-time workloads while sharing HDFS for storage
- [[DAG-in-Spark]] — Spark's DAG-based execution contrasts with MapReduce's linear Map→Shuffle→Reduce pipeline

## Common misconceptions

- **Misconception:** Hadoop and MapReduce are the same thing.
  **Reality:** MapReduce is just one component of Hadoop. Hadoop also includes HDFS (storage), YARN (resource management), and Hadoop Common (libraries). Many modern deployments run Spark on YARN with HDFS storage — no MapReduce involved.

- **Misconception:** Hadoop is obsolete now that Spark exists.
  **Reality:** HDFS remains the standard distributed storage layer for big data. Spark itself runs on top of YARN and reads/writes HDFS. The "MapReduce is dead" claim is partially true, but the broader Hadoop ecosystem is still very much in use.

- **Misconception:** You need a massive cluster to use Hadoop.
  **Reality:** Hadoop's pseudo-distributed mode runs on a single machine, making it accessible for development and learning. Production clusters can start small and grow incrementally.

## Questions to explore

- How does YARN's resource negotiation differ from Hadoop 1's JobTracker/TaskTracker model?
- What happens when the NameNode fails — how does High Availability (HA) mode solve the single point of failure?
- How do cloud-managed Hadoop services (AWS EMR, Dataproc) handle cluster lifecycle compared to on-premise deployments?
