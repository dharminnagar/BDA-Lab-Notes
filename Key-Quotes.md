---
title: "Key Quotes — BDA Lab Notes"
tags:
  - bda
  - quotes
date: 2026-05-03
---

# Key Quotes — BDA Lab Notes

Organised by source. Only verbatim quotes from ingested content appear here.

---

## CMP604 Lab 01 — Hadoop Installation

> "Hadoop is not actually a single product but instead a collection of several components. When all these components are merged, it makes Hadoop very user friendly."

**Source:** CMP604 - Lab 01 - Hadoop Installation.pdf — p.3
**Concept:** [[Hadoop-Ecosystem]]

---

> "Hadoop is a Java-based programming framework that supports the processing and storage of extremely large datasets on a cluster of inexpensive machines."

**Source:** CMP604 - Lab 01 - Hadoop Installation.pdf — p.1
**Concept:** [[Hadoop-Ecosystem]]

---

## CMP604 Lab 06 — HDFS and CLI

> "The NameNode acts as the directory (Metadata), while DataNode stores the actual data blocks. In Pseudo-distributed mode, all these daemons run on a single machine but simulate a real cluster environment. On Windows, the winutils.exe binary is required to manage POSIX-style file permissions."

**Source:** CMP604 - Lab 06 - HDFS and CLI.pdf — p.1
**Concept:** [[HDFS-Architecture]]

---

> "HDFS splits large files into blocks (default 128 MB) and distributes them across DataNodes. Files are divided into blocks. Blocks are replicated (default replication factor = 3). Replication ensures fault tolerance and data reliability."

**Source:** CMP604 - Lab 06 - HDFS and CLI.pdf — p.2
**Concept:** [[HDFS-Architecture]]

---

## CMP604 Lab 07 — MapReduce Programming Model

> "MapReduce processes data in two phases: 1. Map: Breaks the input into key-value pairs (e.g., (word, 1)). 2. Reduce: Aggregates the intermediate values to find a final result (e.g., (word, total_count))."

**Source:** CMP604 - Lab 07 - Map Reduce Programming Model.pdf — p.1
**Concept:** [[MapReduce-Programming-Model]]

---

> "Constraints: MapReduce is excellent for batch processing but is constrained by high disk I/O and is not ideal for real-time low-latency tasks."

**Source:** CMP604 - Lab 07 - Map Reduce Programming Model.pdf — p.1
**Concept:** [[MapReduce-Programming-Model]]

---

> "Caution: MapReduce will fail if the output folder already exists. Always specify a new output folder name."

**Source:** CMP604 - Lab 07 - Map Reduce Programming Model.pdf — p.3
**Concept:** [[MapReduce-Programming-Model]]

---

## CMP604 Lab 08 — Apache Spark Setup (Part A PDF)

> "While Hadoop MapReduce is powerful for batch processing, it is constrained by high disk I/O latency. Apache Spark addresses this by keeping data in RAM (In-Memory), making it up to 100x faster for certain applications."

**Source:** CMP604 - Lab 08 - Part A - Apache Spark Setup.pdf — p.1
**Concept:** [[Apache-Spark-and-RDD]]

---

> "The primary difference between MapReduce and Apache Spark is how they handle data processing: MapReduce is disk-based, writing data to the hard drive after every operation, while Spark is in-memory, keeping data in RAM to achieve speeds up to 100x faster."

**Source:** CMP604 - Lab 08 - Apache Spark and RDD Exercise.pdf — p.3
**Concept:** [[Apache-Spark-and-RDD]]

---

## CMP604 Lab 08 — Apache Spark RDD Docx

> "Apache Spark is an open-source, distributed computing system designed for fast, large-scale data processing. Unlike Hadoop MapReduce which writes intermediate results to disk after every operation, Spark processes data in-memory, achieving speeds up to 100x faster for iterative workloads."

**Source:** Lab_08_Apache_Spark_RDD (1).docx — p.1
**Concept:** [[Apache-Spark-and-RDD]]

---

> "RDD (Resilient Distributed Dataset) is the core data abstraction in Apache Spark. It is an immutable, distributed collection of objects that can be processed in parallel across a cluster."

**Source:** Lab_08_Apache_Spark_RDD (1).docx — p.1
**Concept:** [[Apache-Spark-and-RDD]]

---

> "When transformations are applied to RDDs, Spark builds a DAG (Directed Acyclic Graph) representing the computation plan. The DAG is only executed when an action is called."

**Source:** Lab_08_Apache_Spark_RDD (1).docx — p.1
**Concept:** [[DAG-in-Spark]]

---

> "reduceByKey() performs partial aggregation on each partition before shuffling, significantly reducing data movement. groupByKey() shuffles all raw values."

**Source:** Lab_08_Apache_Spark_RDD (1).docx — Reflection Questions section
**Concept:** [[Apache-Spark-and-RDD]]

---

## CMP604 Practice Lab — DAG

> "A Directed Acyclic Graph (DAG) is a fundamental structure in computer science. Directed: The edges have a specific direction (like a one-way street). Acyclic: There are no cycles. If you start at one node and follow the arrows, you can never loop back to where you started."

**Source:** CMP604 - Practice Lab - DAG.pdf — p.1
**Concept:** [[DAG-in-Spark]]

---

> "Think of a DAG as a 'flow' where everything moves forward."

**Source:** CMP604 - Practice Lab - DAG.pdf — p.1
**Concept:** [[DAG-in-Spark]]

---

> "Most DAG algorithms (Topological Sort, Shortest/Longest Path) run in O(V + E)."

**Source:** CMP604 - Practice Lab - DAG.pdf — p.1
**Concept:** [[DAG-in-Spark]]

---

## CMP604 Lab 05 — Pandas and Data Preprocessing

> "Pandas is the leading open-source library for data manipulation and analysis in Python, designed to work with structured (tabular) data similar to spreadsheets or SQL tables."

**Source:** CMP604 - Lab 05 - Pandas and Data preprocessing.pdf — p.1
**Concept:** [[Pandas-Data-Preprocessing]]

---

> "modern HGVs generate massive amounts of data via Telematics, Safety Sensors, and Engine Diagnostics. However, this data is often 'noisy.'"

**Source:** CMP604 - Lab 05 - Pandas and Data preprocessing.pdf — p.2
**Concept:** [[Pandas-Data-Preprocessing]]

---

## CMP604 Lab 10 — MongoDB

> "To install and configure a NoSQL environment and to understand and analyze how it overcomes limitations of relational databases in handling large-scale, semi-structured data."

**Source:** CMP604 - Lab 10 - MongoDB Installation.pdf — p.1
**Concept:** [[MongoDB-and-NoSQL]]

---

> "Observation: MongoDB allows adding new field without schema change."

**Source:** CRUD Operation - MongoDB Vs SQL.pdf — p.3
**Concept:** [[MongoDB-and-NoSQL]]

---

## BDA_Lab_09_Manual.docx — SQL vs Big Data

> "SQL executes on a single node; for large datasets this becomes a bottleneck as all computation is limited to one machine's memory and CPU."

**Source:** BDA_Lab_09_Manual.docx — Theory section
**Concept:** [[SQL-vs-Big-Data-Systems]]

---

> "Hadoop MapReduce can scale horizontally — adding more nodes improves throughput linearly. The tradeoff is verbosity: a simple GROUP BY + ORDER BY in SQL can require 30–50 lines of Java MapReduce code."

**Source:** BDA_Lab_09_Manual.docx — Theory section
**Concept:** [[SQL-vs-Big-Data-Systems]]

---

> "Spark's DataFrame API mirrors SQL syntax but executes in a distributed manner — ideal for large-scale analytics. Complex operations like momentum analysis or rolling aggregates that are awkward in SQL are naturally expressed as Spark transformations."

**Source:** BDA_Lab_09_Manual.docx — Theory section
**Concept:** [[SQL-vs-Big-Data-Systems]]

---

## Unverified / fetch-failed sources

- ⚠ FETCH FAILED: BDA_Lab_09_Manual.docx (wordcount.java) — file exists but appears empty/blank (0 readable content)
