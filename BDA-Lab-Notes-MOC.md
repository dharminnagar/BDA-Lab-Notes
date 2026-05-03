---
title: "Big Data Analysis — Map of Content"
tags:
  - research
  - moc
  - bda
date: 2026-05-03
sources:
  - "CMP604 Lab 01 - Hadoop Installation — /Users/dharmin/Downloads/BDA/CMP604 - Lab 01 - Hadoop Installation.pdf"
  - "CMP604 Lab 05 - Pandas and Data Preprocessing — /Users/dharmin/Downloads/BDA/CMP604 - Lab 05 - Pandas and Data preprocessing.pdf"
  - "CMP604 Lab 06 - HDFS and CLI — /Users/dharmin/Downloads/BDA/CMP604 - Lab 06 - HDFS and CLI.pdf"
  - "CMP604 Lab 07 - MapReduce Exercise — /Users/dharmin/Downloads/BDA/CMP604 - Lab 07 - Map Reduce Exercise.pdf"
  - "CMP604 Lab 07 - MapReduce Programming Model — /Users/dharmin/Downloads/BDA/CMP604 - Lab 07 - Map Reduce Programming Model.pdf"
  - "CMP604 Lab 08 - Apache Spark and RDD Exercise — /Users/dharmin/Downloads/BDA/CMP604 - Lab 08 - Apache Spark and RDD Exercise.pdf"
  - "CMP604 Lab 08 - Part A - Apache Spark Setup — /Users/dharmin/Downloads/BDA/CMP604 - Lab 08 - Part A - Apache Spark Setup.pdf"
  - "CMP604 Lab 08 - Spark RDD Docx — /Users/dharmin/Downloads/BDA/Lab 8/Lab_08_Apache_Spark_RDD (1).docx"
  - "CMP604 Lab 09 - SQL vs Big Data — /Users/dharmin/Downloads/BDA/BDA_Lab_09_Manual.docx"
  - "CMP604 Lab 10 - MongoDB Installation — /Users/dharmin/Downloads/BDA/CMP604 - Lab 10 - MongoDB Installation .pdf"
  - "CRUD Operations MongoDB vs SQL — /Users/dharmin/Downloads/BDA/CRUD Operation - MongoDB Vs SQL.pdf"
  - "Practice Lab DAG — /Users/dharmin/Downloads/BDA/CMP604 - Practice Lab - DAG.pdf"
  - "Lab 2 Python — /Users/dharmin/Downloads/BDA/Lab 2/Lab2.py"
  - "Lab 5 Python — /Users/dharmin/Downloads/BDA/Lab 5/Lab5.py"
  - "Lab 7 Java IPLAnalysis — /Users/dharmin/Downloads/BDA/Lab 7/IPLAnalysis.java"
  - "Lab 8 PySpark ipl_analysis — /Users/dharmin/Downloads/BDA/Lab 8/ipl_analysis.py"
  - "Lab 8 practicelab DAG — /Users/dharmin/Downloads/BDA/Lab 8/practicelab.py"
  - "Lab 8 DAG longest path — /Users/dharmin/Downloads/BDA/Lab 8/1.py"
  - "Lab 10 MongoDB test — /Users/dharmin/Downloads/BDA/Lab 10/test.py"
  - "Big Data Lab 1 Docx — /Users/dharmin/Downloads/BDA/Big Data and Analysis Lab 1.docx"
---

# Big Data Analysis (CMP604) — Map of Content

## Overview

The CMP604 Big Data Analytics and Visualization Lab course traces the full stack of big data technology, from distributed storage (HDFS) through batch processing (MapReduce) and in-memory analytics (Spark) to document databases (MongoDB) and SQL comparative analytics. The central tension across all labs is the fundamental trade-off between the simplicity of single-node tools (SQL, Pandas) and the scalability of distributed systems (Hadoop, Spark) — with no universally correct answer, only context-dependent choices. The IPL cricket dataset (2008–2020) serves as a recurring practical problem across Labs 07, 08, and 09, making the same 10 analytical questions the basis for comparing MapReduce, Spark, and SQL implementations.

## Notes in this folder

| Note | What it covers |
|------|----------------|
| [[Hadoop-Ecosystem]] | Hadoop's four modules (Common, HDFS, YARN, MapReduce), architecture, installation, and ecosystem overview |
| [[HDFS-Architecture]] | NameNode/DataNode model, block splitting, replication, fault tolerance, CLI commands |
| [[MapReduce-Programming-Model]] | Map/Shuffle/Reduce phases, Mapper/Reducer/Driver Java classes, WordCount walkthrough, performance scaling |
| [[Apache-Spark-and-RDD]] | RDD properties, transformations vs actions, lazy evaluation, caching, narrow vs wide transformations, PySpark |
| [[DAG-in-Spark]] | DAG construction, stage/task/partition model, shuffle boundaries, topological sort, Graphviz visualisation |
| [[Pandas-Data-Preprocessing]] | DataFrame operations, EDA, missing value analysis, sklearn pipeline, HGV telematics use case |
| [[MongoDB-and-NoSQL]] | Document model, CRUD operations, aggregation pipeline, schema flexibility, SQL comparison |
| [[SQL-vs-Big-Data-Systems]] | Window functions, SQL limitations at scale, Spark equivalents, when-to-use framework |
| [[Key-Quotes]] | All verbatim quotes organised by source |
| [[Mindmap]] | Visual overview of all topics |

## Mindmap

```mermaid
mindmap
  root((BDA CMP604))
    Hadoop Ecosystem
      HDFS Storage
      MapReduce
      YARN Resources
    Apache Spark
      RDD Model
      DAG Execution
      Lazy Evaluation
      Caching
    Data Tools
      Pandas EDA
      scikit-learn Pipeline
    NoSQL
      MongoDB Docs
      CRUD Ops
      Aggregation
    Analytics
      SQL Window Fns
      Spark vs MapReduce
      IPL Dataset
```

## Key insights from this research

- **MapReduce's disk I/O is the killer.** Every intermediate result lands on local disk between Map and Reduce phases. For a single-pass batch job this is manageable, but for iterative ML (100 gradient descent steps = 100 full HDFS writes) it is prohibitive. Spark's in-memory model is not a marginal improvement — it is a fundamentally different approach that enables entire categories of workloads that MapReduce cannot practically support.

- **The DAG is not just a visualisation — it is the optimisation opportunity.** Because Spark defers all execution until an action is called, the DAG Scheduler can pipeline multiple narrow transformations into a single stage with no disk I/O between them. MapReduce has no equivalent: each job is a fixed two-stage pipeline. This architectural difference explains Spark's performance advantage more precisely than "in-memory processing" alone.

- **Pandas and Spark share a conceptual model, making the transition natural.** `df.groupby()` in Pandas, `.groupByKey()` in Spark RDDs, and `df.groupBy()` in Spark DataFrames all express the same concept. A student who learns Pandas EDA transfers that mental model directly to distributed analytics — the API changes but the thinking does not.

- **MongoDB's schema flexibility is a genuine engineering advantage, not just a sales pitch.** The ability to add a new field to millions of documents with a single `updateMany()` call — without an `ALTER TABLE` migration — eliminates a class of deployment risk that relational database teams face regularly. For rapidly evolving data models, this matters enormously.

- **SQL is not obsolete; it is specialised.** SQL's `RANK() OVER (PARTITION BY season)` expresses "top 5 per group" in 3 lines; the equivalent Spark RDD code requires `combineByKey` + `mapValues(sorted[:5])`. For datasets that fit on one machine, SQL is faster to write, faster to debug, and runs on cheaper infrastructure. The "SQL vs Spark" choice is a scaling decision, not a technology preference.

## Open questions

- At what dataset size does Spark become faster than SQL on the same query? (The crossover point depends on hardware and query complexity — worth benchmarking.)
- How does Spark Structured Streaming differ from batch RDD processing for real-time fleet telematics use cases?
- Could MongoDB Atlas Data Federation replace HDFS for a modern cloud-native big data architecture?

## Sources used

| Source | Type | Link |
|--------|------|------|
| CMP604 Lab 01 - Hadoop Installation | PDF | /Users/dharmin/Downloads/BDA/CMP604 - Lab 01 - Hadoop Installation.pdf |
| CMP604 Lab 05 - Pandas and Data Preprocessing | PDF | /Users/dharmin/Downloads/BDA/CMP604 - Lab 05 - Pandas and Data preprocessing.pdf |
| CMP604 Lab 06 - HDFS and CLI | PDF | /Users/dharmin/Downloads/BDA/CMP604 - Lab 06 - HDFS and CLI.pdf |
| CMP604 Lab 07 - MapReduce Exercise | PDF | /Users/dharmin/Downloads/BDA/CMP604 - Lab 07 - Map Reduce Exercise.pdf |
| CMP604 Lab 07 - MapReduce Programming Model | PDF | /Users/dharmin/Downloads/BDA/CMP604 - Lab 07 - Map Reduce Programming Model.pdf |
| CMP604 Lab 08 - Apache Spark and RDD Exercise | PDF | /Users/dharmin/Downloads/BDA/CMP604 - Lab 08 - Apache Spark and RDD Exercise.pdf |
| CMP604 Lab 08 - Part A - Apache Spark Setup | PDF | /Users/dharmin/Downloads/BDA/CMP604 - Lab 08 - Part A - Apache Spark Setup.pdf |
| Lab_08_Apache_Spark_RDD (1).docx | DOCX | /Users/dharmin/Downloads/BDA/Lab 8/Lab_08_Apache_Spark_RDD (1).docx |
| BDA_Lab_09_Manual.docx — SQL vs Big Data | DOCX | /Users/dharmin/Downloads/BDA/BDA_Lab_09_Manual.docx |
| CMP604 Lab 10 - MongoDB Installation | PDF | /Users/dharmin/Downloads/BDA/CMP604 - Lab 10 - MongoDB Installation .pdf |
| CRUD Operation - MongoDB Vs SQL | PDF | /Users/dharmin/Downloads/BDA/CRUD Operation - MongoDB Vs SQL.pdf |
| CMP604 Practice Lab - DAG | PDF | /Users/dharmin/Downloads/BDA/CMP604 - Practice Lab - DAG.pdf |
| Lab2.py — HGV Pandas analytics | Python | /Users/dharmin/Downloads/BDA/Lab 2/Lab2.py |
| Lab5.py — Pandas preprocessing pipeline | Python | /Users/dharmin/Downloads/BDA/Lab 5/Lab5.py |
| IPLAnalysis.java — MapReduce IPL | Java | /Users/dharmin/Downloads/BDA/Lab 7/IPLAnalysis.java |
| ipl_analysis.py — PySpark IPL | Python | /Users/dharmin/Downloads/BDA/Lab 8/ipl_analysis.py |
| practicelab.py — DAG simulation | Python | /Users/dharmin/Downloads/BDA/Lab 8/practicelab.py |
| 1.py — DAG longest path | Python | /Users/dharmin/Downloads/BDA/Lab 8/1.py |
| test.py — CSV to MongoDB | Python | /Users/dharmin/Downloads/BDA/Lab 10/test.py |
| Big Data and Analysis Lab 1.docx | DOCX | /Users/dharmin/Downloads/BDA/Big Data and Analysis Lab 1.docx |
