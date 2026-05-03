---
title: "BDA Lab Notes — Mindmap"
tags:
  - bda
  - mindmap
date: 2026-05-03
---

# Big Data Analysis (CMP604) — Mindmap

```mermaid
mindmap
  root((BDA CMP604))
    Hadoop
      HDFS
        NameNode
        DataNode
        Blocks 128MB
        Replication
      MapReduce
        Map Phase
        Shuffle Sort
        Reduce Phase
        WordCount
      YARN
        ResourceManager
        NodeManager
    Apache Spark
      RDD
        Immutable
        Distributed
        Fault Tolerant
        Lazy Eval
      Transformations
        Narrow map filter
        Wide reduceByKey
      Actions
        collect count take
      Caching
        cache MEMORY
        persist DISK
      DAG
        Stages
        Tasks
        Shuffle Boundary
    Data Tools
      Pandas
        DataFrame Series
        EDA Missing Values
        sklearn Pipeline
      HGV Telematics
        Integrity Flag
        Safety Flag
        FCR Metric
    NoSQL
      MongoDB
        Documents BSON
        CRUD Ops
        Aggregation
        Schema Flexible
      vs SQL
        Joins Rare
        ALTER Free
    Analytics
      SQL
        Window Functions
        RANK PARTITION
        UNION ALL
      IPL Dataset
        Top Batsmen
        Wicket Takers
        Powerplay
        Momentum Shift
```
