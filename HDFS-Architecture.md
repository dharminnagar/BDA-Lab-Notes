---
title: "HDFS Architecture"
tags:
  - bda
  - hdfs
  - hadoop
  - distributed-storage
date: 2026-05-03
related:
  - "[[Hadoop-Ecosystem]]"
  - "[[MapReduce-Programming-Model]]"
  - "[[Apache-Spark-and-RDD]]"
source-count: 2
---

# HDFS Architecture

## What it is

The Hadoop Distributed File System (HDFS) is the storage backbone of the Hadoop ecosystem. It is a distributed file system designed to run on commodity hardware and to store very large files — from gigabytes to petabytes — reliably across many machines. HDFS is inspired by the Google File System (GFS) and was built with a specific set of design goals: high fault tolerance through automatic data replication, high throughput for large sequential reads (rather than low-latency random access), and the ability to scale to thousands of nodes without any single component becoming a bottleneck.

The fundamental philosophy of HDFS is "move computation to data, not data to computation." In traditional systems, data is fetched from storage to a processing node. With HDFS, because data is already distributed across the same nodes that do the processing, MapReduce and Spark tasks are scheduled to run as close as possible to the blocks they need — minimising network transfer and dramatically improving throughput.

HDFS is not a general-purpose file system. It is optimised for streaming read access to very large files, making it ideal for batch analytics. It sacrifices low-latency access (unsuitable for real-time queries) and does not support concurrent writes to the same file (write-once, read-many model).

## How it works

HDFS uses a **Master–Slave architecture** with two primary component types:

**NameNode (Master):** The NameNode is the brain of HDFS. It stores all filesystem metadata — file names, directory structure, file permissions, and crucially, the mapping of each file to its constituent blocks and the locations of those blocks on DataNodes. The NameNode never stores the actual file data. It keeps its metadata in RAM for fast access, persisting changes to an edit log and a filesystem image (`fsimage`) on disk. Because all metadata lives on one node, the NameNode is a potential single point of failure (mitigated by High Availability configurations or a Secondary NameNode that periodically checkpoints the metadata).

**DataNodes (Slaves):** DataNodes are the workhorses of HDFS. Each DataNode stores actual data blocks on its local disk and regularly sends **heartbeat** signals and **block reports** to the NameNode to confirm it is alive and to report which blocks it holds. When a client reads a file, the NameNode tells the client which DataNodes hold each block, and the client communicates directly with those DataNodes — the NameNode is never in the data transfer path.

**Block splitting and replication:** When a file is written to HDFS, it is automatically split into fixed-size blocks (default 128 MB, configurable). Each block is then replicated across multiple DataNodes — the default replication factor is 3. The NameNode enforces placement policy: typically one replica on the same rack as the writer, one on a different node in the same rack, and one on a different rack entirely. This rack-aware replication ensures the data survives both individual node failures and entire rack failures.

**HDFS CLI operations** used in the labs:
- `hdfs dfs -mkdir /bigdata_lab` — create a directory in HDFS
- `hdfs dfs -put local_file /hdfs_path/` — upload a file from local filesystem to HDFS
- `hdfs dfs -ls -R /` — list the full distributed hierarchy recursively
- `hdfs fsck /path/file -files -blocks` — inspect block IDs, block sizes, replication factors, and DataNode locations for a specific file
- `hdfs dfs -cat /path/output/part-r-00000` — read output files written by MapReduce jobs

The NameNode web UI is accessible at `http://localhost:9870` and shows cluster health, safe mode status, and the capacity of each DataNode.

## Why it matters

HDFS makes distributed storage transparent to the application developer. A developer writing a MapReduce job or a Spark program simply specifies a file path (e.g., `hdfs://localhost:9000/wordcount_input/input.txt`) and the framework handles all block lookup, scheduling, and fault recovery automatically. Without HDFS, building a fault-tolerant distributed file system from scratch would be an enormous engineering effort that would be required before any data analysis could begin.

The replication model also provides automatic fault tolerance without any additional configuration. When a DataNode fails, the NameNode detects the missing heartbeats, identifies under-replicated blocks, and coordinates the remaining DataNodes to re-replicate those blocks to restore the desired replication factor. This means Hadoop clusters built on commodity hardware — which fails regularly — can maintain data integrity without human intervention.

## Concrete examples

**Example 1: WordCount input file**
In Lab 07, a small `input.txt` file ("big data hadoop / big data analytics / hadoop mapreduce") is uploaded to HDFS with `hdfs dfs -put`. For this tiny file, it fits in a single 128 MB block, so only one block is created, one Mapper is launched, and the block is replicated 3 times across DataNodes. Running `hdfs fsck` on this file would show: 1 block, replication factor 3, block size ~100 bytes, and the addresses of the 3 DataNodes holding replicas.

**Example 2: Scaling with dataset size**
The Lab 07 performance table illustrates how HDFS block splitting drives MapReduce parallelism. A 5 MB file fits in 1 block → 1 Mapper. A 200 MB file spans 2 blocks (2 × 128 MB — the second block holds the remaining ~72 MB) → 2 Mappers. A 1 GB file becomes 8 blocks → 8 Mappers. The number of Mappers is determined by the number of InputSplits, which by default aligns with the number of HDFS blocks.

**Example 3: Pseudo-distributed mode on Windows**
Lab 06 configures pseudo-distributed mode on a single Windows machine. All five Hadoop daemons — NameNode, DataNode, ResourceManager, NodeManager, SecondaryNameNode — run as separate JVM processes on the same machine (verified with `jps`). Ports used: NameNode web UI at 9870, DataNode at 9864, NodeManager at 8042, ResourceManager at 8088. Despite running on one machine, HDFS still splits files into blocks, replicates them (to the single available DataNode), and routes all metadata through the NameNode — faithfully simulating a real cluster at small scale.

## Evidence from sources

Lab 06 (HDFS and CLI) provides the authoritative architecture description: "HDFS splits large files into blocks (default 128 MB) and distributes them across DataNodes." It specifies the Master–Slave role assignments: "NameNode stores metadata (file names, block locations, permissions). Acts as the master node. DataNode stores actual data blocks." The same lab describes block replication: "Files are divided into blocks. Blocks are replicated (default replication factor = 3). Replication ensures fault tolerance and data reliability."

The Lab 01 installation manual identifies HDFS as one of Hadoop's four core layers: "A distributed file-system that provides high-throughput access to application data on the community machines thus providing very high aggregate bandwidth across the cluster."

Lab 07 (MapReduce Programming Model) reinforces how HDFS block count drives parallelism: the observation table maps dataset sizes to block counts to Mapper counts, showing the direct relationship. The performance observation table treats block size, number of blocks, mappers, and reducers as key experimental variables.

> "The NameNode acts as the directory (Metadata), while DataNode stores the actual data blocks. In Pseudo-distributed mode, all these daemons run on a single machine but simulate a real cluster environment."
> — CMP604 Lab 06 - HDFS Infrastructure, Configuration, and CLI Operations, p.1

## Connections to other concepts

- [[Hadoop-Ecosystem]] — HDFS is Hadoop's storage layer; all Hadoop components depend on it for input/output
- [[MapReduce-Programming-Model]] — MapReduce reads input from HDFS and writes output back to HDFS; block count determines Mapper count
- [[Apache-Spark-and-RDD]] — Spark reads from and writes to HDFS just like MapReduce, using it as the persistent data layer
- [[DAG-in-Spark]] — Spark's DAG source vertices correspond to `sc.textFile("hdfs://...")` calls that load HDFS data into RDDs

## Common misconceptions

- **Misconception:** The NameNode stores the actual file data.
  **Reality:** The NameNode stores only metadata (filenames, block locations, permissions). All actual data bytes live on DataNodes. This separation is what allows the NameNode to track millions of files without needing petabytes of storage itself.

- **Misconception:** HDFS is good for small files and random access.
  **Reality:** HDFS is designed for large files and sequential reads. Storing millions of small files is a known "small files problem" — each file requires a metadata entry in the NameNode's RAM, which can exhaust NameNode memory. For random access patterns, HBase (which sits on top of HDFS) is the appropriate tool.

- **Misconception:** Increasing replication factor always improves performance.
  **Reality:** Higher replication uses more storage and increases write overhead (more DataNodes must confirm receipt of each block). It improves read availability and fault tolerance but at a cost. The default of 3 is a carefully chosen trade-off.

## Questions to explore

- How does HDFS High Availability (HA) with Zookeeper eliminate the NameNode single-point-of-failure?
- What is the "small files problem" and how does HAR (Hadoop Archive) mitigate it?
- How do cloud-based object stores (S3, GCS) compare to HDFS for big data workloads?
