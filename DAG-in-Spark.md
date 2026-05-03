---
title: "DAG in Spark"
tags:
  - bda
  - spark
  - dag
  - execution-model
date: 2026-05-03
related:
  - "[[Apache-Spark-and-RDD]]"
  - "[[MapReduce-Programming-Model]]"
  - "[[Hadoop-Ecosystem]]"
source-count: 3
---

# DAG in Spark

## What it is

A Directed Acyclic Graph (DAG) is a mathematical graph structure where edges have direction (one-way, like a one-way street) and there are no cycles (you can never follow edges and return to where you started). In the context of Apache Spark, the DAG is the internal execution plan that represents all the transformations applied to RDDs before an action triggers computation.

When you write a chain of Spark transformations, Spark does not execute them immediately. Instead, it builds a DAG — a graph where each node is an RDD and each directed edge is a transformation that produced it from its parent. When an action (like `collect()` or `count()`) is called, Spark submits this DAG to the **DAG Scheduler**, which translates it into a physical execution plan of stages and tasks.

The DAG concept is also broader than Spark. A Directed Acyclic Graph appears in many computing contexts: data pipeline orchestration tools like Apache Airflow use DAGs to represent task dependencies ("clean data" must finish before "train model"), and Git's commit history is a DAG (commits flow forward in time and a commit cannot be its own ancestor). The CMP604 Practice Lab specifically explores DAG properties — topological sorting, longest path computation, and Lowest Common Ancestor — as algorithmic foundations independent of Spark.

## How it works

**DAG construction and execution in Spark:**

When Spark receives a chain of transformations, it records them lazily in a DAG. The critical structural distinction is between narrow and wide transformations, because this determines how the DAG is cut into stages:

- **Narrow transformations** (e.g., `map()`, `filter()`, `flatMap()`) have a one-to-one dependency between input and output partitions. They do not require data to be shuffled across the network. Multiple narrow transformations are **pipelined** into a single stage — they execute sequentially on each partition without inter-node communication.

- **Wide transformations** (e.g., `reduceByKey()`, `groupByKey()`, `join()`, `sortBy()`) require data from multiple input partitions to be combined into output partitions. This requires a **shuffle** — data is written to disk, transferred across the network, and re-partitioned. Each wide transformation creates a **stage boundary**: Spark must complete the preceding stage (and the shuffle write) before the next stage (shuffle read + downstream transformations) can begin.

**Stages, Tasks, and Partitions:**
- A **stage** is a group of transformations that can be executed together without a shuffle.
- A **task** is the smallest unit of execution — one task runs on one partition in one stage. If a stage processes an RDD with 4 partitions, 4 tasks are launched for that stage.
- Tasks within a stage are independent and run in parallel across executor nodes.

**DAG Scheduler responsibilities:**
1. Receives the logical DAG when an action is triggered
2. Identifies stage boundaries at shuffle points
3. Submits stages to the Task Scheduler in dependency order
4. Handles stage retry on failure

**Topological sort** underlies DAG execution: in the `practicelab.py` code from Lab 08, a `DAGNode` class tracks parent dependencies. The `assign_stages()` function uses DFS-based topological traversal to assign stage numbers, and `run_execution()` launches tasks for each stage using Python threads — a faithful simulation of how Spark internally schedules stages.

**Longest path in a weighted DAG** (from the Practice Lab DAG.py / `1.py`):
```python
def longest_path(self, source):
    topo = self.topological_sort()   # Kahn's algorithm with in-degree queue
    dist = [-inf] * self.V
    dist[source] = 0
    for u in topo:
        if dist[u] != -inf:
            for v, weight in self.graph[u]:
                dist[v] = max(dist[v], dist[u] + weight)
    return dist
```
This runs in O(V + E) — linear time — because DAGs allow topological ordering. In a general graph with cycles, finding the longest path is NP-Hard.

**Spark UI DAG visualisation:** In the Spark Web UI (port 4040), each job shows a "DAG Visualization" tab where you can see the exact stage breakdown, which transformations were pipelined, and where shuffle boundaries occur. This is an essential debugging and performance tuning tool.

## Why it matters

The DAG model is what gives Spark its performance advantages over MapReduce. MapReduce has a fixed two-stage pipeline: Map → Shuffle → Reduce. Every job — no matter how complex — fits this template, and intermediate results between multi-step jobs must be written to HDFS. Spark's DAG generalises this: a 10-step computation can be represented as a single DAG where Spark's optimizer pipelines narrow transformations, eliminating unnecessary disk writes.

Lazy evaluation enabled by the DAG allows Spark's Catalyst optimizer (for DataFrames) and the DAG Scheduler (for RDDs) to apply optimisations that would be impossible if each transformation executed immediately. For example, Spark can recognise that a `filter()` applied after a `map()` can be re-ordered as a `filter()` before the `map()` (predicate pushdown), reducing the volume of data processed in every subsequent step.

Fault tolerance through lineage is another critical benefit. Because the DAG records exactly how every RDD was derived from its parents, Spark can recompute any lost partition by replaying only the relevant path in the DAG — without needing to replicate all intermediate data.

## Concrete examples

**Example 1: RDD DAG in practicelab.py**
The `practicelab.py` script from Lab 08 explicitly constructs an RDD-style DAG:
```
Read File → Map → Filter → ReduceByKey (wide/shuffle) → Collect
```
`ReduceByKey` is marked `wide=True`, creating a stage boundary. The script assigns: Stage 0 = Read+Map+Filter, Stage 1 = ReduceByKey+Collect. It then launches 3 parallel threads per stage to simulate Spark tasks, and renders the DAG as an SVG using Graphviz — nodes are colour-coded by stage (light blue = Stage 0, light green = Stage 1).

**Example 2: SQL-equivalent DAG in practicelab.py**
The SQL-equivalent DAG simulates the execution plan for `SELECT dept, COUNT(*) FROM employees WHERE salary > 50000 JOIN departments GROUP BY dept`:
```
Scan Employees → Filter Salary > 50000 ─┐
                                         ├→ Join (wide) → Group By Dept (wide) → Count → Project
Scan Departments ───────────────────────┘
```
This DAG has two wide transformations (Join and Group By), creating three stages. The script produces a `sql_dag.svg` visualisation.

**Example 3: IPL analysis DAG in ipl_analysis.py**
When `top5.take(10)` is called in `ipl_analysis.py`, Spark constructs the following logical DAG:
```
textFile(matches.csv) ─┐
                        ├→ join → map → combineByKey (wide) → mapValues → take
textFile(deliveries.csv)─→ map → filter → map ─┘
```
The `join` and `combineByKey` operations are wide transformations that create stage boundaries. Spark's DAG Scheduler splits this into 3 stages, with tasks launched per partition for each stage. The total task count = partitions × stages.

## Evidence from sources

The Lab 08 docx defines DAG clearly: "When transformations are applied to RDDs, Spark builds a DAG (Directed Acyclic Graph) representing the computation plan. The DAG is only executed when an action is called. This allows Spark's optimizer to combine multiple operations into efficient pipeline stages, reducing unnecessary computation."

The Practice Lab DAG PDF introduces the general concept: "A Directed Acyclic Graph (DAG) is a fundamental structure in computer science. Directed: edges have a specific direction. Acyclic: there are no cycles. If you start at one node and follow the arrows, you can never loop back to where you started." It also notes the time complexity advantage: "Most DAG algorithms (Topological Sort, Shortest/Longest Path) run in O(V + E)."

Lab 08 reflection questions (from the exercise PDF) reinforce the stage/shuffle mechanics: "When does a new stage get created in Spark? — A new stage begins at every wide transformation (shuffle boundary), such as reduceByKey, groupByKey, or join." And: "If an RDD has 4 partitions, how many tasks will be created in a stage? — 4 tasks."

> "When transformations are applied to RDDs, Spark builds a DAG (Directed Acyclic Graph) representing the computation plan. The DAG is only executed when an action is called."
> — Lab_08_Apache_Spark_RDD.docx, p.1

> "Think of a DAG as a 'flow' where everything moves forward."
> — CMP604 Practice Lab - Directed Acyclic Graph, p.1

## Connections to other concepts

- [[Apache-Spark-and-RDD]] — The DAG is how Spark implements lazy evaluation for RDDs; transformations build the DAG, actions execute it
- [[MapReduce-Programming-Model]] — MapReduce has a fixed linear pipeline (Map → Shuffle → Reduce); Spark's DAG is a generalisation that supports multi-stage, branching computation graphs
- [[HDFS-Architecture]] — Source vertices in a Spark DAG typically correspond to `sc.textFile("hdfs://...")` calls reading HDFS data

## Common misconceptions

- **Misconception:** Spark creates the DAG when you define transformations.
  **Reality:** Spark records transformations lazily and builds the DAG internally, but the DAG is only finalised and submitted to the DAG Scheduler when an action is called. Before the action, no computation occurs and no DAG is "submitted" anywhere — it is just a logical plan in the driver.

- **Misconception:** More stages always means slower execution.
  **Reality:** Stages are created at shuffle boundaries, which involve disk I/O and network transfer. Within a stage, narrow transformations are pipelined for free. Reducing stages by avoiding unnecessary wide transformations (e.g., using `reduceByKey` instead of `groupByKey`) improves performance, but the number of stages alone is not the bottleneck — the shuffle volume is.

- **Misconception:** Caching an RDD eliminates its DAG lineage.
  **Reality:** Caching stores the RDD's materialised data in memory but preserves the lineage. If the cached data is evicted from memory (due to memory pressure), Spark falls back to the lineage to recompute the partition from scratch.

## Questions to explore

- How does the Catalyst optimizer in Spark SQL use the DAG concept to apply query plan optimisations?
- What is the role of checkpointing in breaking long RDD lineages to avoid stack overflows?
- How does Apache Airflow's DAG model differ from Spark's DAG — what does it mean for task scheduling in a data pipeline?
