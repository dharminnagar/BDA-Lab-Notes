---
title: "MongoDB and NoSQL"
tags:
  - bda
  - mongodb
  - nosql
  - document-database
date: 2026-05-03
related:
  - "[[SQL-vs-Big-Data-Systems]]"
  - "[[Pandas-Data-Preprocessing]]"
  - "[[Hadoop-Ecosystem]]"
source-count: 3
---

# MongoDB and NoSQL

## What it is

MongoDB is a document-oriented NoSQL database that stores data as JSON-like documents (BSON — Binary JSON) rather than rows and columns in relational tables. It is one of the most widely used NoSQL databases and represents the "document model" category of NoSQL systems, alongside key-value stores (Redis), column-family stores (Apache Cassandra, HBase), and graph databases (Neo4j).

The "NoSQL" label means "Not Only SQL" — not an absence of query capability, but a recognition that relational SQL databases are not the right tool for every data management problem. MongoDB was designed to handle the challenges that relational databases struggle with at scale: semi-structured data where the schema is not fixed, documents with deeply nested structures that would require many JOIN operations in SQL, and horizontal scaling across commodity hardware without expensive schema migrations.

In the CMP604 lab, MongoDB is used to ingest and query a Facebook social media posts dataset (`facebook.csv` / `facebook.json`) — a use case that illustrates document database strengths: each social media post has a variable structure, reactions/comments/shares vary across posts, and the data needs to be queried flexibly without committing to a rigid schema upfront.

## How it works

**Data model:** MongoDB stores data as collections of documents. A **document** is a JSON object (stored as BSON) that can contain nested objects and arrays. Unlike SQL tables, documents in the same collection do not need to have identical fields — this is the "flexible schema" that distinguishes MongoDB from relational databases.

**MongoDB shell operations (mongosh):**

*Setup:*
```bash
mongod                    # start MongoDB server
mongosh                   # open interactive shell
use social_media          # switch to/create database
```

*Import:*
```bash
# Import CSV directly
mongoimport --db social_media --collection facebook_posts \
  --type csv --headerline --file facebook.csv

# Or import JSON (converted from CSV using Pandas)
mongoimport --db social_media --collection posts --file facebook.json
```

**CRUD Operations with SQL comparison:**

| Operation | MongoDB | SQL Equivalent |
|-----------|---------|---------------|
| Read all | `db.facebook_posts.find()` | `SELECT * FROM facebook_posts;` |
| Filter | `db.facebook_posts.find({num_reactions: {$gt: 500}})` | `WHERE num_reactions > 500` |
| Project fields | `db.facebook_posts.find({}, {status_type: 1, _id: 0})` | `SELECT status_type FROM ...` |
| Update one | `db.facebook_posts.updateOne({status_id:"1"}, {$set:{num_reactions:999}})` | `UPDATE ... SET ... WHERE ...` |
| Update many | `db.facebook_posts.updateMany({status_type:"photo"}, {$set:{category:"image_post"}})` | `UPDATE ... WHERE status_type='photo'` |
| Delete one | `db.facebook_posts.deleteOne({status_id:"1"})` | `DELETE FROM ... WHERE ...` |
| Delete many | `db.facebook_posts.deleteMany({num_reactions:{$lt:10}})` | `DELETE ... WHERE num_reactions < 10` |

**Aggregation pipeline** (equivalent to SQL GROUP BY):
```javascript
db.facebook_posts.aggregate([
  {$group: {_id: "$status_type", total_reactions: {$sum: "$num_reactions"}}}
])
```
This is equivalent to: `SELECT status_type, SUM(num_reactions) FROM facebook_posts GROUP BY status_type;`

A critical MongoDB advantage demonstrated in Lab 10: `updateMany()` can add a new field (`category`) to matching documents without any schema migration step. In SQL, adding a new column requires `ALTER TABLE` — a potentially expensive operation on large tables that locks the table or requires careful migration planning.

**Dataset preparation** (Pandas → MongoDB pipeline from `Lab 10/test.py`):
```python
import pandas as pd
df = pd.read_csv("facebook.csv")
df.to_json("facebook.json", orient="records", lines=True)
```
Converts the CSV to newline-delimited JSON, which `mongoimport` then loads as individual documents — one document per line/row.

## Why it matters

MongoDB and NoSQL databases address the mismatch between how data naturally appears in many modern applications and how relational databases want data to be structured. Social media posts, product catalogues, user profiles, sensor readings, and log files are all naturally document-shaped — they have variable fields, nested structures, and do not map cleanly to flat tables without extensive JOIN operations.

At scale, relational databases face a fundamental challenge: they scale *vertically* (bigger, more expensive servers) but not easily *horizontally* (more, cheaper servers). MongoDB is designed for horizontal sharding — distributing data across many servers — which aligns with big data's commodity hardware philosophy. This makes MongoDB a natural fit alongside HDFS/Hadoop for organisations handling large volumes of semi-structured data.

The schema flexibility also matters for agile development: in a relational database, adding a new field to all records requires a schema migration. In MongoDB, you simply start storing documents with the new field — existing documents without the field still work fine. This dramatically reduces the friction of evolving a data model over time.

## Concrete examples

**Example 1: Schema flexibility in action**
The `updateMany()` operation in Lab 10 adds a `category` field to all documents where `status_type = "photo"`:
```javascript
db.facebook_posts.updateMany(
  {status_type: "photo"},
  {$set: {category: "image_post"}}
)
```
The lab explicitly notes: "MongoDB allows adding new field without schema change." Documents where `status_type != "photo"` simply lack the `category` field — the collection now has heterogeneous documents, which is perfectly valid in MongoDB but impossible in a relational table without a nullable column added via `ALTER TABLE`.

**Example 2: Query operators vs SQL WHERE**
MongoDB uses a rich set of query operators that map to SQL WHERE conditions but work on JSON documents:
- `{$gt: 500}` → `> 500`
- `{$lt: 10}` → `< 10`
- `{$in: ["video", "photo"]}` → `IN ('video', 'photo')`
Finding all posts with more than 500 reactions: `db.facebook_posts.find({num_reactions: {$gt: 500}})` — note that no JOIN is needed because all relevant data is already in a single document, unlike a normalised relational schema where post data and reaction data might be in separate tables.

**Example 3: Aggregation for analytics**
Average reactions per post type:
```javascript
db.facebook_posts.aggregate([
  {$group: {_id: null, avgReactions: {$avg: "$num_reactions"}}}
])
```
Sorted top 10 most-reacted posts:
```javascript
db.facebook_posts.find().sort({num_reactions: -1}).limit(10)
```
This is equivalent to: `SELECT * FROM facebook_posts ORDER BY num_reactions DESC LIMIT 10;`

## Evidence from sources

Lab 10 (MongoDB Installation) states the purpose: "To install and configure a NoSQL environment and to understand and analyze how it overcomes limitations of relational databases in handling large-scale, semi-structured data."

The CRUD Operations PDF provides a detailed comparison table: "Feature | MongoDB | SQL — Schema: Flexible / Fixed — Data Model: Document / Table — Schema Change: Easy / Requires ALTER — Joins: Rare / Frequent — Nested Data: Supported / Difficult."

The CSV-to-JSON pipeline in `test.py` and the `mongoimport` command in Lab 10 demonstrate the practical data loading workflow that bridges Pandas (structured analysis) and MongoDB (document storage).

> "Observation: MongoDB allows adding new field without schema change."
> — CRUD Operation - MongoDB Vs SQL.pdf, p.3

## Connections to other concepts

- [[SQL-vs-Big-Data-Systems]] — MongoDB represents the NoSQL alternative to SQL; the CRUD lab explicitly compares MongoDB operations with SQL equivalents
- [[Pandas-Data-Preprocessing]] — Pandas is used to convert CSV to JSON for MongoDB import; `df.to_json()` bridges the two systems
- [[Hadoop-Ecosystem]] — Both MongoDB and Hadoop handle large-scale data, but for different use cases: MongoDB for operational queries on documents, Hadoop/HDFS for batch analytics on files

## Common misconceptions

- **Misconception:** NoSQL databases cannot do joins.
  **Reality:** MongoDB supports `$lookup` (a left outer join between collections) in aggregation pipelines. However, MongoDB discourages frequent joins by encouraging a denormalised data model where related data is embedded in the same document. The design philosophy is to avoid joins at query time by structuring data for the access patterns you need.

- **Misconception:** MongoDB has no schema.
  **Reality:** MongoDB has a "flexible schema" — documents in a collection can have different fields, but in practice, most well-designed MongoDB applications have an implicit schema defined by the application code. MongoDB also supports JSON Schema validation to enforce field types and required fields when needed.

- **Misconception:** MongoDB is always better than SQL for big data.
  **Reality:** MongoDB excels at flexible, document-shaped data with high write throughput and horizontal scaling. Relational databases are better for structured data with complex multi-table relationships, strong ACID transaction requirements, and analytical workloads (though Spark SQL now handles distributed analytics). The right tool depends on the data shape and access patterns.

## Questions to explore

- How does MongoDB's sharding mechanism distribute documents across multiple servers?
- What is the difference between embedding related data in a single document vs referencing another collection, and how do you decide?
- How does MongoDB Atlas (managed cloud MongoDB) integrate with data lake and streaming architectures?
