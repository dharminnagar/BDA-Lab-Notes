---
title: "Pandas and Data Preprocessing"
tags:
  - bda
  - pandas
  - data-preprocessing
  - eda
date: 2026-05-03
related:
  - "[[Hadoop-Ecosystem]]"
  - "[[Apache-Spark-and-RDD]]"
  - "[[MongoDB-and-NoSQL]]"
source-count: 2
---

# Pandas and Data Preprocessing

## What it is

Pandas is the leading open-source Python library for data manipulation and analysis of structured (tabular) data. Built on top of NumPy, it provides high-performance data structures and functions for loading, cleaning, transforming, and analysing datasets that fit in a single machine's memory. The name "Pandas" derives from "panel data" — a term from econometrics for multi-dimensional structured datasets.

In the context of Big Data, Pandas occupies an important role at the *beginning* of the pipeline: it is the tool of choice for Exploratory Data Analysis (EDA), data quality auditing, and preprocessing before data is fed into distributed systems like Hadoop or Spark. When working with samples, prototyping transformations, or handling datasets that fit in RAM (up to a few gigabytes), Pandas is significantly more ergonomic than Spark or MapReduce — you write Python instead of Java, and results appear interactively.

The CMP604 labs use Pandas against an HGV (Heavy Goods Vehicle) telematics dataset — sensor readings from a fleet of trucks covering Speed, RPM, Brake Temperature, Tire PSI, Payload, and Fuel percentage. This dataset embodies the "Veracity" and "Value" dimensions of Big Data's 5 Vs: data is noisy (sensor failures leave NaN values, sensors report impossible readings), and the goal is to extract operational insights (efficiency flags, safety flags, risk scores) from raw telemetry.

## How it works

Pandas centres on two data structures:

- **Series:** A one-dimensional labeled array (like a single spreadsheet column). Supports any data type. Accessed by label index.
- **DataFrame:** A two-dimensional table of rows and columns, each column being a Series. The fundamental object for data analysis — equivalent to a spreadsheet or SQL table.

**Loading and inspecting data:**
```python
df = pd.read_csv("vehicledataset.csv", encoding='latin-1')
df.head()        # first 5 rows
df.info()        # dtypes, non-null counts
df.describe()    # mean, std, min, max, quartiles per column
```

**Column name normalisation** (from Lab 05, `Lab5.py`):
```python
df.columns = (df.columns
    .str.strip()
    .str.lower()
    .str.replace(' ', '_')
    .str.replace('(', '', regex=False)
    .str.replace(')', '', regex=False))
```
Raw telematics headers like `Speed (km/h)` become `speed_kmh` — programmer-friendly identifiers that work cleanly in code.

**Missing value analysis (Veracity):**
```python
missing_count = df.isnull().sum()   # count NaN per column
```
A NaN in `Tire PSI` indicates a sensor failure. The veracity audit identifies which sensors are unreliable and how many records are affected before any analysis begins.

**Preprocessing pipeline with scikit-learn:**
```python
from sklearn.impute import SimpleImputer
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import Pipeline

num_pipeline = Pipeline([
    ('imputer', SimpleImputer(strategy='median')),  # fill NaN with median
    ('scaler', StandardScaler())                     # z-score normalisation
])
clean_data = preprocessor.fit_transform(df)
```
The `Pipeline` chains preprocessing steps so they apply consistently to training and test data. `SimpleImputer` fills missing values (median is robust to outliers); `StandardScaler` normalises all features to zero mean and unit variance — essential before feeding data to distance-based ML models.

**Business logic in Lab2.py (fleet analytics):**

The `Lab2.py` script applies domain-specific rules directly to the DataFrame:

- **Integrity Flag:** Tags rows where sensor readings are physically impossible (negative speed, RPM > 4000, Fuel% > 100) as `FAIL`.
- **Risk Status:** Marks vehicles as `Critical` if Brake Temp > 200°C, RPM > 3500, or Payload > 20,000 kg with Brake Temp > 150°C.
- **FCR (Fuel Consumption Rate):** `FCR = Fuel% / (Payload_tons × Distance_km)` — a custom efficiency metric.
- **Safety Flag:** `Unsafe` if Brake Temp > 180°C, Tire PSI < 80, or Speed > 120 km/h.
- **Efficiency Status:** Compares each vehicle's FCR against the fleet average — vehicles above average are `INEFFICIENT`.

## Why it matters

Pandas is the entry point for virtually every data science and big data project. Even when the final processing runs on Spark or in a database, the initial data exploration, schema understanding, and prototype transformation logic is almost always written in Pandas first. The library's syntax is concise, intuitive, and interactive in Jupyter notebooks — enabling the rapid hypothesis-test cycles that characterise good data analysis.

The 5 Vs of Big Data framework taught through this lab illustrates why preprocessing is not optional:
- **Veracity (reliability):** Missing sensor values and impossible readings must be identified and handled before any analysis.
- **Value (usefulness):** Raw telemetry has no value until transformed into insights like FCR, Risk Status, and Safety Flags that fleet managers can act on.

Understanding Pandas preprocessing also prepares students for Spark DataFrames, which use nearly identical APIs but execute in a distributed manner — the conceptual jump from `df.groupby()` in Pandas to `.groupByKey()` in Spark RDDs or `df.groupBy()` in Spark DataFrames is much smaller once Pandas is understood.

## Concrete examples

**Example 1: Streaming simulation (Lab2.py)**
```python
for _, row in df.iterrows():
    print(row.to_dict())
    time.sleep(1)
```
This loop reads the HGV dataset row-by-row with a 1-second delay, simulating a live telematics stream. It illustrates how a real streaming ingestion pipeline would consume sensor data — each iteration represents one telemetry event arriving from a truck.

**Example 2: Correlation analysis**
```python
df[['Payload (kg)', 'Brake Temp (°C)', 'RPM', 'Speed (km/h)']].corr()
```
This one-liner computes the Pearson correlation matrix between four key telemetry variables. A high positive correlation between Payload and Brake Temperature, for example, would indicate that heavier loads cause brake overheating — an actionable insight for fleet maintenance scheduling.

**Example 3: Boxplot for outlier detection (Lab 05)**
```python
sns.boxplot(data=df, y='brake_temp_c', color='orange')
```
A boxplot visualises the distribution of brake temperatures across the fleet. The "whiskers" show the expected range; dots beyond the whiskers are statistical outliers — trucks with dangerously overheating brakes. This visual approach makes outlier identification immediate and intuitive, far more so than inspecting the raw `.describe()` output.

## Evidence from sources

Lab 05 (Pandas and Data Preprocessing) introduces the library's purpose: "Pandas is the leading open-source library for data manipulation and analysis in Python, designed to work with structured (tabular) data similar to spreadsheets or SQL tables." It explicitly links Pandas to the Big Data 5 Vs framework: "As per the Heavy Goods Carrier Case Study, modern HGVs generate massive amounts of data via Telematics, Safety Sensors, and Engine Diagnostics. However, this data is often 'noisy'."

Lab 02 (`Lab2.py`) demonstrates the practical application: integrity flags, risk status classification, FCR calculation, safety flagging, and efficiency status — all implemented using vectorised Pandas operations (`np.where()`, `.apply()`) rather than Python loops, illustrating how Pandas enables efficient processing of entire columns at once.

Lab 01 (Big Data and Analysis Lab 1.docx) provides real data quality observations: "duplicate transaction ids", "price cannot be negative and error and missing", "customer ratings have to be in 1-5, but here they are negative and also above 5", "dates are in different formats". These are exactly the Veracity problems that the Pandas preprocessing pipeline in Lab 05 is designed to detect and fix.

## Connections to other concepts

- [[Hadoop-Ecosystem]] — Pandas handles single-machine preprocessing; Hadoop/Spark scale the same transformations across distributed datasets
- [[Apache-Spark-and-RDD]] — Spark DataFrames share Pandas' conceptual model (rows, columns, groupBy) but distribute computation; Pandas expertise transfers directly
- [[MongoDB-and-NoSQL]] — Lab 10 uses Pandas to convert a CSV to JSON (`df.to_json()`) for import into MongoDB — Pandas bridges structured and document-based storage

## Common misconceptions

- **Misconception:** Pandas can handle any dataset size.
  **Reality:** Pandas loads data entirely into a single machine's RAM. For datasets larger than a few gigabytes, memory errors occur. For truly large-scale data, Spark DataFrames (distributed) or Dask (parallel Pandas-like library) are the appropriate tools.

- **Misconception:** `fillna()` with mean is always the right way to handle missing values.
  **Reality:** Mean imputation is sensitive to outliers. The Lab 05 pipeline uses median imputation via `SimpleImputer(strategy='median')` because sensor data with extreme outliers (e.g., a faulty sensor reporting 500 km/h) would distort the mean, making median a more robust imputation strategy.

- **Misconception:** `.iterrows()` is the efficient way to process a DataFrame row-by-row.
  **Reality:** `.iterrows()` is extremely slow for large DataFrames because it bypasses NumPy's vectorised operations. It is used in Lab 02 intentionally to simulate a streaming scenario. For actual data processing, vectorised operations (`df['col'].apply()`, `np.where()`) are orders of magnitude faster.

## Questions to explore

- How does Dask extend Pandas' API to handle datasets larger than RAM on a single machine or across a cluster?
- When should you use `transform()` vs `apply()` in Pandas groupby operations?
- How does the `ColumnTransformer` in scikit-learn allow applying different preprocessing pipelines to different column subsets?
