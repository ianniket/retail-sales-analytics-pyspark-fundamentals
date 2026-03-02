# 🛒 Retail Sales Analytics – PySpark ETL Pipeline

## 📌 Projecyt Overview

This project is a **complete PySpark ETL pipeline** built for a retail chain with **50 stores**, **500 products**, and **200,000 daily sales transactions**.

The goal is to learn how real-world data engineering works by building a **Bronze → Silver → Gold** data pipeline using **Apache Spark** on **Databricks**. Each layer cleans, transforms, and enriches the data until it is ready for business analytics.

> 💡 **ETL** stands for **Extract, Transform, Load** — the standard process for moving and preparing data in data engineering.

---

## 🏗️ What is Bronze → Silver → Gold?

This is a popular **Data Lakehouse** pattern used in industry. Think of it like refining raw ore into pure gold:

```
📦 Raw CSV Files  →  🥉 Bronze  →  🥈 Silver  →  🥇 Gold
   (Messy data)      (Load it)    (Clean it)    (Analyze it)
```

| Layer | What Happens Here | Tables Created |
|---|---|---|
| 🥉 **Bronze** | Load raw data as-is, no changes | `sales`, `products`, `stores` |
| 🥈 **Silver** | Clean bad data, fix types, add new columns | `sales_silver` |
| 🥇 **Gold** | Join tables, run SQL, apply window functions, save final output | `sales_gold` |

---

## 📁 Project Structure

```
new capstones/
│
├── newcap_bronze.ipynb         ← STEP 1   : Load raw CSV data (Bronze Layer)
├── newcap_silver.ipynb         ← STEP 2   : Clean & transform data (Silver Layer)
├── newcap_gold.ipynb           ← STEP 3-6 : Join, SQL, Window Functions, Save (Gold Layer)
├── newcap_step7_sparkui.ipynb  ← STEP 7   : Analyze job performance in Spark UI
├── newcap_optimization.ipynb   ← STEP 8   : Optimize joins using Broadcast Join
│
├── OneDrive_1_26-02-2026/
│   ├── sales.csv               ← 200,000 sales transactions
│   ├── products.csv            ← 500 products
│   └── stores.csv              ← 50 store locations
│
├── Screenshot 2026-02-27 124505.png  ← Spark UI screenshot (Step 7)
└── README.md                   ← This file
```

---

## 🚀 How to Run (Step by Step)

> Run the notebooks in this exact order. Each notebook depends on the previous one.

1. Upload `sales.csv`, `products.csv`, `stores.csv` to Databricks
2. Open and run → `newcap_bronze.ipynb`
3. Open and run → `newcap_silver.ipynb`
4. Open and run → `newcap_gold.ipynb`
5. Open and run → `newcap_step7_sparkui.ipynb`
6. Open and run → `newcap_optimization.ipynb`

---

## 📔 Step-by-Step Notebook Guide

---

### 🥉 STEP 1 — Bronze Layer (`newcap_bronze.ipynb`)
**Goal: Load raw data and understand what we're working with**

We read the CSV files into Spark DataFrames using:
```python
spark.read.option("header", "true").option("inferSchema", "true").csv("path/to/file.csv")
```
- `header=true` → first row is column names
- `inferSchema=true` → Spark automatically detects data types

**What we found in raw data (data quality issues):**
| Issue | Count |
|---|---|
| Rows with negative quantity | 57,169 |
| Duplicate `sale_id` records | 500 |
| Null `product_id` / `store_id` | 0 |

**Total raw rows:** Sales = 200,000 | Products = 500 | Stores = 50

---

### 🥈 STEP 2 — Silver Layer (`newcap_silver.ipynb`)
**Goal: Clean the bad data and prepare it for analysis**

| What We Did | How We Did It |
|---|---|
| Remove negative quantity rows | `.filter(col("quantity") > 0)` |
| Remove zero price rows | `.filter(col("price") > 0)` |
| Remove duplicate sale IDs | `.dropDuplicates(["sale_id"])` |
| Cast quantity to Integer | `.withColumn("quantity", col("quantity").cast(IntegerType()))` |
| Create `total_amount` column | `quantity × price` |
| Create `sale_date` column | `to_date(sale_timestamp)` |
| Check future timestamps | `filter(sale_timestamp > current_timestamp())` → 0 found ✅ |

**Result:** 200,000 raw rows → **142,561 clean rows** saved as Delta table `sales_silver`

---

### 🥇 STEP 3 — SQL Queries (`newcap_gold.ipynb`)
**Goal: Run business analytics queries using Spark SQL**

We registered the DataFrame as a **temporary SQL view**:
```python
sales_enriched_df.createOrReplaceTempView("sales_gold_view")
```

Then ran SQL queries just like regular SQL:

| Query | Result |
|---|---|
| Total revenue across all stores | **₹651,843,291** |
| Top product by revenue | P0459 – ₹53,220,315 |
| Daily sales totals | Ordered by date from 2021 onwards |
| Store with highest revenue | S021 – ₹13,844,889 |

---

### 🥇 STEP 4 — Multi-Table Joins (`newcap_gold.ipynb`)
**Goal: Enrich sales data by joining with product and store details**

```python
# Join 1: Add product_name, category from products table
# Join 2: Add store_name, city, state from stores table
sales_enriched_df = silver_sales_df \
    .join(products_df, on="product_id", how="inner") \
    .join(stores_df,   on="store_id",   how="inner")
```

**Validation:**
- Unmatched `product_id` values: **0** ✅
- Unmatched `store_id` values: **0** ✅
- Rows before join: 142,561 | Rows after join: **142,561** (no data lost)

---

### 🥇 STEP 5 — Window Functions (`newcap_gold.ipynb`)
**Goal: Calculate running totals and rankings using Window Functions**

> 💡 **Window Functions** let you calculate things like running totals and rankings **without collapsing rows** (unlike GROUP BY).

| Window Function | What It Does |
|---|---|
| `sum().over(window)` ordered by store + time | Running revenue total per store |
| `sum().over(window)` ordered by product + time | Cumulative revenue per product |
| `rank().over(window)` ordered by daily revenue | Rank products within each day |
| `row_number().over(window)` | Unique sequential rank per day |

---

### 🥇 STEP 6 — Save Gold Layer (`newcap_gold.ipynb`)
**Goal: Save final data in Delta Lake format and test write modes**

```python
# OVERWRITE mode → deletes existing data and writes fresh
df.write.format("delta").mode("overwrite").saveAsTable("sales_gold")

# APPEND mode → keeps existing data and adds new rows on top
df.write.format("delta").mode("append").saveAsTable("sales_gold")
# Result: row count doubles (same data added twice)
```

> 💡 **Delta Lake** = Parquet files + ACID transaction logs. It supports time travel, schema enforcement, and both batch/streaming.

---

### 🔍 STEP 7 — Spark UI Analysis (`newcap_step7_sparkui.ipynb`)
**Goal: Understand how Spark executes jobs internally**

We triggered a join and analyzed it in the Spark UI Query Profile:

| Metric | Observed Value |
|---|---|
| Join type used | **Photon Broadcast Hash Join** |
| Products table shuffled | 500 rows (very small) |
| Shuffle time | ~2 ms |
| Total query time | **~518 ms** |
| Join execution time | ~4 ms |
| Input rows | 142,561 sales + 500 products |
| Output rows | 142,561 ✅ |

**Key Insight:** Spark automatically chose **Broadcast Hash Join** because the products table (500 rows) is tiny — so it sent a copy to every executor instead of doing an expensive shuffle.

📸 *See `Screenshot 2026-02-27 124505.png` for the actual Spark UI screenshot.*

---

### ⚡ STEP 8 — Broadcast Join Optimization (`newcap_optimization.ipynb`)
**Goal: Understand data skew and how broadcast joins fix it**

**Data Skew Found:**
- Product `P0454` appeared **11,676 times** in sales
- Most products appeared only ~285 times
- This uneven distribution = **data skew** → can slow down joins

**Two Join Strategies Compared:**

```python
# Strategy 1: Shuffle Join (slow - both tables must be redistributed)
shuffle_join = sales_df.hint("shuffle_hash").join(products_df, on="product_id")

# Strategy 2: Broadcast Join (fast - small table sent to all executors)
broadcast_join = sales_df.join(broadcast(products_df), on="product_id")
```

| Strategy | Physical Plan | Data Shuffled | Speed |
|---|---|---|---|
| Shuffle Hash Join | `PhotonShuffledHashJoin` | Both tables shuffled | Slower |
| Broadcast Join | `PhotonBroadcastHashJoin` | Only 500 rows (products) | ✅ Faster |

We used `.explain(True)` to read the full execution plan and confirm which strategy Spark used.

---

## 📊 Dataset Summary

| Table | Rows | Description |
|---|---|---|
| `sales` (raw Bronze) | 200,000 | Raw transactions with some bad data |
| `sales_silver` (cleaned) | 142,561 | Filtered, typed, enriched with calculated columns |
| `products` | 500 | Product catalog with names, categories, prices |
| `stores` | 50 | Store locations with city, state, store type |

---

## 🛠️ Technologies Used

| Tool | What It's Used For |
|---|---|
| **PySpark** | Processing large data in parallel across a cluster |
| **Databricks** (Free Edition) | Cloud platform to run Spark notebooks |
| **Delta Lake** | Reliable storage with transactions (like a database on files) |
| **Parquet** | Efficient file format underneath Delta Lake |
| **Spark SQL** | Writing SQL queries directly on DataFrames |
| **Unity Catalog** | Managing tables in `workspace.default.*` namespace |

---

## 🧠 Key Concepts Learned

| Concept | Simple Explanation |
|---|---|
| **Spark Driver** | The brain — coordinates the whole job |
| **Executors** | The workers — do the actual data processing |
| **Job → Stage → Task** | Spark breaks work into smaller and smaller pieces |
| **Shuffle** | Moving data between executors — expensive! |
| **Broadcast Join** | Avoid shuffle by sending small table to all workers |
| **Window Function** | Do calculations across rows without losing them |
| **Bronze/Silver/Gold** | Industry-standard data quality layers in a Lakehouse |
| **Delta Lake** | Parquet + ACID transactions = reliable big data storage |

---

## ✅ Deliverables Checklist

- [x] All 8 steps implemented across 5 Databricks notebooks
- [x] **Bronze Layer** – Raw CSV data loaded with schema and quality checks
- [x] **Silver Layer** – Data cleaned, typed, validated, saved as Delta
- [x] **Gold Layer** – Joined, aggregated, with window functions and Delta output
- [x] **Spark SQL** – 4 analytical queries with real business results
- [x] **Window Functions** – `rank()`, `row_number()`, `sum()` over windows
- [x] **Broadcast Join** – Compared with shuffle join using `.explain(True)`
- [x] **Spark UI Analysis** – Documented with screenshot
- [x] **Append vs Overwrite** – Both modes tested and explained
- [x] **README** – Full documentation of Bronze-Silver-Gold architecture
