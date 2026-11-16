# Project 03 — Sales Data Transformation & Reporting Pipeline

**Version:** 3.1 — Snowflake Warehouse Integration and Consistency Refinements  
**Business domain:** Retail sales analytics  
**Project type:** Daily batch ETL and analytical data warehousing  
**Resume context:** Cognizant professional project  
**Core resume stack:** PySpark, Spark SQL, AWS S3, Parquet, Snowflake  
**Reference implementation stack [SIMULATED]:** Apache Airflow, AWS EMR, S3 raw/curated layers, Snowflake external stage, COPY INTO, star schema  
**Input volume [RESUME]:** Approximately 2 million daily transaction records  
**Performance [RESUME]:** Target 60% reduction in *overall* data processing time, from 45 to 18 minutes

> **Evidence key:** **[RESUME]** is stated in the updated resume. **[ASSUMPTION]** is a proposed architecture or implementation choice. **[SIMULATED]** is an illustrative benchmark, data count or business result, not a measured production result. This is a study/interview reference design, not evidence that assumed configurations or results were implemented at Cognizant. Do not present simulated results as actual achievements.

## Critical consistency refinements

1. **Record grain:** For this reference implementation, each of the approximately 2,000,000 daily *transaction records* is assumed to be **one transaction line item**. Multiple lines may share the same transaction ID. The fact-table grain is one unique combination of \`transaction_id\` and \`line_item_id\`. This is a modeling assumption, not an additional two-million-record dataset.
2. **Baseline and timing scope:** The resume's 45-minute baseline is interpreted as the **overall reporting-data preparation workflow**, not a historical claim that Snowflake already existed. The hypothetical stage comparison below normalizes the baseline and proposed design to equivalent end-to-end work: source read, transformation, storage/warehouse publication and validation. The old system's exact technologies are **unknown**.
3. **Target versus measured:** **18 minutes and 60% are targets**. A target throughput of ~1,852 input rows/second and ~13.5 hours saved across 30 daily runs are calculations assuming that target is reached. Neither is a verified achieved outcome.

---

# 1. Problem Statement

## 1.1 Business context

The sales reporting process brought together three independent business datasets:

- **Sales transaction records:** transaction ID, line-item ID, product ID, store ID, timestamp, quantity, amount.
- **Product master:** product ID, product name, category.
- **Store master:** store ID, name, region.

Sales transactions came from operational systems while product and store attributes came from reference/master-data sources. Teams needed reliable daily views of sales revenue by store, region, category and date.

## 1.2 Challenges

**Fragmented data.** Multiple upstream datasets needed standardization and reliable joins.

**Data quality.** Duplicates, missing identifiers, invalid amounts and inconsistent types could distort reporting.

**Processing time.** The resume describes a **45-minute baseline** and a **target of 18 minutes** for overall data processing.

**Analytical modeling.** A consistent warehouse schema was required for reusable sales metrics and SQL reporting.

## 1.3 Objectives

1. Prepare approximately **2 million sales transaction records per day**.
2. Validate and deduplicate at the transaction-*line* business grain.
3. Use PySpark and Spark SQL to prepare curated datasets.
4. Retain Parquet datasets in AWS S3 for controlled reprocessing.
5. Integrate prepared datasets with Snowflake.
6. Build sales fact and product/store/date dimension tables.
7. Publish validated analytics-ready data.
8. Aim for **45 → 18 minutes**, a **60% reduction** in the full reporting-data preparation workflow.

### Interview explanation

> The business had sales, product and store data from separate systems. We needed consistent daily sales analytics, but there were duplicates, data inconsistencies and slow processing. The existing workflow took approximately 45 minutes. The design uses PySpark and Spark SQL to clean and prepare the data, S3 Parquet as an intermediate layer, and Snowflake fact and dimension tables for analytical reporting. The daily workload is approximately two million transaction records and the performance target is 18 minutes.

---

# 2. Technologies Used

| Technology | Role | Evidence |
|---|---|---|
| Python / PySpark | Distributed batch data preparation | Resume |
| Apache Spark / Spark SQL | Joins, deduplication, transformations and aggregates | Resume |
| AWS S3 | Storage for partitioned, prepared Parquet datasets | Resume |
| Apache Parquet | Compressed columnar file format | Resume |
| Snowflake | Analytical warehouse with fact/dimension models | Resume |
| Snowflake SQL | Loads, dimensions, facts, reporting queries | Design elaboration |
| AWS EMR | Spark execution environment | Assumption |
| Apache Airflow | Daily orchestration and dependencies | Assumption |
| Snowflake external stage + COPY INTO | Bulk file loading from S3 | Assumption |
| Star Schema | Dimensional sales analysis | Compatible with resume; specific tables assumed |

### Why Spark and Snowflake together?

Spark owns **source-level data validation, standardization and deduplication**, while Snowflake owns **warehouse loading, dimension/fact maintenance and analytical reporting**. A single warehouse-only ELT solution could also be appropriate; this hybrid design is chosen to illustrate a Spark-centered processing environment.

### Why S3 and Parquet?

S3 provides durable source/curated storage independent of compute. Parquet is a compressed columnar format suitable for Spark reads and warehouse loads. Retaining immutable outputs allows Snowflake loads to be retried without rerunning Spark.

---

# 3. Engineering Architecture of the Project

## 3.1 End-to-end design [ASSUMPTION]

\`\`\`text
  Operational sales DB      Product master      Store master
           |                       |                 |
           +-----------------------+-----------------+
                                   |
                          Daily incremental exports
                                   |
                          AWS S3 raw layer
                                   |
                        Airflow daily workflow
                                   |
                       AWS EMR / PySpark jobs
                                   |
                 Validate -> clean -> deterministic dedup
                                   |
                     Spark SQL standardization
                                   |
                 AWS S3 curated Parquet by batch ID
                                   |
                 Snowflake storage integration / stage
                                   |
                             COPY INTO
                                   |
                     Snowflake isolated staging
                                   |
               Update DIM_PRODUCT / DIM_STORE / DIM_DATE
                                   |
                  Resolve keys -> MERGE FACT_SALES
                                   |
                 Reconcile -> validate -> publish
                                   |
                 SQL analytics / business reporting
\`\`\`

**Source technologies, actual scheduler, Spark runtime and loading mechanism are not specified in the resume; this is one plausible complete implementation.**

## 3.2 Frequency, size and infrastructure [ASSUMPTION]

- **Schedule:** Daily at 02:00 IST, once all required extracts have arrived.
- **Sales volume:** 2,000,000 transaction-line records/day, by explicit modeling assumption consistent with the resume.
- **Product reference:** ~50,000 product records.
- **Store reference:** ~800 stores.
- **Spark environment:** AWS EMR; illustrative topology 1 primary node and 3 core nodes (4 vCPU/16 GB each). Actual available executors/resources depend on cluster services and allocations.
- **Business grain:** One row per \`(transaction_id, line_item_id)\`. **Do not equate the 2 million lines with 2 million distinct orders.**
- **Load policy:** Immutable batch data, staged validation, Type 1 current-state dimensions, idempotent fact upserts.

### Example raw S3 layout

\`\`\`text
s3://retail-analytics/raw/
  sales/extract_date=2026-11-16/
  products/extract_date=2026-11-16/
  stores/extract_date=2026-11-16/
\`\`\`

The **extract date** is the day a record was delivered; the **transaction date** is the date the sale happened. They may differ for late arrivals.

## 3.3 Ingest and validate source datasets

\`\`\`python
sales_df = spark.read.parquet("s3a://retail-analytics/raw/sales/extract_date=2026-11-16/")
products_df = spark.read.parquet("s3a://retail-analytics/raw/products/extract_date=2026-11-16/")
stores_df = spark.read.parquet("s3a://retail-analytics/raw/stores/extract_date=2026-11-16/")
\`\`\`

The actual job would receive the batch date as an Airflow parameter. Example validations: required keys, parseable timestamps, expected numeric types, \`quantity > 0\` and \`sales_amount >= 0\` for the **simulated sales-only** source. Returns/adjustments require their own documented rules, not blanket rejection.

\`\`\`python
from pyspark.sql.functions import col

valid_sales = sales_df.filter(
    col("transaction_id").isNotNull()
    & col("line_item_id").isNotNull()
    & col("product_id").isNotNull()
    & col("store_id").isNotNull()
    & (col("quantity") > 0)
    & (col("sales_amount") >= 0)
)
\`\`\`

Capture rejected rows with reasons rather than discarding them silently.

## 3.4 Deterministic deduplication

For a given transaction line, choose the most recent valid source version. Timestamp ties require an additional stable source sequence ID or explicit quarantine.

\`\`\`python
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col

w = Window.partitionBy(
    "transaction_id", "line_item_id"
).orderBy(
    col("source_updated_at").desc(),
    col("ingested_at").desc(),
    col("source_sequence_id").desc()
)
sales_clean = (valid_sales
    .withColumn("_rank", row_number().over(w))
    .filter(col("_rank") == 1)
    .drop("_rank"))
\`\`\`

**Why not simply \`dropDuplicates(["transaction_id"])\`?** One order may have several sale lines; deleting them would undercount revenue. Even \`dropDuplicates\` on the composite key may select an arbitrary conflicting version.

## 3.5 Spark SQL processing

Spark standardizes keys, validates reference matches and can enrich rows for quality checks. **Detailed sales lines remain detailed for FACT_SALES**; totals are not collapsed prematurely.

\`\`\`sql
SELECT
    s.transaction_id,
    s.line_item_id,
    s.transaction_date,
    s.product_id,
    s.store_id,
    s.quantity,
    s.sales_amount,
    p.product_name,
    p.category,
    st.region
FROM sales_clean s
LEFT JOIN products_clean p ON s.product_id = p.product_id
LEFT JOIN stores_clean st ON s.store_id = st.store_id;
\`\`\`

Dimension inputs must be unique per source business key or a join can multiply sales lines.

**Design ownership:** Spark can use these joins for enrichment and referential checks, but Snowflake still resolves **surrogate keys** when constructing the warehouse fact table. Avoid duplicate business calculations in both engines.

## 3.6 Curated S3 data

\`\`\`text
s3://retail-analytics/curated/
  sales/batch_id=20261116/
  products/batch_id=20261116/
  stores/batch_id=20261116/
\`\`\`

\`\`\`python
sales_clean.write.mode("overwrite").parquet(
    "s3a://retail-analytics/curated/sales/batch_id=20261116/"
)
\`\`\`

Only an unpublished batch-specific output path may be replaced during a retry. Publication waits for output validation; historical published batches remain intact.

## 3.7 Load S3 Parquet into Snowflake

**Reference strategy:** Authorized S3 storage integration → Snowflake external stage → \`COPY INTO\` → batch-isolated raw staging → typed validated staging.

\`\`\`sql
CREATE OR REPLACE FILE FORMAT SALES_PARQUET_FORMAT TYPE = PARQUET;

CREATE OR REPLACE STAGE SALES_STAGE
URL = 's3://retail-analytics/curated/sales/'
STORAGE_INTEGRATION = SALES_S3_INTEGRATION
FILE_FORMAT = SALES_PARQUET_FORMAT;
\`\`\`

Storage integration \`SALES_S3_INTEGRATION\` must be configured separately with appropriate AWS permissions.

\`\`\`sql
CREATE TABLE IF NOT EXISTS STG_SALES_RAW (
    RECORD VARIANT
);
\`\`\`

Illustrative load for a **batch-isolated empty staging table**:

\`\`\`sql
COPY INTO STG_SALES_RAW
FROM (SELECT $1 FROM @SALES_STAGE/batch_id=20261116/)
FILE_FORMAT = (FORMAT_NAME = SALES_PARQUET_FORMAT);
\`\`\`

For real batch isolation use per-batch staging tables or a controlled truncate/load workflow with exclusive ownership and load audit metadata. Do not mix distinct batches in \`STG_SALES_RAW\` without tagging and filtering them.

**Why staged loading?** It separates file ingestion from warehouse publication, supporting type checks, record reconciliation and retries. Copy/load history alone is not the business-key uniqueness guarantee; the downstream fact MERGE must be idempotent too.

## 3.8 Star Schema

\`\`\`text
          DIM_PRODUCT             DIM_STORE              DIM_DATE
          -----------             ---------              --------
          PRODUCT_KEY             STORE_KEY               DATE_KEY
          PRODUCT_ID              STORE_ID                CALENDAR_DATE
          PRODUCT_NAME            STORE_NAME              MONTH
          CATEGORY                REGION                  QUARTER / YEAR
                  \\                   |                   /
                   \\                  |                  /
                    +-------------- FACT_SALES ---------+
                                   ----------
                                   SALES_KEY
                                   TRANSACTION_ID
                                   LINE_ITEM_ID
                                   PRODUCT_KEY
                                   STORE_KEY
                                   DATE_KEY
                                   QUANTITY
                                   SALES_AMOUNT
                                   BATCH_ID
\`\`\`

**Fact grain:** Exactly one row per unique \`(transaction_id, line_item_id)\`. Each line references one product, one store and one business date.

| Table | Key and purpose |
|---|---|
| FACT_SALES | Measures: quantity and sales amount; transaction-line business key |
| DIM_PRODUCT | PRODUCT_KEY surrogate; product name/category current attributes |
| DIM_STORE | STORE_KEY surrogate; store name/region current attributes |
| DIM_DATE | DATE_KEY, calendar date and reporting calendar attributes |

**Selected dimension strategy [ASSUMPTION]: SCD Type 1** — current product/store attributes overwrite prior descriptive values. Historical reporting then reflects current classifications; SCD Type 2 would be necessary to preserve historical attribute versions.

### Load dimensions before facts

Update product and store dimensions, ensure date keys exist, then resolve dimension surrogate keys when loading fact rows.

\`\`\`sql
MERGE INTO DIM_PRODUCT t
USING STG_PRODUCT s
ON t.PRODUCT_ID = s.PRODUCT_ID
WHEN MATCHED THEN UPDATE SET
    t.PRODUCT_NAME = s.PRODUCT_NAME,
    t.CATEGORY = s.CATEGORY
WHEN NOT MATCHED THEN INSERT
    (PRODUCT_ID, PRODUCT_NAME, CATEGORY)
VALUES (s.PRODUCT_ID, s.PRODUCT_NAME, s.CATEGORY);
\`\`\`

Assumes the surrogate \`PRODUCT_KEY\` is generated by the dimension definition, and \`STG_PRODUCT\` contains one canonical row per \`PRODUCT_ID\`.

### Fact loading

\`\`\`sql
SELECT
    s.TRANSACTION_ID, s.LINE_ITEM_ID,
    p.PRODUCT_KEY, st.STORE_KEY, d.DATE_KEY,
    s.QUANTITY, s.SALES_AMOUNT
FROM STG_SALES s
JOIN DIM_PRODUCT p ON s.PRODUCT_ID = p.PRODUCT_ID
JOIN DIM_STORE st ON s.STORE_ID = st.STORE_ID
JOIN DIM_DATE d ON s.TRANSACTION_DATE = d.CALENDAR_DATE;
\`\`\`

Use these resolved rows as the source of an idempotent \`MERGE INTO FACT_SALES\` matched on \`(TRANSACTION_ID, LINE_ITEM_ID)\`. Reject or quarantine unresolved dimension keys before publishing. Standard Snowflake tables generally do not enforce PK/FK constraints, so perform explicit uniqueness and reference checks.

## 3.9 Analytical reporting

\`\`\`sql
-- Category sales
SELECT p.CATEGORY, SUM(f.SALES_AMOUNT) AS TOTAL_REVENUE
FROM FACT_SALES f
JOIN DIM_PRODUCT p ON f.PRODUCT_KEY = p.PRODUCT_KEY
GROUP BY p.CATEGORY
ORDER BY TOTAL_REVENUE DESC;

-- Region sales
SELECT st.REGION, SUM(f.SALES_AMOUNT) AS TOTAL_REVENUE
FROM FACT_SALES f
JOIN DIM_STORE st ON f.STORE_KEY = st.STORE_KEY
GROUP BY st.REGION;

-- Daily trend
SELECT d.CALENDAR_DATE, SUM(f.SALES_AMOUNT) AS DAILY_REVENUE
FROM FACT_SALES f
JOIN DIM_DATE d ON f.DATE_KEY = d.DATE_KEY
GROUP BY d.CALENDAR_DATE
ORDER BY d.CALENDAR_DATE;
\`\`\`

A BI system may query Snowflake; the specific reporting tool is not specified in the resume.

---

# 4. Reasons Behind Design Decisions and Impact

| Choice | Rationale | Impact and trade-off |
|---|---|---|
| Daily batch instead of streaming | Business reporting occurs daily | Simpler design, not continuously refreshed |
| PySpark / Spark SQL | Distributed cleansing, deduplication, relational transformations | Scalable; requires Spark runtime management |
| AWS EMR [ASSUMPTION] | Managed Spark execution | Configurable workers; ongoing compute overhead |
| Airflow [ASSUMPTION] | Explicit dependencies and retries | Reproducible daily orchestration |
| Separate raw/curated S3 | Replayability and inspection | More storage and data movement |
| Parquet | Compressed column-oriented files | Efficient analytical reads and exchange |
| Snowflake | Central SQL-based warehouse | Independent warehouse compute; credit costs |
| Star schema | Repeatable metrics by product/store/date | Reusable dimensions; surrogate-key maintenance |
| SCD Type 1 [ASSUMPTION] | Current classification reporting | Simple; historical attribute state not preserved |
| COPY INTO [ASSUMPTION] | Bulk ingestion from curated S3 files | Simple file load; requires load auditing and staging |
| MERGE and batch ID | Idempotent warehouse updates | Safer retries with controlled state |
| Keep fact grain as sale line | Supports flexible future aggregates | Higher row count than pre-aggregated summary |

### Design alternatives

**All transformations in Snowflake:** Could reduce movement and Spark operations in a primarily warehouse-based solution. Compare total cost, skills, source formats and workload.

**A single flat warehouse table:** Easier for one query pattern, but repeats product/store attributes and complicates consistent reuse.

**SCD Type 2:** Use when business requires the region/category *as of* transaction date, at the cost of additional versioning complexity.

**Streaming:** Valuable for sub-minute reporting but unnecessary for a fixed daily reporting SLA.

---

# 5. Results

## 5.1 Confirmed resume targets, not claimed achieved outcomes

| Metric | Resume baseline | Resume target |
|---|---:|---:|
| Daily transaction records | ~2,000,000 | ~2,000,000 |
| Overall processing time | 45 min | 18 min |
| Runtime reduction | — | 60% |

**[CALCULATED]** 45 − 18 = **27 minutes saved per run** if achieved.  
**[CALCULATED]** 27 / 45 × 100 = **60% target reduction**.  
**[CALCULATED]** 27 × 30 = **810 minutes = 13.5 hours across 30 daily runs**, if the target is consistently achieved.  
**[CALCULATED]** Baseline throughput: 2,000,000 / 2,700 ≈ **741 input records/sec**.  
**[CALCULATED]** Target throughput: 2,000,000 / 1,080 ≈ **1,852 input records/sec**.

The end-to-end averages above are *not* instantaneous Spark processing throughput or Snowflake loading throughput.

## 5.2 Simulated daily input quality

| Item | Count | Percent of input |
|---|---:|---:|
| Input transaction-line records | 2,000,000 | 100.0% |
| Exact/repeated versions removed | 30,000 | 1.5% |
| Invalid lines quarantined | 10,000 | 0.5% |
| Accepted unique valid lines | 1,960,000 | 98.0% |

**[SIMULATED]** 2,000,000 − 30,000 − 10,000 = **1,960,000**. Categories are defined as mutually exclusive: duplicates are counted first, and invalidity is evaluated on the retained unique records. This is a simulated day; an incremental fact MERGE may include **updates** to prior facts, so 1,960,000 is *not automatically* the net increase in fact-table row count.

## 5.3 Simulated comparable end-to-end timing

| Comparable activity | Baseline equivalent | Proposed target |
|---|---:|---:|
| Source reading and validation | 10 min | 4 min |
| Cleaning, deduplication and transformations | 22 min | 7 min |
| Curated output and analytical-layer ingestion | 8 min | 4 min |
| Analytical-model publication and checks | 5 min | 3 min |
| **End-to-end total** | **45 min** | **18 min** |

**[SIMULATED]** These are illustrative budget allocations for equivalent *workflow functions*, **not** evidence that Snowflake was present in the old baseline. The original system's exact architecture is unknown. The 18-minute total remains a proposed **target**.

## 5.4 Simulated financial reconciliation

\`\`\`text
Validated source-line revenue     = INR 84,000,000
Reconciled Snowflake fact revenue = INR 84,000,000
Difference                       = INR 0
\`\`\`

**[SIMULATED]** These amounts are example values only. Actual comparisons must account for returns, refunds, cancellations, adjustments and prior-batch corrections.

## 5.5 Intended benefits

Faster report preparation, consistent business definitions, product/store/date analysis, reusable analytical tables, better exception investigation and controlled warehouse recovery. **No unverified realized KPI is claimed.**

---

# 6. Evaluation of Results

| Evaluation | How it is checked | Why it matters |
|---|---|---|
| End-to-end runtime | Airflow/task timings from source-read start to successful warehouse publish | Avoid isolated-stage performance claims |
| Spark CPU/shuffle | Spark UI plans, stage durations, skew, spill and executor metrics | Find real bottlenecks |
| Snowflake ingestion | COPY history, failed files, loaded row counts and duration | Establish load completeness |
| Fact key uniqueness | No duplicate \`transaction_id + line_item_id\` | Avoid doubled revenue |
| Dimension references | All fact keys match dimension members or policy-approved unknown members | Correct slicing of sales |
| Sales reconciliation | Agree source/curated/fact totals using same accepted business grain | Trustworthy metrics |
| Query performance | Snowflake query profile, scanning, joins, warehouse sizing | Responsive analytics |
| Compute cost | EMR job cost and Snowflake credit consumption | Compare speed with expense |

### Evaluation sequence

1. Fix source batch and transaction-line grain for a like-for-like benchmark.
2. Measure each stage separately **and** measure complete end-to-end wall time.
3. Validate accepted/rejected/duplicate rows and revenue balances.
4. Compare SQL reporting outputs at date/store/category grain.
5. Repeat test runs to account for warm-up, variance and input skew.
6. Report measured median and worst-case runtime when real benchmarks are available.

**Interview phrasing:**

> I would judge the result on processing time, data correctness and compute cost. Spark UI helps locate expensive joins and shuffles; Snowflake load history and query profiles help diagnose ingestion and reporting. I would reconcile accepted transaction lines and business totals before approving the reporting dataset.

---

# 7. Guardrails and Production Reliability

These are **[ASSUMPTION] recommended implementation controls**, not confirmed historical policies.

1. **Required-schema checks:** Detect missing fields, incompatible types and invalid dates.
2. **Correct deduplication grain:** Use transaction ID plus line-item ID; resolve version conflicts consistently.
3. **Source accounting:** Record input, duplicates, invalid/quarantined and accepted counts.
4. **Dimension validation:** Ensure one current product/store row per business key and no unwanted fact-key misses.
5. **Revenue reconciliation:** Block publication for unexplained monetary discrepancies.
6. **Idempotency:** Use immutable batch files and business-key-based Snowflake MERGE.
7. **Late-arriving data:** Preserve original transaction date and update affected facts/aggregates.
8. **Safe publication:** Complete a staged, validated batch before exposing it to reporting.
9. **Operational monitoring:** Alert on missing deliveries, failures, count anomalies, high runtime and failed loads.
10. **Security:** Restricted IAM/Snowflake integration privileges, role-based access, encryption and auditing.

### Simulated quality gates

| Condition | Example action |
|---|---|
| Missing required input | Stop |
| Duplicate fraction unexpectedly above 3% | Investigate/hold |
| Invalid fraction above 1% | Hold publication |
| Unresolved fact dimensions | Hold or use explicitly approved unknown member |
| Unexplained revenue variance | Block publication |

### Failure recovery example

**Scenario:** Spark finishes and saves Parquet, but Snowflake staging load fails.

1. Keep the immutable S3 batch available.
2. Inspect Snowflake load errors and audit history.
3. Correct the loading/data issue.
4. Recreate an empty isolated stage and reload the affected batch.
5. Run typed validation and dimension checks.
6. Use idempotent fact MERGE to avoid duplicating prior lines.
7. Reconcile revenue and counts.
8. Publish the warehouse dataset only after all checks succeed.

This illustrates why Spark output and warehouse publication are separated.

---

# 8. Possible Interview Follow-Up Questions

### Q1. Explain the complete architecture.
Daily source exports land in S3; Airflow coordinates PySpark on EMR; Spark validates and prepares Parquet; Snowflake bulk-loads staged records and builds fact/dimension tables; validated warehouse tables feed reporting. EMR/Airflow/COPY are assumed design choices.

### Q2. Why use Spark and Snowflake together?
Spark owns distributed source preparation. Snowflake owns structured warehouse modeling and analytical SQL. This separation is useful for existing Spark pipelines but adds movement and cost.

### Q3. Why batch instead of streaming?
Reporting is daily, so a scheduled batch workflow meets the requirement with less operational complexity.

### Q4. Why EMR?
It offers managed Spark execution and AWS integration. Other environments could be equally suitable depending on existing platform constraints.

### Q5. What does Airflow do?
Schedules work, enforces dependencies, triggers Spark/Snowflake stages, tracks status and retries. It is not the data-processing engine.

### Q6. What exactly is a transaction record here?
For the *simulated model*, one transaction record is one transaction **line**. The two-million-record volume is not assumed to mean two million distinct transactions.

### Q7. What is your deduplication key?
\`(transaction_id, line_item_id)\`. If multiple source versions exist, order by source change timestamp, ingestion timestamp and stable sequence.

### Q8. Why not dropDuplicates(transaction_id)?
Multiple legitimate product lines share a transaction ID; that method would incorrectly discard revenue.

### Q9. What is data skew?
Unequal partition sizes that leave some tasks running longer. Detect it in Spark UI and mitigate by better distribution or skew-aware joins.

### Q10. What is a broadcast join?
A small reference dataset is copied to executors, avoiding a full shuffle of both join inputs when memory permits.

### Q11. How would you optimize Spark?
Check physical plans, shuffle size, skew, filtering, unused columns and partitions; benchmark one change at a time.

### Q12. Why Parquet?
Columnar, compressed storage for efficient analytical processing and file-based exchange.

### Q13. What is a Star Schema?
A central measurable fact table linked to descriptive dimensions.

### Q14. What is FACT_SALES grain?
Exactly one unique transaction line, identified by transaction ID plus line-item ID.

### Q15. Fact vs dimension?
Facts contain sales quantities and amounts; dimensions contain descriptive product/store/date attributes.

### Q16. What is a surrogate key?
A warehouse-controlled identifier used for dimension relationships independently of source IDs.

### Q17. Why SCD Type 1?
The simulated requirement emphasizes current category and region labels, so overwriting changing attributes is acceptable.

### Q18. When use SCD Type 2?
When reports must preserve attributes as they existed at transaction time, such as the historical store region.

### Q19. What is COPY INTO?
Snowflake's command for loading staged file data into a table.

### Q20. What is an external stage?
A configured reference to cloud storage such as S3, accessible through approved credentials/integrations.

### Q21. COPY INTO vs MERGE?
COPY loads file records into a table; MERGE matches business keys to update and insert target rows.

### Q22. Why staging?
It isolates ingestion from production warehouse tables and enables validation before publication.

### Q23. Does Snowflake enforce PK and FK constraints?
For typical standard tables, PK/FK declarations generally are not enforced; explicit uniqueness and reference validation are needed.

### Q24. How prevent duplicate facts?
Deterministic Spark deduplication, batch isolation and an idempotent warehouse MERGE on transaction and line-item IDs.

### Q25. How optimize Snowflake queries?
Review query profiles, scanned data, expensive joins and virtual warehouse sizing, and benchmark changes.

### Q26. What is a virtual warehouse?
Snowflake compute assigned to query and data-processing workloads, managed separately from storage.

### Q27. How control Snowflake costs?
Right-size warehouses, auto-suspend idle compute, audit recurring query costs and eliminate redundant processing.

### Q28. What if Snowflake fails after Spark succeeds?
Retry from the retained curated S3 batch rather than immediately rerun Spark; validate and upsert safely.

### Q29. What is idempotency?
A retry of the same logical input produces the same logical business output.

### Q30. What about late-arriving transactions?
Use their actual business date and update/insert the appropriate fact, then refresh affected summaries.

### Q31. How verify correctness?
Reconcile accepted input records, duplicate/rejected counts, business key uniqueness, dimensions and sales totals.

### Q32. What does the 60% improvement mean?
It is a **target**, computed from 45 to 18 minutes of overall processing. The scenario's timing distribution is simulated, not a measured production result.

### Q33. Did the original 45-minute system use Snowflake?
The resume does not say. The baseline is the previous **end-to-end reporting-data preparation workflow**. Our stage comparison expresses equivalent functions, not a claim about its old technology stack.

### Q34. What was your personal contribution?
The resume describes development of PySpark transformations and Snowflake fact/dimension models. Specific infrastructure ownership, deployment steps and measured optimization outcomes must be verified before claiming personal responsibility.

### Q35. What would you improve?
Automated reconciliation, incremental processing, explicit late-data handling, tighter monitoring, and a measured cost/performance comparison between Spark-plus-Snowflake and a Snowflake-centric ELT option.

---

# Two-Minute Interview Explanation

> One of the Data Engineering projects in my Cognizant experience was a Sales Data Transformation and Reporting Pipeline. We needed to integrate sales transactions with product and store data and prepare consistent daily analytics.
>
> The source data needed validation, deduplication and joins, and the earlier overall data-processing workflow took approximately 45 minutes. We designed a PySpark and Spark SQL batch pipeline to process approximately two million daily transaction records, with AWS S3 Parquet as the curated layer.
>
> Snowflake serves as the analytical warehouse. The data is modeled using a sales fact table and product, store and date dimensions so that business users can query revenue by region, category, store and date. The reference design defines the fact grain as a unique sales line, preserving transaction-level detail.
>
> The objective was to reduce overall processing time from 45 to 18 minutes, a 60% target reduction, while keeping sales data accurate and reporting-ready.
>
> The key engineering areas are distributed data preparation, warehouse integration, dimensional modeling and data-quality reconciliation.

**Presentation boundary:** This spoken explanation focuses on resume-supported work and the conceptual warehouse model. Specific EMR deployment, Airflow setup, data volumes beyond the daily two million, duplicate percentages, sample revenue, exact Snowflake commands and 18-minute achieved performance are simulated until confirmed.

---

# Final Project Summary

| Attribute | Value |
|---|---|
| Project | Sales Data Transformation & Reporting Pipeline |
| Company context | Cognizant resume experience |
| Daily workflow | Batch processing |
| Source data | Sales, product and store datasets |
| Processing | PySpark / Spark SQL |
| Compute [ASSUMPTION] | AWS EMR |
| Orchestration [ASSUMPTION] | Apache Airflow |
| Intermediate storage | S3 / Parquet |
| Warehouse | Snowflake |
| Ingestion [ASSUMPTION] | External stage + COPY INTO |
| Model | FACT_SALES + DIM_PRODUCT + DIM_STORE + DIM_DATE |
| Fact grain [ASSUMPTION] | One unique sales transaction line |
| Dimension policy [ASSUMPTION] | SCD Type 1 |
| Resume workload | Approximately 2 million daily transaction records |
| Simulated quality result | 1.96 million accepted unique rows |
| Baseline overall time | 45 minutes |
| Target overall time | 18 minutes |
| Target reduction | 60% |
| Status | Design simulation for learning and review; metrics not independently verified |

**Verification required before describing simulated facts as actual Cognizant results:** production platform, orchestration, deduplication grain, pipeline configuration, Snowflake loading commands, dimension policy, measured runtime and realized quality/cost metrics.
