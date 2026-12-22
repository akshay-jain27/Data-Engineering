# Project 05 — Azure Lakehouse & Retail Analytics Pipeline

**Version:** 2.0 — Approved interview documentation  
**Business domain:** Retail sales analytics  
**Project type:** Personal project; historical batch processing  
**Dataset:** AdventureWorks  
**Input volume [CONFIRMED]:** 10 source CSV datasets; approximately 56,000 historical sales records  
**Core stack:** Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, PySpark, Apache Parquet, Azure Synapse Analytics, SQL, Microsoft Entra ID, Power BI  
**Execution:** Individual service stages executed manually; metadata-driven ADF ingestion.  
**Reference:** [Azure End-to-End Data Engineering Project — Ansh Lamba](https://www.youtube.com/watch?v=0GTZ-12hYtU)

> **Evidence key:** [CONFIRMED] describes the implementation and figures confirmed by the project author. [ILLUSTRATIVE] identifies explanatory code and example configurations, not exported production artifacts. [SIMULATED] identifies unmeasured benchmark scenarios. [PROPOSED] identifies future enhancements. Do not represent simulated results or proposed features as measured or completed achievements.

## Project at a glance

- Metadata-driven ADF ingestion of 10 CSV files through HTTP endpoints.
- Raw Bronze storage, Spark-based Silver transformations and SQL-accessible Gold serving.
- Approximately 56,000 sales records, consolidating three annual files into one logical sales dataset; eight logical datasets in total.
- Databricks storage access using a service principal; Synapse storage access using managed identity.
- Synapse serverless SQL views and CETAS-based external sales table.
- Power BI connectivity and basic visualizations completed; full dashboard development was outside scope.
- Automated cross-service orchestration, incremental loading, Delta Lake and comprehensive automated validation are proposed enhancements.

---

# 1. Problem Statement

## 1.1 Business context

AdventureWorks is a fictional bicycle and accessories retail business. Historical sales, customer, product, returns and geographical information are distributed among multiple files. A centralized processing platform enables consolidated analysis and a standardized interface for downstream consumers.

## 1.2 Business challenges

- Sales transactions are distributed across annual CSV files.
- Transactional and reference datasets are maintained separately.
- Raw CSV is not optimized for recurring analytical workloads.
- Manual extraction and preparation introduce the potential for inconsistency.
- Analysts need a centralized SQL interface to access processed data.

## 1.3 Objective

Implement an end-to-end Azure data engineering pipeline that retrieves business datasets, stores raw data in a cloud data lake, applies reusable ingestion logic and Spark transformations, and makes analytical data available through SQL and Power BI. The Medallion Architecture separates raw ingestion, transformation and serving responsibilities.

## 1.4 Data source and workload

Public AdventureWorks CSV files hosted on GitHub, retrieved via HTTP endpoints.

| Dataset | Description |
|---|---|
| Sales 2015 | Historical sales transactions |
| Sales 2016 | Historical sales transactions |
| Sales 2017 | Historical sales transactions |
| Customers | Customer demographics and attributes |
| Products | Product details, prices and costs |
| Product Categories | Product classifications |
| Product Subcategories | Detailed classifications |
| Returns | Product return quantities |
| Territories | Geographical and regional information |
| Calendar | Date attributes |

**[CONFIRMED]** Ten source datasets; approximately 56,000 historical sales records, not 56,000 daily records. The three annual sales files consolidate into one logical sales dataset, producing eight logical datasets in total. Sales data is at order-line grain; distinct orders must not be confused with the number of rows.

Source format: CSV. Processing type: historical batch. Loading strategy: full-load processing. Execution: individual service stages run manually.

---

# 2. Technologies Used

| Technology | Responsibility |
|---|---|
| Azure Data Factory (ADF) | Metadata-driven ingestion and pipeline control |
| ADLS Gen2 | Centralized Bronze, Silver and Gold storage |
| Azure Databricks | Spark processing environment |
| Apache Spark | Distributed computation |
| PySpark | Data transformation, standardization and aggregation |
| Apache Parquet | Columnar analytical storage |
| Azure Synapse Analytics | Serverless SQL-based serving |
| SQL | Views, external tables and analytical queries |
| Microsoft Entra ID | Identity-based authentication |
| GitHub | HTTP-accessible source hosting |
| Power BI | Downstream analytical consumption and basic visualizations |

---

# 3. Engineering Architecture of the Project

## 3.1 High-level architecture

```mermaid
flowchart TD
    A[GitHub HTTP source - 10 CSVs] --> B[Azure Data Factory]
    C[JSON configuration] --> B
    B --> D[ADLS Bronze - raw CSV]
    D --> E[Azure Databricks - PySpark]
    E --> F[ADLS Silver - 8 Parquet datasets]
    F --> G[Synapse serverless SQL views using OPENROWSET]
    G --> H[CETAS external sales table]
    H --> I[ADLS Gold - materialized sales Parquet]
    G --> J[Power BI via Synapse connector]
    H --> J
```

Storage, ingestion, processing and serving responsibilities are separated. Databricks authenticates against ADLS via a service principal, and Synapse uses its workspace managed identity. The architecture is lakehouse-style with Parquet files; it does not currently use Delta Lake or a transaction-log-based table format.

## 3.2 Phase 1 — Azure Data Factory ingestion

The ingestion pipeline retrieves ten source CSV files and stores them in the Bronze container. Instead of one pipeline per file, a metadata-driven design uses JSON configuration.

| ADF component | Responsibility |
|---|---|
| HTTP Linked Service | Source connectivity |
| ADLS Linked Service | Destination connectivity |
| Source Dataset | HTTP source format and relative URL |
| Sink Dataset | Destination folder and filename |
| Lookup Activity | Retrieve JSON configuration |
| ForEach Activity | Iterate through dataset configurations |
| Copy Activity | Move each source file to ADLS |
| Azure Integration Runtime | Data movement infrastructure |

### Metadata configuration [ILLUSTRATIVE]

```json
[
  {
    "relative_url": "AdventureWorks_Customers.csv",
    "sink_folder": "customers",
    "sink_file": "customers.csv"
  },
  {
    "relative_url": "AdventureWorks_Sales_2015.csv",
    "sink_folder": "sales_2015",
    "sink_file": "sales_2015.csv"
  }
]
```

The configuration is stored in a dedicated ADLS container. The actual source paths depend on the HTTP Linked Service's base URL.

```mermaid
flowchart TD
    A[Configuration JSON] --> B[Lookup - all rows]
    B --> C[ForEach configuration entry]
    C --> D[Parameterized Copy Activity]
    D --> E[ADLS Bronze]
```

Disable First Row Only in Lookup. Pass the array to ForEach:

```text
@activity('Lookup_Config').output.value
```

Pass per-entry values to the Copy activity and dataset parameters:

```text
@item().relative_url
@item().sink_folder
@item().sink_file
```

New compatible files can be ingested by adding configuration entries rather than duplicating the pipeline definition. If files require different source connections or formats, further configuration or pipeline logic may be needed.

## 3.3 Phase 2 — Bronze layer

Raw data is preserved in its original CSV format before business transformations.

Illustrative storage hierarchy (folder names are not actual exports):

```text
ADLS Gen2
├── parameters/
│   └── git.json
├── bronze/
│   ├── calendar/
│   ├── customers/
│   ├── products/
│   ├── product_categories/
│   ├── product_subcategories/
│   ├── returns/
│   ├── sales_2015/
│   ├── sales_2016/
│   ├── sales_2017/
│   └── territories/
├── silver/
└── gold/
```

Responsibilities:
- Preserve source data before transformations.
- Separate source ingestion from downstream processing.
- Support reprocessing without retrieving the same source data again.
- Provide a reference for data reconciliation and upstream issue investigation.

## 3.4 Phase 3 — Databricks transformation

### Authentication

[CONFIRMED] Configure an application and service principal in Microsoft Entra ID, with tenant ID, client ID, client secret and appropriate ADLS storage authorization. Databricks authenticates as the application identity; it does not depend on an interactive user login. The storage access protocol is ABFSS:

```text
abfss://bronze@<storage-account>.dfs.core.windows.net/
```

Secrets are intentionally omitted. Production improvements would include a secret store, restricted permissions, and consideration of managed identity/Unity Catalog storage access.

### Read Bronze data [ILLUSTRATIVE]

```python
bronze_path = (
    "abfss://bronze@<storage-account>"
    ".dfs.core.windows.net/"
)

df_customers = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(bronze_path + "customers/")
)
```

Explicit schemas are preferable to inference in a production pipeline.

### Major transformations

| Dataset | Transformation |
|---|---|
| Calendar | Extract year and month |
| Customers | Construct standardized full-name attributes |
| Products | Extract and standardize product attributes |
| Sales | Consolidate three annual sales datasets |
| Sales | Transform date and timestamp columns |
| Sales | Apply string manipulation and derived-column calculations |
| Sales | Explore analytical aggregations |
| Other reference datasets | Prepare and convert to Parquet |

### A. Consolidation of annual sales files [ILLUSTRATIVE]

```python
df_sales = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(bronze_path + "sales_*/")
)
```

The three files have compatible schemas. Consolidation gives downstream consumers a single logical sales dataset rather than three separately maintained sources.

### B. Calendar transformation [ILLUSTRATIVE]

```python
from pyspark.sql.functions import col, year, month

df_calendar = (
    df_calendar
    .withColumn("Year", year(col("Date")))
    .withColumn("Month", month(col("Date")))
)
```

Parse the source date to the appropriate date type first if needed. This simplifies month- and year-wise analysis.

### C. Customer transformation [ILLUSTRATIVE]

```python
from pyspark.sql.functions import concat_ws

df_customers = df_customers.withColumn(
    "FullName",
    concat_ws(" ", "Prefix", "FirstName", "LastName")
)
```

Creates a standardized reusable customer attribute.

### D. Exploratory aggregation [PROPOSED refinement]

```python
from pyspark.sql.functions import countDistinct, sum

df_daily_sales = (
    df_sales.groupBy("OrderDate")
    .agg(
        countDistinct("OrderNumber").alias("TotalOrders"),
        sum("OrderQuantity").alias("UnitsSold")
    )
)
```

The recommended distinct-order count avoids confusing order-line rows with individual orders. This is a refinement of the tutorial aggregation, not a claim that it is already implemented.

### E. Write Silver data [ILLUSTRATIVE]

```python
silver_path = (
    "abfss://silver@<storage-account>"
    ".dfs.core.windows.net/"
)

df_sales.write \
    .mode("overwrite") \
    .format("parquet") \
    .save(silver_path + "sales/")
```

Each transformed logical dataset is written to its respective Silver location. Overwrite is appropriate for complete reloads in the demo but is not by itself a guarantee of safe recovery from partial writes.

## 3.5 Phase 4 — Silver layer

Silver contains standardized analytical datasets stored in Parquet.

| Characteristic | CSV | Parquet |
|---|---|---|
| Storage | Row-oriented text | Columnar binary format |
| Compression | Typically external | Built-in encoding and compression |
| Schema | Interpreted at read time | Embedded metadata |
| Column pruning | Limited | Supported |
| Predicate pushdown | Limited | Supported by compatible readers |
| Analytical suitability | Basic | High |

Parquet can reduce unnecessary reads when analytical workloads access only selected columns, while compression can reduce storage requirements. Actual gains depend on the dataset and file layout.

## 3.6 Phase 5 — Synapse Gold serving layer

The built-in serverless SQL pool provides a SQL interface over external ADLS storage.

### A. Authentication

[CONFIRMED] The Synapse workspace managed identity is granted appropriate storage permissions. Azure manages the identity credentials, eliminating the need to manage an application secret for this storage-access pattern.

### B. External resources [ILLUSTRATIVE]

Configure database-level prerequisites and appropriate storage access before running the following SQL in the intended serverless database.

```sql
CREATE DATABASE SCOPED CREDENTIAL cred
WITH IDENTITY = 'Managed Identity';

CREATE EXTERNAL DATA SOURCE source_silver
WITH (
    LOCATION = 'https://<account>.dfs.core.windows.net/silver',
    CREDENTIAL = cred
);

CREATE EXTERNAL DATA SOURCE source_gold
WITH (
    LOCATION = 'https://<account>.dfs.core.windows.net/gold',
    CREDENTIAL = cred
);

CREATE EXTERNAL FILE FORMAT parquet_format
WITH (FORMAT_TYPE = PARQUET);
```

### C. Direct querying and views

```sql
SELECT TOP 100 *
FROM OPENROWSET(
    BULK 'sales/*.parquet',
    DATA_SOURCE = 'source_silver',
    FORMAT = 'PARQUET'
) AS sales;
```

Views are created for the transformed logical datasets. Example:

```sql
CREATE OR ALTER VIEW gold.sales AS
SELECT *
FROM OPENROWSET(
    BULK 'sales/*.parquet',
    DATA_SOURCE = 'source_silver',
    FORMAT = 'PARQUET'
) AS sales;
```

Consumers can then use a standard SQL interface:

```sql
SELECT * FROM gold.sales;
```

### D. Materialize Gold sales with CETAS

CETAS means Create External Table As Select. It exports query results to external storage and registers an external table referencing those files.

```sql
CREATE EXTERNAL TABLE gold.ext_sales
WITH (
    LOCATION = 'sales/',
    DATA_SOURCE = source_gold,
    FILE_FORMAT = parquet_format
)
AS
SELECT * FROM gold.sales;
```

| SQL view | CETAS external table |
|---|---|
| Stored query definition | SQL metadata referencing externally stored files |
| Reads existing Silver Parquet | Exports a result snapshot to Gold Parquet |
| Does not materialize a separate copy | Produces a separate physical dataset |
| Convenient logical abstraction | Useful when independent materialization is required |

The Gold serving layer contains logical views and the physical Gold sales dataset; it is not necessary to duplicate every Silver dataset.

## 3.7 Phase 6 — Power BI integration

[CONFIRMED] Successfully connect Power BI to the Synapse SQL endpoint using the Azure Synapse connector, authenticate, select the database and relevant analytical objects, load the required data and create basic visualizations.

```mermaid
flowchart LR
    A[ADLS Parquet] --> B[Synapse SQL serving objects]
    B --> C[Azure Synapse connector]
    C --> D[Power BI - basic visual validation]
```

The purpose was to validate downstream consumption and make reliable analytical data available. Advanced dashboard development, complex DAX, and advanced semantic modeling were outside scope. The actual Power BI connection mode (Import or DirectQuery) remains unconfirmed.

## 3.8 Conceptual analytical data model

```mermaid
flowchart TD
    C[Customer dimension] --> S[Sales fact - order-line grain]
    P[Product dimension] --> S
    T[Territory dimension] --> S
    D[Calendar dimension] --> S
    PC[Category and subcategory] --> P
    P --> R[Returns fact]
    T --> R
    D --> R
```

| Dataset | Analytical role |
|---|---|
| Sales | Fact dataset; order-line grain |
| Returns | Separate fact dataset |
| Customers | Customer dimension |
| Products | Product dimension |
| Territories | Geography dimension |
| Calendar | Date dimension |
| Categories/Subcategories | Product classification hierarchy |

These relationships are supported conceptually by the dataset. A separately materialized star-schema warehouse was not implemented.

---

# 4. Reasons Behind Choosing a Particular Design and Its Impact

| Design decision | Reason | Engineering impact |
|---|---|---|
| ADF | Managed connectors and pipeline activities | Reduces custom ingestion code |
| Metadata-driven pipeline | Avoid repeated definitions | Improves maintainability |
| ADLS Gen2 | Decoupled storage | Independent storage and compute scaling |
| Medallion Architecture | Separates responsibilities | Easier reprocessing and troubleshooting |
| Databricks | Spark environment | Supports larger transformation workloads |
| PySpark | Programmatic transformations | Flexible and reusable logic |
| Parquet | Columnar format and compression | Potential storage and read efficiency |
| Synapse serverless | SQL over external storage | Avoids provisioned warehouse compute |
| CETAS | Materialize selected SQL results | Independent analytical datasets |
| Identity-based access | Application authentication | Reduces user credential dependence |
| Power BI connectivity | Validate consumption | End-to-end integration |

## 4.1 ADF instead of Python for ingestion

Python HTTP extraction is possible, but ADF supplies configurable connectors, parameterization, dependency controls, monitoring, retries and scheduling capabilities. These reduce the need to build common ingestion infrastructure from scratch.

## 4.2 Databricks instead of ADF Mapping Data Flows

Mapping Data Flows provide visual transformation development and managed Spark execution. Databricks provides a code-based PySpark environment and greater direct control of Spark workloads. The code-based approach fits the project's practical learning objective.

## 4.3 Spark for approximately 56,000 rows

The data volume does not inherently require distributed processing. Pandas or relational SQL could process it. Spark was selected to demonstrate a distributed architecture and integrate Azure-native services, rather than to claim proven large-scale performance.

## 4.4 Storage/compute separation

Data remains persisted in ADLS even when compute is terminated. Multiple engines can access the same storage, and storage and computation can scale independently.

## 4.5 Serverless versus dedicated SQL pool

| Serverless | Dedicated |
|---|---|
| Queries external storage | Supports internal warehouse tables |
| No dedicated warehouse capacity to provision | Provisioned compute |
| Usage-based query processing | Compute capacity-based operation |
| Suitable for intermittent analysis | Useful for sustained analytical workloads |

Serverless is appropriate for this intermittent workload where analytical data is already stored in Parquet.

## 4.6 Medallion Architecture

Bronze preserves source data; Silver standardizes and prepares reusable data; Gold exposes data for consumption. Transformation changes need not change ingestion, and investigations can compare layer outputs.

## 4.7 Batch rather than real-time

The source consists of static historical files instead of continuously generated events. Event Hubs, Kafka or Structured Streaming would increase complexity without meeting a current requirement.

---

# 5. Results

## 5.1 Confirmed functional results

| Metric | Result |
|---|---|
| Ingested source datasets | 10 |
| Historical sales records | Approximately 56,000 |
| Logical datasets | 8 |
| Data layers | Bronze, Silver, Gold |
| Ingestion | Metadata-driven ADF |
| Transformations | Databricks/PySpark |
| Analytical file format | Parquet |
| Serving layer | Synapse serverless SQL |
| Physical materialization | CETAS external sales table |
| BI integration | Power BI connected |
| Reporting validation | Basic visualizations created |
| Cross-service execution | Manual |

## 5.2 Pipeline design efficiency

Compared with a hypothetical one-pipeline-per-file design (10 pipeline definitions), the reusable metadata-driven design uses one ingestion pipeline definition. This is 90% fewer definitions: (10 - 1) / 10 = 90%. It is a design comparison, not a measured reduction in development time or runtime.

## 5.3 Simulated performance benchmarks

**[SIMULATED — unmeasured benchmark targets, not observed results]**

| Metric | Illustrative baseline | Target | Improvement |
|---|---:|---:|---:|
| Storage footprint | 5 MB CSV | 2 MB Parquet | 60% |
| Representative query time | 2.4 s | 1.8 s | 25% |

The storage and query figures are hypothetical. Real savings depend on schemas, data characteristics, compression, file layout, the engine, query choice and caching. Compare equivalent workloads across repeated runs and do not claim these as achieved results or cost savings.

## 5.4 Business impact

- Consolidated historical sales and reference datasets.
- Reduced duplicated ingestion logic.
- Produced reusable analytical datasets.
- Enabled centralized SQL-based data consumption.
- Validated downstream BI connectivity.

---

# 6. Evaluation of the Results

| Dimension | Evaluation |
|---|---|
| Completeness | Check all 10 source files are ingested |
| Accuracy | Reconcile counts and numerical totals |
| Performance | Measure ingestion, transformation and SQL times |
| Reliability | Test reruns and controlled failures |
| Scalability | Benchmark progressively larger datasets |
| Cost | Evaluate storage, Spark compute and SQL data processed |

## 6.1 Data reconciliation

If transformations do not intentionally filter rows, the combined Bronze, Silver and unfiltered Gold sales counts should match at approximately 56,000 records for the same snapshot. This is an expectation to test, not separately measured layer counts.

Example validation [ILLUSTRATIVE]:

```python
source_count = df_sales.count()
silver_count = spark.read.parquet(silver_path + "sales/").count()
assert source_count == silver_count
```

```sql
SELECT COUNT(*) AS TotalRecords FROM gold.sales;
SELECT COUNT(*) AS TotalRecords FROM gold.ext_sales;
```

## 6.2 Automated data-quality checks [PROPOSED]

- Mandatory key completeness.
- Duplicate order-line detection (e.g., OrderNumber + OrderLineItem, subject to uniqueness validation).
- Data-type and date parsing validation.
- Positive, non-null sales quantities.
- Referential integrity against reference datasets.
- Aggregate reconciliation.

```python
from pyspark.sql.functions import col

invalid_sales = df_sales.filter(
    col("OrderNumber").isNull()
    | col("ProductKey").isNull()
    | col("OrderQuantity").isNull()
    | (col("OrderQuantity") <= 0)
)
```

## 6.3 Scalability testing [PROPOSED]

| Test | Approximate sales records | Status |
|---|---:|---|
| Actual sample workload | 56,000 | Confirmed input |
| Synthetic 10x workload | 560,000 | Proposed |
| Synthetic 100x workload | 5.6 million | Proposed |

Use unique synthetic identifiers and realistic distributions. Evaluate Spark execution time, shuffle volume, file size and partition distribution, compute utilization, SQL query performance and processing cost. These tests have not been executed.

## 6.4 Completion status

| Component | Status |
|---|---|
| HTTP source connectivity and ADF metadata-driven ingestion | Completed |
| Bronze storage | Completed |
| Databricks service principal authentication | Completed |
| PySpark transformations and Silver Parquet | Completed |
| Synapse managed identity, views and CETAS external table | Completed |
| Power BI connection and basic visualizations | Completed |
| Automated cross-service orchestration | Proposed |
| Incremental loading | Proposed |
| Automated data-quality framework | Proposed |
| Large-scale performance benchmarks | Proposed |

---

# 7. Guardrails

## 7.1 Security

Implemented: service principal-based Databricks authentication, managed identity for Synapse, Azure role-based access configuration and identity-based storage access.

Recommended enhancements: Key Vault or Databricks secret management; no hardcoded credentials; least-privilege access; private endpoints if required; centralized audit logging.

## 7.2 Failure handling [RECOMMENDED]

| Failure | Handling |
|---|---|
| HTTP 404 | Validate base URL, relative URL, raw file path and availability |
| HTTP throttling | Retry with backoff and controlled concurrency |
| Authentication failure | Verify identity, credentials and storage permissions |
| Missing source file | Flag or stop affected ingestion |
| Schema mismatch | Validate and quarantine incompatible data |
| Databricks failure | Examine Spark logs and rerun affected stage |
| Incomplete Silver data | Block Gold publication until validation succeeds |
| CETAS failure | Inspect SQL permissions, external data source and output path |
| Power BI connection failure | Verify endpoint, network and database permissions |

## 7.3 Idempotency and recovery

The project uses full-load processing. Deterministic paths and overwrite operations prevent repeated full loads from accumulating duplicated files, but do not guarantee atomic recovery from partial writes.

CETAS requires care on reruns: its export location must be empty; dropping external table metadata does not delete previously exported data. For safe publication, use unique run IDs, versioned/staging paths, validation before publication, controlled replacement of serving objects and recovery from the last successful version.

## 7.4 Monitoring

| Service | Monitoring |
|---|---|
| ADF | Pipeline/activity runs and copy statistics |
| Databricks | Notebook logs and Spark UI |
| ADLS | Storage and access diagnostics |
| Synapse | Query monitoring and data processed |
| Power BI | Connection and refresh status |

Centralized monitoring with Azure Monitor and Log Analytics is a future enhancement.

## 7.5 Cost optimization

Use auto-termination for Databricks compute, avoid idle clusters, prefer compressed columnar storage, query only required columns, avoid excessive small files and unnecessary duplication, and monitor serverless SQL data consumption.

## 7.6 Production orchestration [PROPOSED]

Currently the individual service stages are executed manually. A master ADF pipeline would coordinate:

```mermaid
flowchart TD
    A[Scheduled ADF Trigger] --> B[Metadata-driven ingestion]
    B --> C[Bronze validation]
    C --> D[Databricks notebook activity]
    D --> E[Silver validation]
    E --> F[Synapse Gold publishing]
    F --> G[Final reconciliation]
    G --> H[Power BI refresh]
```

Block downstream publishing on critical failures and recover or rerun only after resolution.

---

# 8. Possible Follow-up Questions Regarding the Project

## Project overview

**Q1. Can you explain your Azure Data Engineering project?**

I developed an end-to-end Azure data engineering personal project using the AdventureWorks retail dataset, comprising ten source datasets and approximately 56,000 historical sales records. I implemented metadata-driven ADF ingestion, used PySpark in Databricks for transformations and Parquet storage, established SQL serving in Synapse, and integrated Power BI to validate downstream consumption.

**Q2. Is it real-time or batch processing?**

Batch. The sources are historical CSV files available via HTTP, not continuously generated events.

**Q3. What was your objective?**

To gain hands-on experience with the Azure ecosystem and how ingestion, distributed processing, cloud storage, identity and analytical serving integrate. I implemented the project in my own Azure environment with a guided tutorial as a reference.

## Azure Data Factory

**Q4. How did you make the pipeline dynamic?**

I stored source and destination metadata in JSON. Lookup retrieves all configurations and ForEach passes each entry to parameterized Copy activities. A single reusable ingestion pipeline handles compatible datasets.

**Q5. Linked Service versus Dataset?**

A Linked Service defines connectivity; a Dataset identifies specific data, such as the path, file format or table.

**Q6. What is Integration Runtime?**

The infrastructure used by ADF for supported data movement and activity execution. Azure Integration Runtime is suitable for the public HTTP source and Azure storage destination.

**Q7. What if Lookup returns one record?**

First Row Only returns a single configuration. Disable it and pass the output.value array to ForEach to process all entries.

**Q8. How do you troubleshoot an HTTP 404?**

Validate that the source file exists. Inspect the base URL, relative path and resolved parameters, and ensure the path points to the raw GitHub file rather than the normal GitHub webpage.

**Q9. Did you automate everything in ADF?**

Metadata-driven automation is implemented within ingestion. I ran Databricks and Synapse stages separately. A master pipeline with notebook activities, validation, Gold publishing and dependencies is a proposed extension.

## Databricks and PySpark

**Q10. Why Spark for a small dataset?**

The sample does not require distributed processing; the objective was to gain practical Spark experience within an architecture that can adapt to larger workloads.

**Q11. How did you combine the three sales files?**

The schemas are compatible, so I loaded the files through a common wildcard path into a single Spark DataFrame.

**Q12. Transformation versus action?**

Transformations define operations and are typically evaluated lazily. Actions such as count(), collect() and writing data trigger execution.

**Q13. Did you use Delta Lake?**

No; the current implementation uses Parquet files. Delta Lake is a potential extension for ACID transactions, versioning, schema enforcement and incremental upserts.

**Q14. Why Parquet?**

It uses columnar storage, compression, column pruning and predicate pushdown with compatible engines, potentially reducing unnecessary data reads.

## Authentication

**Q15. What is a service principal?**

An application identity in Microsoft Entra ID that can authenticate and access authorized Azure resources. Databricks uses this identity to access ADLS independently of a user's interactive login.

**Q16. Service principal versus managed identity?**

Both provide application identities and require authorization. The service principal configured for Databricks uses application credentials; Azure manages the identity credentials of the Synapse workspace managed identity, reducing credential lifecycle management.

## Synapse

**Q17. What is OPENROWSET?**

A serverless SQL mechanism to query supported files in external storage directly. I used it on Silver Parquet files and created views over them.

**Q18. View versus external table?**

A view stores query logic. An external table defines a SQL interface over externally stored files. CETAS also exports the results of its SELECT query.

**Q19. What is CETAS?**

Create External Table As Select exports query results to external storage and creates an external table referencing those files. I used it to materialize the Gold sales dataset.

**Q20. Why views and external tables?**

Views give reusable logical access without extra data copies; CETAS materializes selected results where a separately stored snapshot is useful.

**Q21. Can you UPDATE or MERGE in serverless SQL external tables?**

Not using conventional row-level DML. Spark with a suitable table format such as Delta Lake is an option for updating underlying data.

## Power BI

**Q22. What was your Power BI role?**

I established connectivity from Power BI to the Synapse SQL serving layer, loaded the analytical data and built basic visualizations to validate downstream usability. Advanced dashboards were outside the data engineering scope.

**Q23. Why connect to Synapse instead of raw files?**

Synapse offers a centralized SQL interface over processed data, separating reporting needs from source extraction and transformation and enabling reuse of analytical objects.

**Q24. What is Import versus DirectQuery?**

Import loads data into the Power BI semantic model and requires refresh; DirectQuery queries the underlying source during interactions. The choice depends on latency, freshness and workload requirements. Actual mode for this project remains unconfirmed.

## Advanced engineering

**Q25. How would you implement incremental processing?**

Track processed files and versions or modification times in a control table. ADF ingests new/changed files, Databricks processes them, and Delta tables could support record-level upserts. Commit the processing checkpoint only after successful publication.

**Q26. How would you prevent duplicates after reruns?**

Use deterministic paths and controlled replacement in full-load processing. For incremental processing, use file tracking, business-key validation, idempotent merge logic and versioned staging outputs.

**Q27. How would you scale to millions of records?**

Benchmark ingestion concurrency, Spark compute configuration, partitioning, shuffles, file sizes, storage performance and Synapse query consumption. Choose optimizations based on measured bottlenecks.

**Q28. What are the limitations?**

Small sample data, manual cross-service execution and full-load processing. Proposed enhancements include orchestration, incremental loading, transactional storage, automated data-quality checks and measured performance benchmarks.

---

# 90-Second Interview Project Story

One of my recent personal projects was an end-to-end Azure data engineering pipeline built using the AdventureWorks retail dataset.

The objective was to consolidate multiple business datasets, including approximately 56,000 historical sales records, into a centralized analytical platform following Medallion Architecture.

For ingestion, I used Azure Data Factory and implemented a metadata-driven pipeline using Lookup, ForEach and parameterized Copy activities to ingest ten source datasets from HTTP endpoints into the Bronze layer of Azure Data Lake Storage Gen2.

I then used Azure Databricks and PySpark to consolidate historical sales data, perform transformations and convert the raw CSV files into Parquet datasets in the Silver layer.

For the serving layer, I used Azure Synapse Analytics with a serverless SQL pool. I created views using OPENROWSET and materialized the sales dataset through CETAS-based external tables.

I also implemented service principal and managed identity authentication for secure storage access and connected the Synapse serving layer to Power BI to validate downstream analytical consumption.

This project gave me practical experience integrating Azure-native data engineering services across the complete data lifecycle, from ingestion to analytical consumption.

---

# Proposed Resume Entry

**Azure Lakehouse & Retail Analytics Pipeline | Personal Project**

*Azure Data Factory · ADLS Gen2 · Azure Databricks · PySpark · Azure Synapse Analytics · Power BI*

- Developed an end-to-end Azure data pipeline using Medallion Architecture, implementing metadata-driven ingestion of 10 source datasets through parameterized ADF pipelines.
- Processed approximately 56,000 historical sales records using PySpark in Azure Databricks, consolidating datasets and converting raw CSV files into analytical Parquet datasets.
- Implemented a SQL serving layer using Synapse serverless SQL, OPENROWSET and CETAS external tables, integrating the processed data with Power BI for analytical consumption.

---

## Next-step priorities

1. Integrate cross-service execution into a master ADF pipeline.
2. Add automated data-quality validations and controlled publication.
3. Implement incremental file processing.
4. Evaluate Delta Lake for transactional updates.
5. Benchmark performance at larger data volumes.
6. Add centralized monitoring and alerts.

## References

- [Implementation tutorial by Ansh Lamba](https://www.youtube.com/watch?v=0GTZ-12hYtU)
- [ADF Lookup activity](https://learn.microsoft.com/en-us/azure/data-factory/control-flow-lookup-activity)
- [ADF ForEach activity](https://learn.microsoft.com/en-us/azure/data-factory/control-flow-for-each-activity)
- [Synapse OPENROWSET and serverless SQL](https://learn.microsoft.com/en-us/azure/synapse-analytics/sql/develop-openrowset)
- [Query data storage using Synapse serverless SQL](https://learn.microsoft.com/en-us/azure/synapse-analytics/sql/query-data-storage)

Code samples are illustrative; the actual Azure configuration and notebook exports are not part of this documentation. Storage and runtime benchmark targets are explicitly simulated and pending measurement. Power BI Import/DirectQuery mode remains unconfirmed. This is the author's personal project, not professional work.
