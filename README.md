# Global Product Recall and Consumer Safety Monitoring System

## Project Overview

The **Global Product Recall and Consumer Safety Monitoring System** is a Big Data Engineering project designed to collect, process, store, and analyse product recall and consumer safety information from multiple international sources.

The system gathers product recall notices from official government and consumer safety websites, extracts relevant information such as product details, brands, hazards, corrective actions, and media references, and processes the collected data using distributed computing technologies.

The project demonstrates how Big Data technologies can be used to build a distributed data pipeline that transforms raw product recall information into structured and useful insights.

## Objectives

- Collect product recall and safety information from multiple international sources.
- Automate web crawling and data collection.
- Extract relevant product, brand, hazard, and corrective-action information.
- Store and manage collected data using Hadoop Distributed File System (HDFS).
- Perform distributed data processing using Apache Spark.
- Store structured data in MySQL.
- Perform SQL-based analysis to identify product safety trends and patterns.
- Demonstrate distributed processing with a worker node unavailable.

## Data Sources

The system collects information from four official sources:

1. **UK Office for Product Safety and Standards (UK OPSS)**
2. **EU Safety Gate**
3. **Health Canada**
4. **US Consumer Product Safety Commission (US CPSC)**

These sources provide information about recalled products, potential hazards, product categories, manufacturers, and corrective actions.

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | Web crawling, data extraction and ingestion |
| Apache Hadoop | Distributed storage infrastructure |
| HDFS | Storage of raw and processed data |
| Apache Spark 3.4.0 | Distributed data processing |
| MySQL | Structured relational database |
| SQL | Data analysis and reporting |
| Docker | Containerised services |
| Tailscale | Private network connectivity between machines |
| Linux / Ubuntu | Project execution environment |

## System Architecture

The project follows a data engineering pipeline:

1. **Data Collection:** Python crawlers collect product recall information from the four official sources.
2. **Data Extraction:** Relevant product details, hazards, brands, corrective actions and media metadata are extracted.
3. **Distributed Storage:** Raw datasets are stored and managed using HDFS.
4. **Data Processing:** Apache Spark processes the collected data, performs cleaning, removes duplicates and generates summary datasets.
5. **Database Ingestion:** Processed structured information is loaded into MySQL.
6. **Data Analysis:** SQL queries analyse product categories, hazards, brands, recall trends, countries of origin, corrective actions and source data quality.

## Dataset Overview

The completed collection contains:

- **1,040** product recall records
- **92** media metadata records
- **4** data sources

### Records by Source

| Source | Recall Records |
|---|---:|
| UK OPSS | 900 |
| EU Safety Gate | 110 |
| Health Canada | 20 |
| US CPSC | 10 |
| **Total** | **1,040** |

## Database Design

The MySQL database is named `global_recall_db`.

It contains six main tables:

- `sources` – information about the recall data sources.
- `products` – product information.
- `brands` – brand information.
- `recalls` – recall notices and associated details.
- `hazards` – identified product safety hazards.
- `media` – associated media metadata.

## Data Analysis

Seven SQL analyses are implemented in `queries.sql`:

1. **Product Category Analysis:** Identifies product categories with the highest number of recalls.
2. **Hazard Analysis:** Identifies the most frequently reported product hazards.
3. **Brand Analysis:** Examines brands associated with recall notices.
4. **Recall Trend Analysis:** Analyses recalls over time.
5. **Country of Origin Analysis:** Examines the reported countries of origin.
6. **Corrective Action Analysis:** Analyses actions taken for recalled products.
7. **Source Quality Analysis:** Compares data completeness and media coverage across sources.

## Apache Spark Processing

Apache Spark is deployed in standalone cluster mode.

The cluster consists of:
- Master node running on the main machine.
- Worker1 running on the Master machine.
- Worker2 running on a separate machine.
- Worker3 running on another separate machine.

Spark processes the collected recall and media datasets and generates four main output directories in HDFS:

```text
/global-recall/processed/
    ├── recalls_clean/
    ├── media_clean/
    ├── quality_summary/
    └── source_summary/
```

## Redundancy Testing

A reduced-cluster availability test was performed by intentionally taking Worker2 offline while keeping Worker1 and Worker3 operational.

The test demonstrated that:

- The Spark Master continued operating with two active workers.
- Six CPU cores remained available.
- The Spark processing application completed successfully.
- All 1,040 recall records were represented in the generated processing results.
- All four expected HDFS output directories were present.
- The quality and source summary outputs were successfully verified.

The HDFS report showed zero missing blocks and zero corrupt replicas during verification, although one block was under-replicated.

**Test conclusion:** The system successfully completed distributed processing with Worker2 unavailable.

**Limitation:** The test demonstrated operation with a reduced number of workers, but did not simulate a worker failure during an active Spark job to verify automatic task recovery.

## Project Results

The completed project successfully demonstrates:

- Collection of product recall information from four international sources.
- Processing of 1,040 recall records.
- Storage of 92 media metadata records.
- Distributed data processing using Apache Spark.
- Storage of processed datasets in HDFS.
- Structured database ingestion into MySQL.
- Seven SQL-based analytical queries.
- Reduced-cluster availability testing.

## Project Structure

The main project files include:

```text
Data_Engineering_Project/
│
├── config.py
├── crawler.py
├── ingest.py
├── spark_process.py
├── schema.sql
├── queries.sql
├── .gitignore
│
├── data/
│   ├── raw/
│   └── media/
│
└── logs/
```

The `data/` and `logs/` directories contain local runtime data and are excluded from Git tracking.

## Running the Project

The main project stages are:

1. Configure the Python environment and project dependencies.
2. Execute the data collection process.
3. Upload the collected datasets to HDFS.
4. Execute the Spark processing application.
5. Load the structured data into MySQL.
6. Execute the analytical SQL queries.
7. Verify the Spark cluster and HDFS outputs.

The project uses the existing Hadoop and Spark cluster configuration across the connected Ubuntu machines.

## Future Improvements

- Expand the number of international recall sources.
- Improve brand and country-of-origin extraction.
- Enhance data validation and cleaning.
- Implement automated dashboards for recall trends.
- Improve fault-tolerance testing through active worker-failure simulations.
- Introduce scheduled data collection and automated reporting.

## Conclusion

The Global Product Recall and Consumer Safety Monitoring System demonstrates the practical application of Big Data Engineering concepts through web crawling, distributed storage, parallel data processing, relational database management, and analytical querying.

By integrating Python, Hadoop, Apache Spark, HDFS, and MySQL, the project transforms product safety information from multiple international sources into structured datasets that can support product recall monitoring and consumer safety analysis.
