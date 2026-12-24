# Coverage report

This report shows what the document contains, compared with the plan, and what remains open.

## Content compared with the plan

| Planned | Delivered |
|---|---|
| 30 daily lessons | 30 (25 full lessons, 5 review or mock days) |
| Questions with answers inside the lessons | 200 "check yourself" questions, and interview questions with model answers in each lesson |
| Capstone with milestones and two interview versions | 1 project, 3 milestones and the final presentation, with files in `code/capstone` |
| 150 interview questions | 150: 65 Medium, 66 Hard, 19 Expert |
| 8 system designs, 12 behavioural questions | 8 and 12 |
| 60 SQL problems | 60 |
| Object-oriented Python lesson and 60 Python problems | 1 lesson, 60 problems |
| 11 one-page sheets | 12, with a new sheet for incidents and migration |
| Glossary with at least 200 terms | 273 terms |
| Table of old and new names, last-24-hours sheet | 28 names, 1 sheet |
| Field scenarios (added later on request) | 34: 10 production incidents, 9 tuning cases, 4 data migrations, 3 code migrations, 8 architecture decisions |

## What was tested

| Kind of code | Blocks | How |
|---|---|---|
| Spark SQL | 86 | Run on local Apache Spark 4.3 |
| SQL that Spark cannot run locally | 4 | Run on DuckDB |
| Python without Spark | 76 | Run on Python 3.13 |
| PySpark | 33 | Run on local Apache Spark 4.3 |
| Capstone modules | 6 files printed here | 12 `pytest` tests passed |
| Code for a Databricks workspace, Azure or the command line | 120 | **Not executed here.** Python, YAML and JSON were checked for syntax; the main commands and options were compared with the documentation |

Local Spark is not Databricks Runtime. Features such as Photon, Unity Catalog, liquid clustering, Auto Loader and Lakeflow pipelines exist only on the platform, so everything about them comes from the documentation and not from an experiment.

## Exam objectives and lessons

The first nine groups follow the Databricks Certified Data Engineer Professional guide of 9 October 2026. The last group lists topics that Microsoft's DP-750 adds. The days come from a search for each topic in the lesson texts, and they show where it is treated most.

| Section | Objective | Lessons |
|---|---|---|
| 1. Developing code (23%) | Project structure for bundles | Day 23 |
|  | Library dependencies and troubleshooting | Day 2, Day 23 |
|  | UDFs: Python, pandas, SQL, Unity Catalog | Day 4 |
|  | Pipelines with Auto Loader | Day 8 |
|  | Jobs through UI, API and CLI | Day 2, Day 9, Day 23, Day 24 |
|  | Streaming table or materialized view | Day 11 |
|  | AUTO CDC, types 1 and 2 | Day 11, Day 12 |
|  | Structured Streaming or declarative pipelines | Day 11, Day 12 |
|  | If/Else and For Each | Day 13 |
|  | Compute choice, performance mode, retries | Day 2, Day 24 |
|  | Unit tests: assertDataFrameEqual, transform | Day 4, Day 23 |
|  | Watermark, output modes, foreachBatch, checkpoints | Day 9, Day 10 |
| 2. Ingestion (12%) | Many formats and message buses | Day 9 |
|  | CDC into Delta | Day 11, Day 12, Day 26 |
|  | Lakeflow Connect | Day 8, Day 12 |
| 3. Data manipulation (12%) | Windows, joins, aggregations | Day 4, Day 12, Day 14, Day 29 |
|  | Semi-structured data, VARIANT | Day 8 |
|  | AI functions in pipelines | Day 20, Day 21 |
|  | Expectations and quarantine | Day 8, Day 11 |
| 4. Monitoring and alerting (10%) | System tables | Day 24 |
|  | Monitoring with REST, CLI, SDK | Day 2, Day 23, Day 24 |
|  | Pipeline event log | Day 11 |
|  | SQL alerts and job notifications | Day 10, Day 24 |
| 5. Cost and performance (15%) | Managed tables, predictive optimisation | Day 6 |
|  | Liquid clustering, CLUSTER BY AUTO | Day 6 |
|  | Deletion vectors | Day 5, Day 16 |
|  | Disk cache | Day 2, Day 6, Day 19 |
|  | Change data feed | Day 5, Day 22 |
|  | Query profile | Day 2, Day 6, Day 19, Day 24 |
|  | Clustering, partitions, Z-order | Day 6 |
| 6. Security and compliance (8%) | Least privilege, ACLs | Day 15 |
|  | ABAC with governed tags | Day 16 |
|  | Row filters and column masks | Day 16 |
|  | Anonymisation and pseudonymisation | Day 16, Day 27 |
|  | Detection of personal data | Day 16, Day 20, Day 24, Day 25 |
|  | Erasure and retention | Day 5, Day 16 |
| 7. Governance (5%) | Tags, comments, discovery | Day 4, Day 16, Day 18 |
|  | Inheritance of privileges | Day 15, Day 16 |
| 8. Debugging and deploying (10%) | Spark UI, cluster logs, system tables | Day 2, Day 3, Day 6, Day 24 |
|  | Job repair and parameter overrides | Day 13 |
|  | Bundle deployment | Day 23 |
|  | Git folders and CI/CD | Day 2, Day 23 |
| 9. Data modelling (5%) | Layout of Delta and Iceberg | Day 5 |
|  | Dimensional models | Day 13 |
|  | Metric views | Day 13, Day 19, Day 22 |
| Sharing and federation (in sections 2, 6) | OpenSharing, Databricks to Databricks and open | Day 18, Day 27 |
|  | Clean rooms | Day 18 |
|  | Lakehouse Federation | Day 18 |
| DP-750 additions | Azure Monitor and Log Analytics | Day 24 |
|  | Deployment by REST | Day 5, Day 23, Day 24, Day 25 |
|  | Azure Data Factory | Day 8, Day 25 |
|  | Key Vault | Day 15, Day 17, Day 23, Day 27 |
|  | ADLS, access connector | Day 15 |
|  | Dataflow, dbt, Power BI | Day 18, Day 19 |

## Items that could not be verified

| Place | Open point | What to do |
|---|---|---|
| Day 14, mock interview | Whether old versions of a table that a pipeline manages can still be read after a full refresh | Try it in a test pipeline before you rely on it |
| Day 24, alert in Log Analytics | The exact name of the action for a failed run | List the values in your workspace with `DatabricksJobs \| distinct ActionName` |

## Contradiction in the official documentation

Microsoft's page about migrating a data warehouse says that transactions exist only for single tables. The newer Transactions page describes transactions over several tables, with conditions. This document follows the newer page (Part 7, case A8).

## Limits you should know

- **Status and names** are those of December 2026. The platform changes each month. Check the release notes one week before an interview.
- **Salary figures** in Day 28 come from public websites with different methods. They are an orientation and no promise.
- **The field scenarios** in Part 7 are constructed. Their mechanisms are real, but companies, log lines and volumes are invented for teaching. Times measured on a laptop show ratios, not what a cluster would need.
- **Prices and volumes** in system designs and cost examples are assumptions for calculation, not price lists.
- **Thirty days of study do not replace operation.** You will be able to explain, design and build. Experience with large production systems comes only from doing it. Say so in the interview; it strengthens your credibility.
