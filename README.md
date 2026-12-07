# Microsoft Fabric Sales Analytics | End-to-End Data Engineering

## Project Overview

An end-to-end sales data engineering and business intelligence project built using Microsoft Fabric.

The project demonstrates how to ingest, transform, validate, and model sales data, then deliver business insights through Power BI.


## Architecture

```mermaid
flowchart TD
    A["Source: Lakehouse Sales Table"]
    B["Copy Job: Bronze Layer"]
    C["PySpark Notebook: Silver & Gold"]
    D["Dataflow Gen2: Cleaned Silver"]
    E["Sync_DimCustomer"]
    F["Validate_Silver_Quality"]
    G["Warehouse: MERGE FactSales"]
    H["Semantic Model"]
    I["Power BI Report"]

    A --> B
    B --> C
    B --> D
    D --> E
    E --> F
    F --> G
    G --> H
    H --> I

    classDef source fill:#dbeafe,stroke:#2563eb,color:#172554
    classDef transform fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef warehouse fill:#f3e8ff,stroke:#9333ea,color:#581c87

    class A,B source
    class C,D,E,F transform
    class G,H,I warehouse
```
## Technologies Used

- Microsoft Fabric Data Factory
- Fabric Lakehouse and Delta Tables
- PySpark and Spark SQL
- Dataflow Gen2 and Power Query
- Fabric Warehouse and T-SQL
- Power BI, Semantic Models, and DAX
- Git and GitHub


## Dashboard Preview

![Sales Performance Dashboard](sales-dashboard.png)

The dashboard presents sales KPIs, monthly trends,
customer comparisons, and month-over-month analysis.

Note: December 2026 is a partial reporting month.


## Pipeline Execution

![Successful Fabric Pipeline Run](pipeline-run-success.png)

The Fabric pipeline successfully completed all six activities,
including data ingestion, transformation, customer synchronization,
data quality validation, and Warehouse loading.

Test case: Order 1015 for a new customer (Tesla)
was processed successfully.

## Key Features

- Automated data ingestion and transformation
- Bronze, Silver, and Gold data processing
- Data cleansing and duplicate removal
- Automatic synchronization of new customers
- SQL-based data quality checks
- Incremental fact synchronization using MERGE
- Pipeline monitoring, retry configuration, and failure handling
- Sales reporting with Power BI

## Data Model

The analytical Warehouse uses a star schema with:

- **FactSales:** Sales orders, dates, amounts, and customer keys
- **DimCustomer:** Unique customers and surrogate keys
- **DimDate:** Date attributes for time-based analysis

## Validation Example

A new customer, Tesla, was introduced through test order `1015` for an amount of `3000`.

The Fabric Pipeline completed successfully, synchronized the customer dimension, and loaded the order into the Warehouse.

## Purpose

This project is part of a practical data engineering and BI portfolio, demonstrating skills in building, orchestrating, validating, and monitoring analytical data pipelines.
