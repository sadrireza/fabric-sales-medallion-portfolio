# Microsoft Fabric Sales Analytics | End-to-End Data Engineering

## Project Overview

An end-to-end sales data engineering and business intelligence project built using Microsoft Fabric.

The project demonstrates how to ingest, transform, validate, and model sales data, then deliver business insights through Power BI.

## Architecture

**Source (Lakehouse Sales Table)**  
↓  
**Copy Job → Bronze Layer**  
↓  
**Dataflow Gen2 → Cleaned Silver Layer**  
↓  
**Customer Dimension Synchronization**  
↓  
**Data Quality Validation**  
↓  
**Warehouse FactSales MERGE**  
↓  
**Semantic Model → Power BI Dashboard**

A parallel PySpark notebook processes data through additional Silver and Gold transformations.

## Technologies Used

- Microsoft Fabric Data Factory
- Fabric Lakehouse and Delta Tables
- PySpark and Spark SQL
- Dataflow Gen2 and Power Query
- Fabric Warehouse and T-SQL
- Power BI, Semantic Models, and DAX
- Git and GitHub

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
