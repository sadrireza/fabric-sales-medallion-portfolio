# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b4aed6c5-d877-42cc-a4fe-5ad6407e3510",
# META       "default_lakehouse_name": "ManufacturingLakehouse",
# META       "default_lakehouse_workspace_id": "13959a49-3d29-4e3b-b65e-6e6b39a9b411",
# META       "known_lakehouses": [
# META         {
# META           "id": "b4aed6c5-d877-42cc-a4fe-5ad6407e3510"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# 1. Imports
from pyspark.sql import functions as F

# 2. Read Bronze table
bronze_df = spark.table('dbo.lab_bronze_sales')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Create Silver DataFrame from Bronze DataFrame
silver_df = (
    bronze_df

    #clean customername:
    #remove extra spaces from the beginning and end
    .withColumn(
        'CustomerName',
        F.trim(F.col('CustomerName'))
    )

    # Standardize OrderID data type
    # Convert OrderID to long integer
    .withColumn(
        'OrderID',
        F.col('OrderID').cast('long')
    )

    # Standardize OrderDate data type
    # Convert OrderDate to real date type
    .withColumn(
        'OrderDate',
        F.to_date(F.col('OrderDate'))
    )

    # Standardize Amount data type
    # Convert Amount to double
    .withColumn(
        'Amount',
        F.col('Amount').cast('double')
    )

    # Data quality rules
    # keep only rows with a valid OrderID
    .filter(F.col('OrderID').isNotNull())

    # keep only rows where CustomerName is not null
    .filter(F.col('CustomerName').isNotNull())

    # keep only rows where CustomerName is not empty
    .filter(F.col('CustomerName') != '')

    # keep only rows with a valid OrderDate
    .filter(F.col('OrderDate').isNotNull())

    # keep only rows where Amount is valid
    .filter(F.col('Amount').isNotNull())

    # Silver's Business Rule: keep only rows with positive sales
    .filter(F.col('Amount') >= 0)

    # remove duplicate orders based on OrderID
    .drop_duplicates(['OrderID'])
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Write the cleaned Silver DataFrame as a Permanent Delta table
silver_df.write \
.format('delta') \
.mode('overwrite') \
.saveAsTable('dbo.lab_silver_sales')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Read the permanent Silver table as the sorce for Gold
gold_source_df = spark.table('dbo.lab_silver_sales')

# Add SalesMonth for Monthly business aggregation
gold_source_df = gold_source_df.withColumn(
    'SalesMonth',
    F.date_format(F.col('OrderDate'), 'yyyy-MM')
)

# Build Gold business KPIs
gold_df = (
    gold_source_df
    .groupBy('SalesMonth', 'CustomerName')
    .agg(
        F.count('OrderID').alias('OrderCount'),
        F.sum('Amount').alias('TotalSales'),
        F.round(F.avg('Amount'), 2).alias('AverageOrderValue')
    )
    .orderBy('CustomerName', 'SalesMonth')
)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Write the Gold DataFrame as a Permanent Gold Delta table
gold_df.write \
.format('delta') \
.mode('overwrite') \
.saveAsTable('dbo.lab_gold_customer_monthly_sales')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
