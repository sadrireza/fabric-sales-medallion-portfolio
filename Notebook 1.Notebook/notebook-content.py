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

# Welcome to your new notebook
# Type here in the cell editor to add code!
df = spark.table("dbo.sales")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import sum

customer_sales = (
    df
    .groupBy('CustomerName')
    .agg(sum("Amount").alias("TotalSales"))
    .orderBy("TotalSales", ascending = False)
)

display(customer_sales)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

customer_sales.write\
.mode('overwrite')\
.format('delta')\
.saveAsTable('dbo.customersalessummary_PySpark')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# read Bronze

bronze_df = spark.table('dbo.lab_bronze_sales')
display(bronze_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# create silver data frame
# implement four rules

# Correct import: use functions (plural), not function
from pyspark.sql import functions as F

silver_df = (
    bronze_df
    # Standardize and trim customer name
    .withColumn(
        'CustomerName',
        F.trim(F.col('CustomerName'))
    )
    # Cast OrderID to long
    .withColumn(
        'OrderID',
        F.col('OrderID').cast('long')
    )
    # Convert OrderDate to proper date type
    .withColumn(
        'OrderDate',
        F.to_date(F.col('OrderDate'))
    )
    # Cast Amount to double
    .withColumn(
        'Amount',
        F.col('Amount').cast('double')
    )
    # Apply data quality rules
    .filter(F.col('OrderID').isNotNull())
    .filter(F.col('CustomerName').isNotNull())
    .filter(F.col('CustomerName') != '')
    .filter(F.col('OrderDate').isNotNull())
    .filter(F.col('Amount').isNotNull())
    .filter(F.col('Amount') > 0)
    # Remove duplicate orders
    .dropDuplicates(['OrderID'])
)

display(silver_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# How many rows are affected by Cleaning

bronze_count = bronze_df.count()
silver_count = silver_df.count()

print('Bronze rows:', bronze_count)
print('Silver rows:', silver_count)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Creating Permanent Silver Table in Lakehouse

silver_df.write\
.format('delta')\
.mode('overwrite')\
.saveAsTable('dbo.lab_silver_sales')  # dbo is schema and the rest is name

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Create Gold in Lakehouse
gold_source_df = spark.table('dbo.lab_silver_sales')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Adding Business Elements
# Create Column Month
from pyspark.sql import functions as F
gold_source_df = gold_source_df.withColumn(
    'SalesMonth',
    F.date_format(F.col('OrderDate'), 'yyyy-MM')
)

display(gold_source_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Create Gold Business KPIs part 2

gold_df = (
    gold_source_df
    .groupBy('SalesMonth', 'CustomerName')  #grouping based on both columns
    .agg(                           # calculations done on each group above
        F.count('OrderID').alias('OrderCount'),
        F.sum('Amount').alias('TotalSales'),
        F.round(F.avg('Amount'), 2).alias('AverageOrderValue')
    )
)
gold_df=gold_df.orderBy('CustomerName','SalesMonth')
display(gold_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Save real Gold Table

gold_df.write\
.format('delta')\
.mode('overwrite')\
.saveAsTable('dbo.lab_gold_customer_monthly_sales')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# drop wrong table
spark.sql('DROP TABLE IF EXISTS dbo.dbo_lab_silver_sales')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# column data types
# read the source Delta table from the Lakehouse
source_df = spark.table ('dbo.sales')

# Display column names and their data types
source_df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# PURPOSE:
# Create a new sales DataFrame using the exact schema
# of dbo.sales, then preview it without changing the table.

# import python's date type
from datetime import date

# get the schema of the existing sales table
sales_schema = spark.table('dbo.sales').schema

# define one new sales order
new_order = [
    (1013, 'Siemens', date(2026, 11, 20), 4800.0)
]

# create a data frame using the existing schema
new_df = spark.createDataFrame(
    new_order,
    schema= sales_schema
)

# display the schema and the new record
new_df.printSchema()
new_df.show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# PURPOSE:
# Add the new order to dbo.sales without creating duplicates.

# Check if OrderID 1013 already exists in the source table
existing_count = spark.table('dbo.sales')\
.filter('OrderID = 1013') \
.count()

# Append only if the order is not already present
if existing_count == 0:

    # Writing the Dataframe into the existing Delta Table
    (
        new_df.write
        .format("delta")
        .mode('append')
        .saveAsTable('dbo.sales')
        )

    print('New Order added successfully.')

else:
    print('Order already exists. Nothing added.')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# PURPOSE:
# Verify the total number of sales records
# and confirm that OrderID 1013 exists in dbo.sales.

# Read the updated source table
sales_df = spark.table('dbo.sales')

# Count and Display all records
print('Total orders:', sales_df.count())

# Find and Display the new Siemens order
sales_df.filter('OrderID = 1013').show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# After creating Pipeline and Warehouse
# Insert and update sales raw data
# then we will merge data to warehouse

# Test1: Insert a new order
# add order 1014 for ABB, amount = 2500

spark.sql("""
insert into dbo.sales
(OrderID, CustomerName, OrderDate, Amount)
Values
(1014, 'ABB', '2026-11-24', 2500.00)
""")

# test2: update an existing order
# change order 1013 amount from 4800 to 5000
# and date to 2026-11-25


spark.sql("""
update dbo.sales
set amount = 5000.00,
OrderDate = DATE '2026-11-25'
where OrderID = 1013
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# PURPOSE:
# Add one test order for a new customer (Tesla).
# Test automatic customer creation in the Fabric Pipeline.
# Execute this INSERT only once.

spark.sql('''
insert into dbo.sales
(OrderID, CustomerName, OrderDate, Amount)
Values
(1015, 'Tesla', DATE '2026-12-07', 3000.00)
''')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
