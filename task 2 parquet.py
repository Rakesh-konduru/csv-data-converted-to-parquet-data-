# Databricks notebook source
sales_df = spark.read.table("samples.tpch.orders")
customer_df = spark.read.table("samples.tpch.customer")

# COMMAND ----------

print("sales data")
sales_df.show(5)


# COMMAND ----------

print("orders data")
customer_df.show(5)

# COMMAND ----------

customer_df.printSchema()
customer_df.describe().show()

# COMMAND ----------

sales_df.printSchema()
sales_df.describe().show()

# COMMAND ----------

sales_df = spark.read.csv(
    "/FileStore/sales.csv",
    header=True,
    inferSchema=True
)

# COMMAND ----------

customer_df = spark.read.csv(
    "/FileStore/customers.csv",
    header=True,
    inferSchema=True
)

# COMMAND ----------

sales_df = sales_df.fillna(0)

# COMMAND ----------

customer_df=customer_df.fillna(0)


# COMMAND ----------

sales_df = sales_df.dropDuplicates()
customer_df=customer_df.dropDuplicates()

# COMMAND ----------

sales_df = spark.read.csv("/FileStore/sales.csv", header=True, inferSchema=True) \
    .fillna(0) \
    .dropDuplicates()

customer_df = spark.read.csv("/FileStore/customers.csv", header=True, inferSchema=True) \
    .fillna(0) \
    .dropDuplicates()

# COMMAND ----------

sales_df = spark.read.table("samples.tpch.orders")
customer_df = spark.read.table("samples.tpch.customer")

# COMMAND ----------

sales_df.show(5)
customer_df.show(5)

# COMMAND ----------

joined_df = sales_df.join(
    customer_df,
    sales_df.o_custkey == customer_df.c_custkey,
    "inner"
)

joined_df.show(5)

# COMMAND ----------

joined_df = sales_df.join(
    customer_df,
    sales_df.o_custkey == customer_df.c_custkey,
    "inner"
)

joined_df.count()

# COMMAND ----------

sales_selected = sales_df.select(
    "o_orderkey",
    "o_custkey",
    "o_totalprice"
)

# COMMAND ----------

customer_selected = customer_df.select(
    "c_custkey",
    "c_name"
)

# COMMAND ----------

joined_cleaned_df = sales_selected.join(
    customer_selected,
    sales_selected.o_custkey == customer_selected.c_custkey,
    "inner"
)

# COMMAND ----------

joined_cleaned_df.show(5)

# COMMAND ----------

from pyspark.sql.functions import avg

avg_sales = joined_cleaned_df.groupBy("c_name").agg(
    avg("o_totalprice").alias("avg_sales")
)

avg_sales.show()

# COMMAND ----------

from pyspark.sql.functions import sum

total_revenue = joined_cleaned_df.groupBy("c_name").agg(
    sum("o_totalprice").alias("total_revenue")
)

total_revenue.show()

# COMMAND ----------

clean_df = joined_cleaned_df.select(
    "o_orderkey",
    "o_custkey",
    "o_totalprice",
    "c_name"
)

# COMMAND ----------

small_df = clean_df.limit(1000)

# COMMAND ----------

pdf = small_df.toPandas()

# COMMAND ----------

joined_cleaned_df.select(
    "o_orderkey",
    "o_custkey",
    "o_totalprice",
    "c_name"
).limit(1000).createOrReplaceTempView("temp_clean_data")

# COMMAND ----------

clean_df = spark.sql("SELECT * FROM temp_clean_data")

# COMMAND ----------

pdf = clean_df.toPandas()

# COMMAND ----------

pdf.to_parquet("joined_data.parquet")

# COMMAND ----------

joined_cleaned_df.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("final_output")

# COMMAND ----------

spark.read.table("final_output").show(5)

# COMMAND ----------

joined_cleaned_df.select(
    "o_orderkey",
    "o_custkey",
    "o_totalprice",
    "c_name"
).limit(20).show()

# COMMAND ----------

import pandas as pd
import os

if os.path.exists("data1.csv"):
    df = pd.read_csv("data1.csv")
    df.to_parquet("final_data.parquet")
else:
    print("The file 'data1.csv' does not exist.")

# COMMAND ----------

df.head()

# COMMAND ----------

import pandas as pd

df = pd.read_csv("data1.csv")
df.to_parquet("final_data.parquet")

print("Parquet file created successfully!")

# COMMAND ----------

import pandas as pd

df = pd.read_parquet("final_data.parquet")
print(df.head())

# COMMAND ----------

import pandas as pd

df = pd.read_parquet("transformed_data.parquet")
print(df.head())