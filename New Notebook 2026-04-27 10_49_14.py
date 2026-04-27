# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, month, year

spark = SparkSession.builder.getOrCreate()

df = spark.table("default.retail_data")

df_clean = df.na.drop(subset=["CustomerID", "InvoiceNo", "Description"])
df_clean = df_clean.filter(~col("InvoiceNo").startswith("C"))
df_clean = df_clean.withColumn("TotalPrice", col("Quantity") * col("UnitPrice"))

top_products = df_clean.groupBy("Description") \
    .sum("TotalPrice") \
    .orderBy("sum(TotalPrice)", ascending=False) \
    .limit(10)

display(top_products)

df_clean = df_clean.withColumn("Month", month(col("InvoiceDate")))
df_clean = df_clean.withColumn("Year", year(col("InvoiceDate")))

sales_over_time = df_clean.groupBy("Year", "Month") \
    .sum("TotalPrice") \
    .orderBy("Year", "Month")

display(sales_over_time)

sales_by_country = df_clean.groupBy("Country") \
    .sum("TotalPrice") \
    .orderBy("sum(TotalPrice)", ascending=False)

display(sales_by_country)

top_customers = df_clean.groupBy("CustomerID") \
    .sum("TotalPrice") \
    .orderBy("sum(TotalPrice)", ascending=False) \
    .limit(10)

display(top_customers)

# COMMAND ----------

df = spark.read.csv("/Volumes/workspace/default/retail_data/retail_data.csv", header=True, inferSchema=True)
df.show()
df.write.mode("overwrite").saveAsTable("default.retail_data")
spark.sql("SHOW TABLES").show()

# COMMAND ----------

df = spark.read.csv("C:/Users/CHIKITHA/Downloads/retail_data_10000.csv", header=True, inferSchema=True)

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, month, year

spark = SparkSession.builder.getOrCreate()

df = spark.table("default.retail_data")

df_clean = df.na.drop(subset=["CustomerID", "InvoiceNo", "Description"])
df_clean = df_clean.filter(~col("InvoiceNo").startswith("C"))
df_clean = df_clean.withColumn("TotalPrice", col("Quantity") * col("UnitPrice"))

top_products = df_clean.groupBy("Description") \
    .sum("TotalPrice") \
    .orderBy("sum(TotalPrice)", ascending=False) \
    .limit(10)

display(top_products)

df_clean = df_clean.withColumn("Month", month(col("InvoiceDate")))
df_clean = df_clean.withColumn("Year", year(col("InvoiceDate")))

sales_over_time = df_clean.groupBy("Year", "Month") \
    .sum("TotalPrice") \
    .orderBy("Year", "Month")

display(sales_over_time)

sales_by_country = df_clean.groupBy("Country") \
    .sum("TotalPrice") \
    .orderBy("sum(TotalPrice)", ascending=False)

display(sales_by_country)

top_customers = df_clean.groupBy("CustomerID") \
    .sum("TotalPrice") \
    .orderBy("sum(TotalPrice)", ascending=False) \
    .limit(10)

display(top_customers)-

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import matplotlib.pyplot as plt

spark = SparkSession.builder.getOrCreate()

# Load table
df = spark.table("default.retail_data")

# Clean data
df_clean = df.na.drop(subset=["CustomerID", "InvoiceNo", "Description"])
df_clean = df_clean.filter(~col("InvoiceNo").startswith("C"))
df_clean = df_clean.withColumn("TotalPrice", col("Quantity") * col("UnitPrice"))

# Top products
top_products = df_clean.groupBy("Description") \
    .sum("TotalPrice") \
    .orderBy("sum(TotalPrice)", ascending=False) \
    .limit(10)

# Convert to pandas
top_products_pd = top_products.toPandas()

# Pie chart
plt.figure()

plt.pie(
    top_products_pd["sum(TotalPrice)"],
    labels=top_products_pd["Description"],
    autopct='%1.1f%%'
)

plt.title("Top 10 Products by Sales")

plt.show()

# COMMAND ----------

sales_pd = sales_over_time.toPandas()

plt.figure()
plt.plot(sales_pd["Month"], sales_pd["sum(TotalPrice)"], marker='o')
plt.title("Monthly Sales Trend")
plt.xlabel("Month")
plt.ylabel("Sales")
plt.show()

# COMMAND ----------

country_pd = sales_by_country.toPandas()

plt.figure()
plt.bar(country_pd["Country"], country_pd["sum(TotalPrice)"])
plt.title("Sales by Country")
plt.xlabel("Country")
plt.ylabel("Total Sales")
plt.show()

# COMMAND ----------

import matplotlib.pyplot as plt

# Convert Spark → Pandas
top_customers_pd = top_customers.toPandas()

plt.figure()
plt.bar(top_customers_pd["CustomerID"].astype(str), top_customers_pd["sum(TotalPrice)"])

plt.title("Top 10 Customers by Total Sales")
plt.xlabel("Customer ID")
plt.ylabel("Total Sales")

plt.xticks(rotation=45)

plt.show()

# COMMAND ----------

import matplotlib.pyplot as plt

# Convert to pandas
top_products_pd = top_products.toPandas()

plt.figure()

plt.pie(
    top_products_pd["sum(TotalPrice)"],
    labels=top_products_pd["Description"],
    autopct='%1.1f%%'
)

plt.title("Top 10 Products by Sales")

plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC