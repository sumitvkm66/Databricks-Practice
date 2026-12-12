# Databricks notebook source
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("Test").getOrCreate()

# COMMAND ----------

df = spark.read.format("csv")\
    .option('delimiter',',')\
    .option("header","true")\
    .load("/Volumes/my_catalog/default/mnt/employee1.csv")

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.show()

# COMMAND ----------

schema = "id int, name string, age int,salary int, address string, nominee string, _corrupt_record string"

# COMMAND ----------

schema = "id int, name string, age int,salary int, address string, nominee string"

# COMMAND ----------

df = spark.read.format("csv")\
    .option("header","true")\
    .option('delimiter',',')\
    .schema(schema)\
    .option("mode","permissive")\
    .load("/Volumes/my_catalog/default/mnt/employee1.csv")

df.show(truncate=False)

# COMMAND ----------

df = spark.read.format("csv")\
    .option("header","true")\
    .schema(schema)\
    .option("badRecordsPath","/Volumes/my_catalog/default/mnt/employee")\
    .load("/Volumes/my_catalog/default/mnt/employee1.csv")

df.show()

# COMMAND ----------

# MAGIC %fs
# MAGIC ls /Volumes/my_catalog/default/mnt/employee

# COMMAND ----------

# MAGIC %fs
# MAGIC ls dbfs:/Volumes/my_catalog/default/mnt/employee/20250926T162755/bad_records

# COMMAND ----------

bad_df = spark.read.format("json")\
    .option("header","true")\
    .load("dbfs:/Volumes/my_catalog/default/mnt/employee/20250926T162755/bad_records/part-00000-e0245f63-68ed-49c6-b8c4-9d887a55555e")

# COMMAND ----------

display(bad_df)
