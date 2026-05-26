from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, ArrayType, FloatType
from datetime import date
spark = SparkSession.builder.appName("Pyspark_Practice").getOrCreate()

# Input paths
input_path = "gs://misgauravbucket/input/orders/*.json"
df = spark.read.json(input_path)
df = df.withColumn("file_name", input_file_name())
df = df.withColumn("file_date",to_date(regexp_extract("file_name", r'(\d{8})', 1), "yyyyMMdd"))
df = df.filter(col("file_date").isNotNull())

latest_date = df.agg(max("file_date")).first()[0]
df_latest = df.filter(col("file_date") == latest_date)
latest_files = [row[0] for row in df_latest.select("file_name").distinct().collect()]

print(f"Latest date: {latest_date}")
print(f"Files processed: {latest_files}")

if not latest_files:
    raise Exception("No latest files found")

# BigQuery configs
temp_gcs_bucket = "misgauravbucket"
bq_table = "gauravmis.misgauravdataset.orders_summary"

orders_schema = StructType([StructField("orders", ArrayType(StructType([
    StructField("order_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("amount", FloatType(), True),  # define type
    StructField("order_status", StringType(), True)
])), True)])

df_latest = spark.read.schema(orders_schema).json(latest_files)

orders_df = df_latest.select(explode("orders").alias("orders")).select("orders.*") 
y = [x for x in orders_df.columns if orders_df.agg(count(x)).first()[0] == 0]
orders_df= orders_df.drop(*y)
orders_df = orders_df.dropDuplicates(["order_id"])

# Write output to BigQuery
try:
    existing_df = spark.read.format("bigquery").option("table", bq_table).load().select("order_id")
    final_df = orders_df.join(existing_df, "order_id", "left_anti")
except Exception as e:
    print("First run or table not found:", e)
    final_df = orders_df

if final_df.rdd.isEmpty():
    print("No new records to insert")
else:
    final_df.write \
    .format("bigquery") \
    .option("table", bq_table) \
    .option("temporaryGcsBucket", temp_gcs_bucket) \
    .mode("append") \
    .save()