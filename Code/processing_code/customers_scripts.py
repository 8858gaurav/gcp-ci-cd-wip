from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, ArrayType, FloatType
from datetime import date
spark = SparkSession.builder.appName("Pyspark_Practice").getOrCreate()

# Input paths
input_path = "gs://misgauravbucket/input/customers/*.json"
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
bq_table = "gauravmis.misgauravdataset.customers_summary"

customers_schema = StructType([
    StructField("data", ArrayType(
        StructType([
            StructField("customer_id", IntegerType()),
            StructField("customer_name", StringType()),
            StructField("state", StringType())
        ])
    ))
])

df_latest = spark.read.schema(customers_schema).json(latest_files)

customers_df = df_latest.select(inline("data"))
y = [x for x in customers_df.columns if customers_df.agg(count(x)).first()[0] == 0]
customers_df= customers_df.drop(*y)
customers_df = customers_df.dropDuplicates(["customer_id"])

# Write output to BigQuery
try:
    existing_df = spark.read.format("bigquery").option("table", bq_table).load().select("customer_id")
    final_df = customers_df.join(existing_df, "customer_id", "left_anti")
except Exception as e:
    print("First run or table not found:", e)
    final_df = customers_df

if final_df.rdd.isEmpty():
    print("No new records to insert")
else:
    final_df.write \
    .format("bigquery") \
    .option("table", bq_table) \
    .option("temporaryGcsBucket", temp_gcs_bucket) \
    .mode("append") \
    .save()