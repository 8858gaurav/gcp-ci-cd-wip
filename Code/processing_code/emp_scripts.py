from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, ArrayType, FloatType
from datetime import date
spark = SparkSession.builder.appName("Pyspark_Practice").getOrCreate()

# Input paths
input_path = "gs://misgauravbucket/input/emp/*.json"
df = spark.read.json(input_path)
df = df.withColumn("file_name", input_file_name())
df = df.withColumn("file_date",to_date(regexp_extract("file_name", r'(\d{8})', 1), "yyyyMMdd"))
df = df.filter(col("file_date").isNotNull())

latest_date = df.agg(max("file_date")).first()[0]
df_latest = df.filter(col("file_date") == latest_date)
latest_files = [row[0] for row in df_latest.select("file_name").distinct().collect()]
# or df_latest.select("file_name").distinct().first()

print(f"Latest date: {latest_date}")
print(f"Files processed: {latest_files}")

if not latest_files:
    raise Exception("No latest files found")

# BigQuery configs
temp_gcs_bucket = "misgauravbucket"
bq_table = "gauravmis.misgauravdataset.emp_summary"

emp_schema = StructType([
    StructField("emp_details", ArrayType(StructType([
        StructField("salary", IntegerType(), True),
        StructField("occupation", StringType(), True)
    ])), True),
    StructField("others", ArrayType(StructType([
        StructField("emp_id", IntegerType(), True)
    ])), True)
])

df_latest = spark.read.schema(emp_schema).json(latest_files)

emp_df = df_latest.select(arrays_zip(col("emp_details"), col("others")).alias("zipped")) \
.select(inline("zipped")).select(col("emp_details.salary"), col("emp_details.occupation"), col("others.emp_id"))
y = [x for x in emp_df.columns if emp_df.agg(count(x)).first()[0] == 0]
emp_df= emp_df.drop(*y)
emp_df = emp_df.dropDuplicates(["emp_id"])

# Write output to BigQuery
try:
    existing_df = spark.read.format("bigquery").option("table", bq_table).load().select("emp_id")
    final_df = emp_df.join(existing_df, "emp_id", "left_anti")
except Exception as e:
    print("First run or table not found:", e)
    final_df = emp_df

if final_df.rdd.isEmpty():
    print("No new records to insert")
else:
    final_df.write \
    .format("bigquery") \
    .option("table", bq_table) \
    .option("temporaryGcsBucket", temp_gcs_bucket) \
    .mode("append") \
    .save()
