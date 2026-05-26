from airflow import DAG
import pendulum  # Import this to handle timezones
from datetime import datetime, timedelta
from airflow.utils.trigger_rule import TriggerRule

from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocSubmitJobOperator,
    DataprocDeleteClusterOperator,
)
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.operators.python import PythonOperator

local_tz = pendulum.timezone("Asia/Kolkata")

# Constants
PROJECT_ID = "gauravmis"
REGION = "asia-south1"
CLUSTER_NAME = "airflow-dataproc-cluster-v2"

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="continuous_processing_pipeline_gcs_to_bq",
    start_date=datetime(2024, 1, 1, tzinfo=local_tz),  # Start date in local timezoneß
    schedule_interval="*/15 21 * * *", 
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
) as dag:

    # ---------- Sanity task ----------
    def test():
        print("DAG IS REALLY RUNNING")

    test_task = PythonOperator(
        task_id="test_task",
        python_callable=test,
    )

    # ---------- CREATE CLUSTER ----------
    # Using deferrable=True allows the worker to go free while GCP builds the VMs.
    # REQUIRES: Airflow Triggerer enabled in Composer environment resources.
    create_cluster = DataprocCreateClusterOperator(
        task_id="create_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        use_if_exists=True,      # <--- ADD THIS LINE
        deferrable=True, 
        cluster_config={
            "gce_cluster_config": {
                "service_account": "misgaurav-composer-sa@gauravmis.iam.gserviceaccount.com",
                "internal_ip_only": True,
                "metadata": {"enable-oslogin": "true"},
            },
            "master_config": {
                "num_instances": 1,
                "machine_type_uri": "e2-standard-2",
                "disk_config": {
                    "boot_disk_type": "pd-standard",
                    "boot_disk_size_gb": 32,
                },
            },
            "worker_config": {
                "num_instances": 2,
                "machine_type_uri": "e2-standard-2",
                "disk_config": {
                    "boot_disk_type": "pd-standard",
                    "boot_disk_size_gb": 32,
                },
            },
            "software_config": {
                "image_version": "2.2-debian12",
                "optional_components": ["JUPYTER"],
                "properties": {
                "spark:spark.eventLog.enabled": "true",
                "spark:spark.eventLog.dir": "gs://misgauravbucket/spark-events/",
                 "spark:spark.history.fs.logDirectory": "gs://misgauravbucket/spark-events/"
                },
            },
            "lifecycle_config": {
                "idle_delete_ttl": "2100s",
            },
            "endpoint_config": {
                "enable_http_port_access": True,
            },
        },
    )

    # ---------- PYSPARK JOB CONFIG HELPER ----------
    def pyspark_job_template(uri):
        return {
            "placement": {"cluster_name": CLUSTER_NAME},
            "pyspark_job": {
                "main_python_file_uri": uri,
            },
            "labels": {"source": "airflow"} 
        }

    # ---------- PYSPARK JOBS (DEFERRABLE) ----------
    # Removed 'asynchronous=True' and added 'deferrable=True'.
    # This makes the task "wait" for completion so BigQuery tasks don't start too early,
    # but it doesn't waste a worker slot while waiting.
    
    orders_job = DataprocSubmitJobOperator(
        task_id="orders_job",
        job=pyspark_job_template("gs://misgauravbucket/jobs/orders_scripts.py"),
        region=REGION,
        project_id=PROJECT_ID,
        deferrable=True,
    )

    customers_job = DataprocSubmitJobOperator(
        task_id="customers_job",
        job=pyspark_job_template("gs://misgauravbucket/jobs/customers_scripts.py"),
        region=REGION,
        project_id=PROJECT_ID,
        deferrable=True,
    )

    emp_job = DataprocSubmitJobOperator(
        task_id="emp_job",
        job=pyspark_job_template("gs://misgauravbucket/jobs/emp_scripts.py"),
        region=REGION,
        project_id=PROJECT_ID,
        deferrable=True,
    )

    # ---------- BIGQUERY VALIDATION ----------
    def bq_check(task_id, table):
        return BigQueryInsertJobOperator(
            task_id=task_id,
            configuration={
                "query": {
                    "query": f"SELECT COUNT(*) FROM `{table}`",
                    "useLegacySql": False,
                }
            },
            location="asia-south1",
        )

    bq_orders = bq_check("bq_orders_check", "gauravmis.misgauravdataset.orders_summary")
    bq_customers = bq_check("bq_customers_check", "gauravmis.misgauravdataset.customers_summary")
    bq_emp = bq_check("bq_emp_check", "gauravmis.misgauravdataset.emp_summary")

    # ---------- DELETE CLUSTER ----------
    # trigger_rule=ALL_DONE ensures cluster is deleted even if Spark jobs fail.
    delete_cluster = DataprocDeleteClusterOperator(
        task_id="delete_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # ---------- FLOW ----------
    test_task >> create_cluster  >> [orders_job, customers_job, emp_job]
    
    orders_job >> bq_orders
    customers_job >> bq_customers
    emp_job >> bq_emp
    
    [bq_orders, bq_customers, bq_emp] >> delete_cluster