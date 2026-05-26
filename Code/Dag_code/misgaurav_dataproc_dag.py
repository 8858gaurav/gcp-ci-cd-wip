from airflow import DAG
from datetime import datetime
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocSubmitJobOperator,
    DataprocDeleteClusterOperator,
)

PROJECT_ID = "misgaurav"
REGION = "asia-south1"
CLUSTER_NAME = "airflow-dataproc-cluster-v2"

PYSPARK_JOB = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "pyspark_job": {
        "main_python_file_uri": "gs://misgauravbucket/jobs/wordcount.py",
    },
}

with DAG(
    dag_id="dataproc_pyspark_job_backfill",
    start_date=datetime(2026, 3, 1),
    schedule_interval="@daily", 
    # schedule_interval="0 2 * * *",  # Daily at 2 AM
    catchup=True,
) as dag:

    create_cluster = DataprocCreateClusterOperator(
        task_id="create_cluster",
        project_id=PROJECT_ID,
        cluster_name=CLUSTER_NAME,
        region=REGION,
        cluster_config={
            "gce_cluster_config": {
                "service_account": "misgaurav-composer-sa@misgaurav.iam.gserviceaccount.com",
                # This allows Dataproc to pick the best zone (a, b, or c) automatically
                "internal_ip_only": False, 
            },
            "master_config": {
                "num_instances": 1,
                "machine_type_uri": "n2-standard-2", # Upgraded from n1 to n2
            },
            "worker_config": {
                "num_instances": 2,
                "machine_type_uri": "n2-standard-2", # Upgraded from n1 to n2
            },
            # This block enables Auto-Zone placement
            "endpoint_config": {
                "enable_http_port_access": True
            }
        },
    )

    submit_job = DataprocSubmitJobOperator(
        task_id="submit_pyspark_job",
        job=PYSPARK_JOB,
        region=REGION,
        project_id=PROJECT_ID,
    )

    delete_cluster = DataprocDeleteClusterOperator(
        task_id="delete_cluster",
        project_id=PROJECT_ID,
        cluster_name=CLUSTER_NAME,
        region=REGION,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    create_cluster >> submit_job >> delete_cluster