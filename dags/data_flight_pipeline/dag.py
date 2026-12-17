from __future__ import annotations

from datetime import datetime, timedelta
import logging
import os
from typing import Any

from airflow.decorators import dag, task, task_group
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.operators.s3 import S3CreateBucketOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

from data_flight_pipeline.utils import format_dbt_vars, upload_to_s3

logger = logging.getLogger(__name__)

# -----------------------------------------------------------------------------
# - VARS (avoiding top-level Variable.get DB queries during DAG parsing)
# -----------------------------------------------------------------------------
DAG_NAME = "flights_data_pipeline"
OWNER = os.environ.get("DAG_OWNER", "lavelazquezd@proton.me")
EXECUTION_DATE = "{{ ds }}"

# S3 / MinIO configuration (Jinja-templated where supported, env for conn_id)
S3_BUCKET = "{{ var.value.get('s3_bucket', 'flights-data-lake') }}"
LOCAL_RAW_PATH = "{{ var.value.get('local_raw_path', '/opt/airflow/data/raw') }}"
AWS_CONN_ID = os.environ.get("AWS_CONN_ID", "aws_default")

# Spark configuration (Jinja-templated; local mode uses driver memory)
SPARK_DRIVER_MEMORY = "{{ var.value.get('spark_executor_memory', '2g') }}"


def get_etl_vars(etl_name: str, execution_date: str) -> str:
    """Generate Jinja-templated ETL configuration as a JSON string."""
    if etl_name == "aviationstack":
        return (
            '{"raw_dir": "s3a://'
            + S3_BUCKET
            + f'/raw/insert_date={execution_date}", '
            + '"bronze_dir": "s3a://'
            + S3_BUCKET
            + f'/bronze/insert_date={execution_date}", '
            + '"max_pages": {{ var.value.get("max_pages", 1) | int }}}'
        )
    if etl_name == "openflights":
        return (
            '{"raw_dir": "s3a://'
            + S3_BUCKET
            + '/raw/openflights", '
            + '"bronze_dir": "s3a://'
            + S3_BUCKET
            + '/bronze/openflights"}'
        )
    return "{}"


# -----------------------------------------------------------------------------
# - Callbacks
# -----------------------------------------------------------------------------
def on_failure_callback(context: dict[str, Any]) -> None:
    """Callback function for task failures."""
    task_instance = context.get("task_instance")
    exception = context.get("exception")
    dag_obj = context.get("dag")
    dag_id = dag_obj.dag_id if dag_obj else "unknown"
    task_id = task_instance.task_id if task_instance else "unknown"
    logical_date = context.get("logical_date")

    logger.error(
        f"Task failed: dag_id={dag_id}, task_id={task_id}, "
        f"logical_date={logical_date}, exception={exception}"
    )


# -----------------------------------------------------------------------------
# - DAG
# -----------------------------------------------------------------------------
DEFAULT_ARGS = {
    "owner": OWNER,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
    "email_on_failure": False,
    "email_on_retry": False,
    "on_failure_callback": on_failure_callback,
}


@dag(
    DAG_NAME,
    start_date=datetime(2025, 12, 21),
    catchup=False,
    max_active_runs=1,
    schedule="0 0 * * *",
    default_args=DEFAULT_ARGS,
    tags=["spark", "minio", "aviationstack", "etl"],
)
def dag_() -> None:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    create_bucket = S3CreateBucketOperator(
        task_id="create_minio_bucket",
        bucket_name=S3_BUCKET,
        aws_conn_id=AWS_CONN_ID,
    )

    @task_group
    def extract_raw() -> None:
        @task(task_id="extract_api_to_json", retries=3, retry_delay=timedelta(minutes=2))
        def extract_api_task(**context: Any) -> list[str]:
            """Extract flights data from AviationStack API."""
            from include.api.extract_api import extract_flights

            execution_date = context["ds"]
            local_raw_path = Variable.get(
                "local_raw_path", default_var="/opt/airflow/data/raw"
            )
            max_pages = int(Variable.get("max_pages", default_var="1"))
            logger.info(f"Extracting flights for date: {execution_date}")

            try:
                files = extract_flights(
                    raw_dir=local_raw_path,
                    max_pages=max_pages,
                    execution_date=execution_date,
                )
                logger.info(f"Extracted {len(files)} flight files")
                return files
            except Exception as e:
                logger.error(f"Failed to extract flights: {e}")
                raise

        @task(task_id="extract_openflights_to_csv", retries=2, retry_delay=timedelta(minutes=1))
        def extract_openflights_task() -> list[str]:
            """Extract OpenFlights reference data."""
            from include.openflights.extract_openflights import extract_openflights

            local_raw_path = Variable.get(
                "local_raw_path", default_var="/opt/airflow/data/raw"
            )
            output_dir = f"{local_raw_path}/openflights/"
            logger.info(f"Extracting OpenFlights data to: {output_dir}")

            try:
                files = extract_openflights(raw_dir=output_dir)
                logger.info(f"Extracted {len(files)} OpenFlights files")
                return files
            except Exception as e:
                logger.error(f"Failed to extract OpenFlights data: {e}")
                raise

        extract_api_task() >> extract_openflights_task()

    # Upload only the current execution_date partition and openflights reference data
    upload_raw_flights = upload_to_s3(
        task_id="upload_raw_flights_to_minio",
        bucket=S3_BUCKET,
        local_path=f"{LOCAL_RAW_PATH}/insert_date={EXECUTION_DATE}",
        remote_prefix=f"raw/insert_date={EXECUTION_DATE}",
        aws_conn_id=AWS_CONN_ID,
    )

    upload_raw_openflights = upload_to_s3(
        task_id="upload_raw_openflights_to_minio",
        bucket=S3_BUCKET,
        local_path=f"{LOCAL_RAW_PATH}/openflights",
        remote_prefix="raw/openflights",
        aws_conn_id=AWS_CONN_ID,
    )

    # Sensor to verify raw data was uploaded before ETL
    verify_raw_flights = S3KeySensor(
        task_id="verify_raw_flights_uploaded",
        bucket_name=S3_BUCKET,
        bucket_key=f"raw/insert_date={EXECUTION_DATE}/*",
        wildcard_match=True,
        aws_conn_id=AWS_CONN_ID,
        poke_interval=30,
        timeout=300,
        mode="reschedule",
    )

    verify_raw_openflights = S3KeySensor(
        task_id="verify_raw_openflights_uploaded",
        bucket_name=S3_BUCKET,
        bucket_key="raw/openflights/*",
        wildcard_match=True,
        aws_conn_id=AWS_CONN_ID,
        poke_interval=30,
        timeout=300,
        mode="reschedule",
    )

    def run_etl(
        *,
        etl_name: str,
        etl_vars: str,
    ) -> BashOperator:
        """Create a BashOperator to run a Spark ETL job."""
        return BashOperator(
            task_id=f"etl_{etl_name}",
            execution_timeout=timedelta(minutes=45),
            bash_command=f"""\
set -euo pipefail
/opt/airflow/.venv/bin/spark-submit \\
  --master local[4] \\
  --driver-memory {SPARK_DRIVER_MEMORY} \\
  --conf "spark.hadoop.fs.s3a.endpoint=${{MINIO_ENDPOINT}}" \\
  --conf "spark.hadoop.fs.s3a.access.key=${{MINIO_ACCESS_KEY}}" \\
  --conf "spark.hadoop.fs.s3a.secret.key=${{MINIO_SECRET_KEY}}" \\
  --conf spark.hadoop.fs.s3a.path.style.access=true \\
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \\
  --jars /opt/airflow/jars/hadoop-aws-3.3.4.jar,/opt/airflow/jars/aws-java-sdk-bundle-1.12.262.jar \\
  --name {etl_name}-etl \\
  /opt/airflow/spark_jobs/main_cli.py {etl_name} '{etl_vars}'
""",
        )

    @task_group
    def etl_bronze() -> None:
        openflights_vars = get_etl_vars("openflights", EXECUTION_DATE)
        aviationstack_vars = get_etl_vars("aviationstack", EXECUTION_DATE)

        etl_openflights = run_etl(etl_name="openflights", etl_vars=openflights_vars)
        etl_aviationstack = run_etl(etl_name="aviationstack", etl_vars=aviationstack_vars)

        etl_openflights >> etl_aviationstack

    # Sensor to verify bronze data before dbt
    verify_bronze_data = S3KeySensor(
        task_id="verify_bronze_data",
        bucket_name=S3_BUCKET,
        bucket_key=f"bronze/insert_date={EXECUTION_DATE}/*",
        wildcard_match=True,
        aws_conn_id=AWS_CONN_ID,
        poke_interval=30,
        timeout=600,
        mode="reschedule",
    )

    dbt_vars = format_dbt_vars(
        {
            "execution_date": f"{EXECUTION_DATE}",
            "s3_bronze_path": f"s3://{S3_BUCKET}/bronze/insert_date=",
        }
    )

    # Stop Metabase before dbt to release DuckDB lock (analytics.duckdb)
    stop_metabase = BashOperator(
        task_id="stop_metabase",
        execution_timeout=timedelta(minutes=5),
        bash_command="curl -sSf --max-time 60 --unix-socket /var/run/docker.sock -X POST "
        '"http://localhost/v1.44/containers/metabase/stop?t=30" && sleep 5',
    )

    dbt_transform = BashOperator(
        task_id="dbt_transform",
        bash_command=f"""\
set -euo pipefail
export PATH="/opt/airflow/.venv/bin:$PATH"
cd /opt/airflow/dbt_transform
dbt deps
dbt run --vars {dbt_vars}
""",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"""\
set -euo pipefail
export PATH="/opt/airflow/.venv/bin:$PATH"
cd /opt/airflow/dbt_transform
dbt test --vars {dbt_vars}
""",
    )

    # Start Metabase after dbt run + test (runs even if dbt fails,
    # without unblocking downstream tasks on failure)
    start_metabase = BashOperator(
        task_id="start_metabase",
        execution_timeout=timedelta(minutes=5),
        bash_command="curl -sSf --max-time 60 --unix-socket /var/run/docker.sock -X POST "
        '"http://localhost/v1.44/containers/metabase/start"',
        trigger_rule="all_done",
    )

    (
        start
        >> create_bucket
        >> extract_raw()
        >> [upload_raw_flights, upload_raw_openflights]
    )
    upload_raw_flights >> verify_raw_flights
    upload_raw_openflights >> verify_raw_openflights
    (
        [verify_raw_flights, verify_raw_openflights]
        >> etl_bronze()
        >> verify_bronze_data
        >> stop_metabase
        >> dbt_transform
        >> dbt_test
        >> end
    )
    dbt_test >> start_metabase


dag_()
