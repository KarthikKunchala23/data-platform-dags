from datetime import timedelta
from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.providers.amazon.aws.transfers.s3_to_redshift import S3ToRedshiftOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

DEFAULT_ARGS = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="s3_to_redshift_copy",
    default_args=DEFAULT_ARGS,
    description="Load daily orders CSV from S3 into Redshift (COPY)",
    schedule_interval="@daily",
    start_date=days_ago(2),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "redshift"],
) as dag:

    # Ensure table exists
    def create_table_if_not_exists(**ctx):
        hook = PostgresHook(postgres_conn_id="redshift_default")
        create_sql = """
        CREATE TABLE IF NOT EXISTS analytics.fact_orders (
            order_id BIGINT,
            customer_id BIGINT,
            product_id BIGINT,
            order_date DATE,
            amount DECIMAL(10,2)
        );
        """
        hook.run(create_sql)

    create_table = PythonOperator(
        task_id="create_table_if_not_exists",
        python_callable=create_table_if_not_exists,
    )

    # COPY from S3 -> Redshift
    load_to_redshift = S3ToRedshiftOperator(
        task_id="load_s3_to_redshift",
        schema="analytics",
        table="fact_orders",
        s3_bucket="{{ var.value.s3_raw_bucket }}",     # store bucket name in Airflow variable `s3_raw_bucket`
        s3_key="orders/{{ ds }}/orders.csv",
        copy_options=["CSV", "IGNOREHEADER 1"],
        method="REPLACE",          # REPLACE = drop and create/truncate strategy in operator; ensure desired behavior
        aws_conn_id="aws_default",
        redshift_conn_id="redshift_default",
    )

    create_table >> load_to_redshift
