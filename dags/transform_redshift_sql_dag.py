from datetime import timedelta
from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

DEFAULT_ARGS = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="redshift_transformations",
    default_args=DEFAULT_ARGS,
    description="Run SQL transforms in Redshift (analytics)",
    schedule_interval="@daily",
    start_date=days_ago(2),
    catchup=False,
    tags=["transform", "redshift"],
) as dag:

    def run_transform(**kwargs):
        hook = PostgresHook(postgres_conn_id="redshift_default")
        # Example: create aggregated table
        sql = """
        CREATE TABLE IF NOT EXISTS analytics.daily_sales AS
        SELECT order_date, SUM(amount) AS total_amount, COUNT(*) AS total_orders
        FROM analytics.fact_orders
        GROUP BY order_date;
        """
        hook.run(sql)

    transform = PythonOperator(
        task_id="run_transform_sql",
        python_callable=run_transform,
    )

    transform
