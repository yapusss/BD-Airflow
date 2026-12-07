from datetime import timedelta
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from script.main import (crawl_to_bronze,export_bronze_task,preprocess_to_silver,
                         analyze_to_gold,analyze_shadow_task,build_report_task,pipeline_health_task)
from script.notify import notify_failure
from script.sources import enabled_sources

JAKARTA_TZ = pendulum.timezone("Asia/Jakarta")
SOURCES = enabled_sources()   # from NEWS_SOURCES; resolved at DAG parse time

with DAG(
    dag_id="cnbc_indonesia_pipeline",
    description="Multi-source Indonesian news crawl, Bronze/Silver/Gold analysis and report",
    # Crawl at midnight, 06:00, noon, and 18:00 WIB; manual runs remain available.
    start_date=pendulum.datetime(2026,1,1,tz=JAKARTA_TZ),
    schedule="0 0,6,12,18 * * *",
    catchup=False,
    # Runs are 6h apart and max_active_runs=1, so a hung run must be reaped
    # well inside that window or it blocks the next schedule.
    dagrun_timeout=timedelta(hours=4),
    max_active_runs=1,tags=["news","multi-source","bronze-silver-gold"]+SOURCES,
    # on_failure_callback fires per task. script.notify holds the message until
    # the last attempt, so a blip that heals on retry stays quiet, and it
    # swallows its own errors so a dead notifier cannot fail a task.
    default_args={"retries":2,"retry_delay":timedelta(minutes=2),"retry_exponential_backoff":True,
                  "max_retry_delay":timedelta(minutes=10),"on_failure_callback":notify_failure},
) as dag:
    # One mapped task instance per source: an outlet that changes its layout or
    # blocks the crawler fails only its own instance, and can be retried alone.
    crawl=PythonOperator.partial(
        task_id="crawl_to_bronze",python_callable=crawl_to_bronze,
        # Discovery stops once MAX_ARTICLES new articles are found, so a healthy
        # source takes minutes. One retry, not two: 3 x 30min would overrun
        # dagrun_timeout and burn the window a retry storm cannot use anyway.
        execution_timeout=timedelta(minutes=30),retries=1,
    ).expand(op_kwargs=[{"source":key} for key in SOURCES])
    export=PythonOperator(task_id="export_bronze_json",python_callable=export_bronze_task,execution_timeout=timedelta(minutes=10))
    silver=PythonOperator(task_id="preprocess_to_silver",python_callable=preprocess_to_silver,execution_timeout=timedelta(minutes=20))
    gold=PythonOperator(task_id="analyze_to_gold",python_callable=analyze_to_gold,execution_timeout=timedelta(minutes=30))
    # Shadow mode: local NLP model next to production (AI_SHADOW_MODE=local_nlp).
    # A no-op in seconds when disabled; never raises, so it cannot block the
    # report. retries=0: a retry would only reload the models to redo the same work.
    shadow=PythonOperator(task_id="analyze_shadow",python_callable=analyze_shadow_task,
                          execution_timeout=timedelta(minutes=30),retries=0)
    report=PythonOperator(task_id="build_report",python_callable=build_report_task,execution_timeout=timedelta(minutes=10))
    health=PythonOperator(task_id="pipeline_health",python_callable=pipeline_health_task,
                          execution_timeout=timedelta(minutes=5),retries=0)
    crawl >> export >> silver >> gold >> shadow >> report >> health
