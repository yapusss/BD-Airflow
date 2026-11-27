FROM apache/airflow:3.3.2
ARG PYTHON_VERSION=3.13
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==3.3.2" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-${PYTHON_VERSION}.txt" \
    -r /requirements.txt
