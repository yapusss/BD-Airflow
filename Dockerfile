FROM apache/airflow:3.3.2
ARG PYTHON_VERSION=3.13
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==3.3.2" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-${PYTHON_VERSION}.txt" \
    -r /requirements.txt
# Local NLP model runtime. CPU-only torch keeps the image ~1 GB smaller than the
# default CUDA build; the VPS has no GPU.
COPY requirements-nlp.txt /requirements-nlp.txt
RUN pip install --no-cache-dir "torch==2.14.1" --index-url https://download.pytorch.org/whl/cpu \
 && pip install --no-cache-dir -r /requirements-nlp.txt
