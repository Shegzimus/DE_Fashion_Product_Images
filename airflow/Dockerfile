FROM apache/airflow:3.4.1-python3.14

ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.14

COPY --chown=airflow:0 pyproject.toml uv.lock README.md /opt/fashion/
COPY --chown=airflow:0 src /opt/fashion/src

# The constraints file keeps Airflow's own pins intact while the package is installed beside it.
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "/opt/fashion[kaggle,gcp]" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
