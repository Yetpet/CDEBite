FROM apache/airflow:3.3.2

USER root

# Copy project Python code and Airflow DAGs into the image
COPY ingestion /opt/airflow/ingestion
COPY processing /opt/airflow/processing
COPY transformations /opt/airflow/transformations
COPY orchestration/airflow/dags /opt/airflow/dags

# Ensure the Airflow user can access project files
RUN chown -R airflow:root \
    /opt/airflow/ingestion \
    /opt/airflow/processing \
    /opt/airflow/transformations \
    /opt/airflow/dags

USER airflow

COPY orchestration/airflow/requirements.txt /requirements.txt

RUN pip install --no-cache-dir \
    "apache-airflow==3.3.2" \
    -r /requirements.txt



# FROM apache/airflow:3.3.2

# COPY requirements.txt /requirements.txt

# RUN pip install --no-cache-dir \
#     "apache-airflow==3.3.2" \
#     -r /requirements.txt
