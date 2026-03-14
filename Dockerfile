FROM apache/airflow:2.8.1-python3.11

USER root
RUN apt-get update && apt-get install -y \
    openjdk-11-jdk \
    && rm -rf /var/lib/apt/lists/*

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

COPY airflow_dags/ ${AIRFLOW_HOME}/dags/
COPY glue_jobs/ /opt/glue_jobs/
COPY sql/ /opt/sql/
