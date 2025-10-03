FROM apache/airflow:3.0.1

# Switch to airflow user
USER airflow

# Copy requirements.txt
COPY ./requirements.txt /requirements.txt

COPY ./dags/ /opt/airflow/dags/

# Install dependencies
RUN pip install --no-cache-dir -r /requirements.txt
