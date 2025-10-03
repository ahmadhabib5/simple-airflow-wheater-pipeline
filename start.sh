# Set environment
export AIRFLOW_UID=$(id -u)
export AIRFLOW_GID=0
export _PIP_ADDITIONAL_REQUIREMENTS=$(cat ../requirements.txt | tr '\n' ' ')

docker compose -f docker-compose.batch.yml up -d --build