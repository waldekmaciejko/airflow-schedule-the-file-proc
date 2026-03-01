## How to run PythonOperator

    
    _extract_user():
        .
        .
        .
    
    @dag
    def user_processing():
    
        extract_user = PythonOperator(
                task_id = "extract_user",
                python_callable = _extract_user)

### Notes:
 exec commands write in scheduler


 # command from exec airflow-scheduler

/bin/bash
airflow tasks test user_processing create_table

## how to install new module from astronomer procedure:
    1. stworz requirements jesli nie ma i podaj moduly do zainstalowania
    2. stworz, jesli go nie ma Dockerfile, podaj wersje zgodna z ta podano w docker-compose.yaml

        FROM apache/airflow:3.0.0

        USER airflow
        COPY requirements.txt .
        RUN pip install --no-cache-dir -r requirements.txt

    3. uruchom docker-compose up
    4. zmien w docker-compose.yaml z 
        image: ${AIRFLOW_IMAGE_NAME:-apache/airflow:3.0.0}
        na
        build: .
    5. uruchom docker compose up -d --build


## ASSETS - it is a DAG with one task
    in exec console
    
    /bin/bash
    airflow assets lis
    airflow assets materialie --name

## To run flower - web ui for monitoring worker in celery mode
    docker-compose --profile flower up 



