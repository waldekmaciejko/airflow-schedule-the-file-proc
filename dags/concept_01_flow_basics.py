from airflow.sdk import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk.bases.sensor import PokeReturnValue
from airflow.providers.postgres.hooks.postgres import PostgresHook

import io

from datetime import datetime

#
@dag
def user_processing():
    
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="postgres",
        sql=""" 
            CREATE TABLE IF NOT EXISTS users (
                id INT PRIMARY KEY,
                firstname VARCHAR(255),
                lastname VARCHAR(255),
                email VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
    )
    
    @task.sensor(poke_interval=30, timeout=300, mode="poke")
    def is_api_available() -> PokeReturnValue:
        import requests
        response = requests.get("https://raw.githubusercontent.com/marclamberti/datasets/refs/heads/main/fakeuser.json") 
        
        condition = response.status_code == 200
        fake_user = response.json() if condition else None

        return PokeReturnValue(is_done=condition, xcom_value=fake_user)   

    @task 
    def extract_user(fake_user): 
        return {
            "id": fake_user["id"],
            "firstname": fake_user["personalInfo"]["firstName"],
            "lastname": fake_user["personalInfo"]["lastName"],
            "email": fake_user["personalInfo"]["email"],
        }   
    
    @task
    def process_user(user_info):
        import csv
        from datetime import datetime
        
        # user_info = {
        #     "id": "123",
        #     "firstname": "John",
        #     "lastname": "Doe",
        #     "email": "john.doe@example.com",
        # }
        user_info["created_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with open("/tmp/user_info.csv", "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=user_info.keys())
            writer.writeheader()
            writer.writerow(user_info)
            
    @task
    def store_user():
        hook = PostgresHook(postgres_conn_id="postgres")

        # 1. Tworzymy tabelę tymczasową o identycznej strukturze
        # 2. Kopiujemy dane z CSV do tabeli tymczasowej
        # 3. Przenosimy dane do tabeli 'users', rozwiązując konflikty ID
        sql_commands = [
            "CREATE TEMP TABLE temp_users (LIKE users INCLUDING ALL);",
            "COPY temp_users FROM STDIN WITH CSV HEADER;", # To zostanie wykonane przez copy_expert
            """
            INSERT INTO users (id, firstname, lastname, email, created_at) 
            SELECT id, firstname, lastname, email, created_at FROM temp_users
            ON CONFLICT (id) DO UPDATE SET
                firstname = EXCLUDED.firstname,
                lastname = EXCLUDED.lastname,
                email = EXCLUDED.email,
                created_at = EXCLUDED.created_at;

            """,
            "DROP TABLE temp_users;"
        ]

        # Wykorzystujemy copy_expert do załadowania pliku do tabeli tymczasowej
        # Używamy context managera dla bezpieczeństwa połączenia
        with hook.get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(sql_commands[0])
                with open('/tmp/user_info.csv', 'r') as f:
                    cur.copy_expert(sql_commands[1], f)
                cur.execute(sql_commands[2])
                conn.commit()


    process_user(extract_user(create_table >> is_api_available())) >> store_user()


# Generowanie instancji DAG
user_processing()



