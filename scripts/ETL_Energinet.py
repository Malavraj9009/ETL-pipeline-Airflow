from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
import psycopg2
import yaml

# -------------------------------
# Utility: Load DB Config
# -------------------------------
def load_db_config():
    with open('/usr/local/airflow/config/db_config.yaml', 'r') as f:
        config = yaml.safe_load(f)
    conn = BaseHook.get_connection("postgres_default")
    config['password'] = conn.password
    return config

# Step 1: Extract from API
def extract_data(**kwargs):
    end_date = datetime.utcnow().date()
    start_date = end_date - timedelta(days=7)

    url = "https://api.energidataservice.dk/dataset/ImbalancePrice"
    params = {
        "start": str(start_date),
        "end": str(end_date),
        "limit": 10000
    }
    response = requests.get(url, params=params)
    data = response.json()['records']

    df = pd.DataFrame(data)
    kwargs['ti'].xcom_push(key='raw_data', value=df.to_json())

# Step 2: Transform (Filter DK2)
def transform_data(**kwargs):
    ti = kwargs['ti']
    raw_json = ti.xcom_pull(task_ids='extract_task', key='raw_data')
    df = pd.read_json(raw_json)

    df_dk2 = df[df['PriceArea'] == 'DK2'].copy()
    df_dk2.rename(columns={'SpotPriceDKK': 'SpotPrice'}, inplace=True)

    ti.xcom_push(key='dk2_data', value=df_dk2.to_json())


# Step 3a: Ensure Table Exists
def create_table():
    db_conf = load_db_config()
    conn = psycopg2.connect(
        host=db_conf['host'],
        database=db_conf['database'],
        user=db_conf['user'],
        password=db_conf['password'],
        port=db_conf['port']
    )
    cur = conn.cursor()
    with open('/usr/local/airflow/sql/create_table.sql', 'r') as f:
        cur.execute(f.read())
    conn.commit()
    cur.close()
    conn.close()

# -------------------------------
# Step 3b: Load into Database
# -------------------------------
def load_data(**kwargs):
    ti = kwargs['ti']
    dk2_json = ti.xcom_pull(task_ids='transform_task', key='dk2_data')
    df_dk2 = pd.read_json(dk2_json)

    db_conf = load_db_config()
    conn = psycopg2.connect(
        host=db_conf['host'],
        database=db_conf['database'],
        user=db_conf['user'],
        password=db_conf['password'],
        port=db_conf['port']
    )
    cur = conn.cursor()

    for _, row in df_dk2.iterrows():
        cur.execute(
            """
            INSERT INTO imbalance_prices (hourutc, pricearea, spotprice)
            VALUES (%s, %s, %s)
            """,
            (row['HourUTC'], row['PriceArea'], row['SpotPrice'])
        )
    conn.commit()
    cur.close()
    conn.close()

# -------------------------------
# DAG Definition
# -------------------------------
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='imbalance_etl_pipeline',
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval='0 9 * * *',  # Run daily at 9AM UTC
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id='extract_task',
        python_callable=extract_data,
        provide_context=True
    )

    transform_task = PythonOperator(
        task_id='transform_task',
        python_callable=transform_data,
        provide_context=True
    )

    create_table_task = PythonOperator(
        task_id='create_table_task',
        python_callable=create_table
    )

    load_task = PythonOperator(
        task_id='load_task',
        python_callable=load_data,
        provide_context=True
    )

    extract_task >> transform_task >> create_table_task >> load_task
