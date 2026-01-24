from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
import psycopg2

# Extracting from API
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
    # Push dataframe to XCom
    kwargs['ti'].xcom_push(key='raw_data', value=df.to_json())

#Transformation[Filtering and renaming]
def transform_data(**kwargs):
    ti = kwargs['ti']
    raw_json = ti.xcom_pull(task_ids='extract_task', key='raw_data')
    df = pd.read_json(raw_json)

    # Filter DK2 region
    df_dk2 = df[df['PriceArea'] == 'DK2'].copy()
    df_dk2.rename(columns={'SpotPriceDKK': 'SpotPrice'}, inplace=True)

    # Push transformed data back to XCom
    ti.xcom_push(key='dk2_data', value=df_dk2.to_json())

#load to database
def load_data(**kwargs):
    ti = kwargs['ti']
    dk2_json = ti.xcom_pull(task_ids='transform_task', key='dk2_data')
    df_dk2 = pd.read_json(dk2_json)

    conn = psycopg2.connect(
        host="localhost",
        database="energydb",
        user="airflow",
        password="airflow"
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
    'retries': 2,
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

    load_task = PythonOperator(
        task_id='load_task',
        python_callable=load_data,
        provide_context=True
    )
  
    extract_task >> transform_task >> load_task
