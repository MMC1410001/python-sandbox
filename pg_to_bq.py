#Authered by ds team 

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from google.cloud import bigquery
import pandas as pd
import os

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.path.join('/opt/bitnami/airflow/data', 'acme-analytics-607f3e39b749.json')

# Define default arguments for the DAG
default_args = {
 'owner': 'airflow',
 'depends_on_past': False,
 'start_date': datetime(2023, 8, 3),
 'retries': 1,
 'retry_delay': timedelta(minutes=5),
}

# Define the DAG with the default arguments
dag = DAG(
 'pg_csv_bgq',
 default_args=default_args,
 description='Extract data from Postgres and load into BigQuery',
 schedule_interval='@daily'# Run the DAG daily
)

# Task 1: Extract data from Postgres and store in CSV format in memory

extract_query = "SELECT * FROM whatsapp_log"

extract_task = PostgresOperator(
task_id='extract_task',
sql=extract_query,
postgres_conn_id='postgres_default',
autocommit=True,
dag=dag,
)
 # sql_query = "SELECT * FROM whatsapp_log"
 # # Replace 'your_table' with your actual table name and 'postgres_connection' with the connection ID for Postgres
 # postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
 # df = postgres_hook.get_pandas_df(sql=sql_query)
 # print(df)
 # return df


def transform(**kwargs):
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='extract_task')
    df = pd.DataFrame(data)
    df = df.astype('str')
    print(df)
    # df.columns=df.columns.str.replace(' ',"_")
    # for i in df.columns:
        
    #     if df[i].dtypes == 'object':
    #         df[i] = df[i].astype('string')

    df.to_csv('/tmp/pg_csv_data.csv', index= False)
    ti.xcom_push(key='transformed_data_path', value='/tmp/pg_csv_data.csv')

transform_task = PythonOperator(
 task_id='transform_task',
 python_callable=transform,
 provide_context=True,
 dag=dag,
)

project_id = 'acme-analytics'
dataset_id = 'TestDB'
table_id = 'airflow_new_table'

csv_file_path = '/tmp/pg_csv_data.csv'
# function for etl process
def load_data_to_bigquery():
 client = bigquery.Client(project=project_id)

 with open(csv_file_path, 'rb') as source_file:
  dataset_ref = client.dataset(dataset_id)
  table_ref = dataset_ref.table(table_id)

  job_config = bigquery.LoadJobConfig(
   schema=None,
   skip_leading_rows=1,
   autodetect=True,
   write_disposition=bigquery.WriteDisposition.WRITE_APPEND
  )
  job = client.load_table_from_file(
   source_file,
   table_ref,
   job_config=job_config
  )

 job.result()

load_data_task = PythonOperator(
 task_id='load_data_task',
 python_callable=load_data_to_bigquery,
 dag=dag,
)

extract_task >> transform_task >> load_data_task