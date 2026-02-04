
#step 1 import modules
from airflow import DAG
from datetime import datetime,timedelta
from airflow.operators.empty import EmptyOperator

#Step 2 arguements

default_args = {
    'owner' : 'airflow',
    'depends_on_past' : False,
    'start_date' : datetime(2026,5,5),
    'retries': 0
}

#step 3 DAG

dag = DAG(dag_id="test_dag",default_args=default_args,schedule="@once")

#with DAG(dag_id="daily_file_based_etl",default_args=default_args,schedule="@once")as dag:
#step -4 task
start = EmptyOperator(task_id='start',dag=dag)
end = EmptyOperator(task_id='end',dag=dag)

#step 5 dependency

start >> end