from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
from datetime import timedelta
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'Diego',
    'start_date': days_ago(0),
    'email': ['dgsrz@outlook.com'],
    'email_on_failure': True,
    'email_on_retry': True,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


with DAG(
    'ETL_toll_data',
    default_args=default_args,
    description='Apache Airflow Final Assignment',
    schedule_interval=timedelta(days=1),
) as dag:

    unzip_data = BashOperator(
        task_id='unzip_data',
        bash_command='tar -xvzf /home/project/airflow/dags/finalassignment/tolldata.tgz -C /home/project/airflow/dags/finalassignment/staging'
    )

    extract_data_from_csv = BashOperator(
        task_id='extract_data_from_csv',
        bash_command="cut -d',' -f1-4 /home/project/airflow/dags/finalassignment/staging/vehicle-data.csv > /home/project/airflow/dags/finalassignment/staging/csv_data.csv"
    )

    extract_data_from_tsv = BashOperator(
        task_id='extract_data_from_tsv',
        bash_command="cut -f5-7 /home/project/airflow/dags/finalassignment/staging/tollplaza-data.tsv | tr '\\t' ',' | tr -d '\\r' > /home/project/airflow/dags/finalassignment/staging/tsv_data.csv"
                     
    )

    extract_data_from_fixed_width = BashOperator(
        task_id='extract_data_from_fixed_width',
        bash_command="awk '{print $10 \",\" $11}' /home/project/airflow/dags/finalassignment/staging/payment-data.txt > /home/project/airflow/dags/finalassignment/staging/fixed_width_data.csv"
    )


    consolidate_data = BashOperator(
        task_id='consolidate_data',
        bash_command='paste -d \',\' /home/project/airflow/dags/finalassignment/staging/csv_data.csv /home/project/airflow/dags/finalassignment/staging/tsv_data.csv /home/project/airflow/dags/finalassignment/staging/fixed_width_data.csv   > /home/project/airflow/dags/finalassignment/staging/extracted_data.csv'
    )



    transform_data = BashOperator(
        task_id='transform_data',
        bash_command="awk -F',' 'BEGIN {OFS=\",\"} { $4=toupper($4); print }' /home/project/airflow/dags/finalassignment/staging/extracted_data.csv > /home/project/airflow/dags/finalassignment/staging/transformed_data.csv"
    )



    #unzip_data >> extract_data_from_csv >> extract_data_from_tsv >> extract_data_from_fixed_width >> consolidate_data >> transform_data
    unzip_data >> [extract_data_from_csv, extract_data_from_tsv, extract_data_from_fixed_width] >> consolidate_data >> transform_data
 