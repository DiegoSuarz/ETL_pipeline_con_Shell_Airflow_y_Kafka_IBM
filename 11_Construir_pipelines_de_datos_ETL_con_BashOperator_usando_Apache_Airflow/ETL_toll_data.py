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
    'ETL_toll_data_bash',
    default_args=default_args,
    description='Apache Airflow Final Assignment',
    schedule_interval=timedelta(days=1),
    #catchup=False
) as dag:

    unzip_data = BashOperator(
        task_id='unzip_data',
        bash_command='tar -xvzf /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/tolldata.tgz -C /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow'
    )

    extract_data_from_csv = BashOperator(
        task_id='extract_data_from_csv',
        bash_command= 'cut -d"," -f1-4 /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/vehicle-data.csv > /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/csv_data.csv'
    )

    extract_data_from_tsv = BashOperator(
        task_id='extract_data_from_tsv',
        bash_command="cut -f5-7 /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/tollplaza-data.tsv | tr '\\t' ',' | tr -d '\\r' > /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/tsv_data.csv"
    )    

    extract_data_from_fixed_width = BashOperator(
        task_id='extract_data_from_fixed_width',
        bash_command="awk '{print $10 \",\" $11}' /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/payment-data.txt > /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/fixed_width_data.csv"
    )

    consolidate_data = BashOperator(
        task_id='consolidate_data',
        bash_command='paste -d \',\' /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/csv_data.csv /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/tsv_data.csv /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/fixed_width_data.csv > /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/extracted_data.csv'
        
    )


    transform_data = BashOperator(
        task_id='transform_data',
        bash_command="awk -F',' 'BEGIN {OFS=\",\"} { $4 = toupper($4); print }' /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/extracted_data.csv > /mnt/c/Users/dg_su/Documents/Cursos/DATA_ENGINEER/ETL_y_canalizaciones_de_datos_con_Shell_Airflow_y_Kafka/code/11_Construir_pipelines_de_datos_ETL_con_BashOperator_usando_Apache_Airflow/transformed_data.csv"
    )

    #unzip_data >> extract_data_from_csv >> extract_data_from_tsv >> extract_data_from_fixed_width >> consolidate_data >> transform_data
    unzip_data >> [extract_data_from_csv, extract_data_from_tsv, extract_data_from_fixed_width] >> consolidate_data >> transform_data




