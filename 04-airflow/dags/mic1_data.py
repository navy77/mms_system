from airflow import DAG
from airflow.operators.python import PythonOperator,BranchPythonOperator
from datetime import datetime,timedelta
from airflow.models import Variable
from airflow.utils.dates import days_ago
from airflow.operators.empty import EmptyOperator
from scripts.utils import AirflowLogic,AlertMsg
schedule_var ="* * * * *"
project_id ="mic1"
data_type = "data"
dag_id = f"{project_id}-{data_type}"

def call_alert(context):
    alert = AlertMsg()
    alert.alert_discord(context=context)

def call_project_params():
    project_params = AirflowLogic(data_type=data_type,project_id=project_id)
    project_params.project_params()

def call_kafka_params():
    kafka_data = AirflowLogic(data_type=data_type,project_id=project_id)
    kafka_data.kafka_params()

def call_kafka_consume():
    kafka_consume = AirflowLogic(data_type=data_type,project_id=project_id)
    kafka_consume.kafka_consume_data()

def call_calculate_no():
    cal_no = AirflowLogic(data_type=data_type,project_id=project_id)
    next_task = cal_no.calculate_method()
    return next_task

def call_calculate_1():
    cal_1 = AirflowLogic(data_type=data_type,project_id=project_id)
    cal_1 = cal_1.calculate_1()

def call_calculate_2():
    cal_2 = AirflowLogic(data_type=data_type,project_id=project_id)
    cal_2 = cal_2.calculate_2()

def call_calculate_3():
    cal_3 = AirflowLogic(data_type=data_type,project_id=project_id)
    cal_3 = cal_3.calculate_3()

def call_calculate_status():
    cal_status = AirflowLogic(data_type=data_type,project_id=project_id)
    cal_status = cal_status.calculate_status()

def call_calculate_alarm():
    cal_alarm = AirflowLogic(data_type=data_type,project_id=project_id)
    cal_alarm = cal_alarm.calculate_alarm()

def call_record_database():
    record_db = AirflowLogic(data_type=data_type,project_id=project_id)
    record_db = record_db.record_database()

def call_update_kafka_offset():
    update_offset = AirflowLogic(data_type=data_type,project_id=project_id)
    update_offset = update_offset.update_kafka_offset()

def call_delete_parquet():
    del_pq = AirflowLogic(data_type=data_type,project_id=project_id)
    del_pq = del_pq.delete_parquet()



default_args = {
    'owner': 'mic/iot_team',
    'depends_on_past': False, # f=not run task until pass
    'retries':2,
    'retry_delay':timedelta(minutes=0.05),
    'email_on_failure': True,
    'email_on_success': False,
    'email_on_retry': False,
    'on_failure_callback':call_alert
}

with DAG(
    default_args=default_args,
    dag_id=dag_id,
    description='transfer data from kafka to database',
    schedule_interval= schedule_var,
    start_date = days_ago(1),
    catchup = False

) as dag:
    #Task : get project params
    project_params = PythonOperator(
        task_id='project_params',
        python_callable = call_project_params,
        op_kwargs={
            'project_id': project_id,
            'data_type': data_type
        }
    )

    # Task : get_kafka_params
    kafka_params= PythonOperator(
        task_id='kafka_params',
        python_callable = call_kafka_params,
        op_kwargs={
            'project_id': project_id,
            'data_type': data_type
        }
    )

    # Task : get_kafka_data
    kafka_consume = PythonOperator(
        task_id='kafka_consume',
        python_callable = call_kafka_consume,
        op_kwargs={
            'project_id': project_id,
            'data_type': data_type
        }
    )

    # Task : 
    select_calculate_no = BranchPythonOperator(
        task_id='select_calculate_no',
        python_callable = call_calculate_no,
        op_kwargs={
            'project_id': project_id,
            'data_type': data_type
        },
        provide_context=True
    )

    calculate_1 = PythonOperator(
        task_id="calculate_1",
        python_callable = call_calculate_1,
        op_kwargs={
            'project_id': project_id,
            'data_type': data_type
        }
    )

    calculate_2 = PythonOperator(
        task_id="calculate_2",
        python_callable = call_calculate_2,
        op_kwargs={
            'project_id': project_id,
            'data_type': data_type
        }
    )

    record_database = PythonOperator(
        task_id="record_database",
        python_callable = call_record_database,
        trigger_rule = "one_success",
        op_kwargs={
            'project_id': project_id,
            'data_type': data_type
        }
    )

    calculate_3 = EmptyOperator(
        task_id="calculate_3",
    )

    update_kafka_offset = PythonOperator(
        task_id="update_kafka_offset",
        python_callable = call_update_kafka_offset,
        op_kwargs={
            'project_id': project_id,
            'data_type': data_type
        }
    )

    delete_parquet = PythonOperator(
        task_id="delete_parquet",
        python_callable = call_delete_parquet,
        op_kwargs={
            'project_id': project_id,
            'data_type': data_type
        }
    )
    delay_airflow = PythonOperator(
        task_id="delay_airflow",
        python_callable = delay,
        op_kwargs={
            'sec': 5
        }
    )
    # dag flow
    project_params >> kafka_params  >> kafka_consume >> select_calculate_no >> [calculate_1,calculate_2,calculate_3]
    
    calculate_1 >> record_database >> update_kafka_offset >> delete_parquet
    calculate_2 >> record_database >> update_kafka_offset >> delete_parquet
    calculate_3 >> record_database >> update_kafka_offset >> delete_parquet
    