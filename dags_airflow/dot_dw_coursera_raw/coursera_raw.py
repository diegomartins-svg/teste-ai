from airflow import DAG
from datetime import datetime
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
try:
    from airflow.operators.trigger_dagrun import TriggerDagRunOperator
except ImportError:
    from airflow.operators.dagrun_operator import TriggerDagRunOperator
from utils import SlackIntegration
from dot_dw_coursera_raw.tasks import carga, join_tables

#27/10/25 14:15
tables_names = [
    'programs',
    'contents',
    'enrollments',
    'invitations',
    'memberships',
]

clients = ['caixa', 'sectides']

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 4, 17),
}

dag = DAG(
    'raw_coursera',
    schedule_interval='0 7 * * *',
    max_active_runs=1,
    concurrency=1,
    default_args=default_args,
    on_success_callback=SlackIntegration.on_success,
    on_failure_callback=SlackIntegration.on_failure,
    catchup=False,
)

# lista para coletar todos os join tasks
join_tasks = []

for table_name in tables_names:
    carga_task = PythonOperator(
        task_id=f'carga_{table_name}',
        python_callable=carga,
        op_kwargs={'clients': clients, 'table_name': table_name},
        dag=dag,
    )

    join_task = PythonOperator(
        task_id=f'join_{table_name}',
        python_callable=join_tables,
        op_kwargs={'table_name': table_name, 'clients': clients},
        dag=dag,
    )

    carga_task >> join_task
    join_tasks.append(join_task)

# Dummy no final para agregar todos os joins
end = EmptyOperator(
    task_id='all_joins_done',
    dag=dag,
)

join_tasks >> end