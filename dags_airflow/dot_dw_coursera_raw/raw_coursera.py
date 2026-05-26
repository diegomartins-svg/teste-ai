from dot_dw_coursera_raw.files import functions as fnc
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta, timezone
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule
from utils.Functions import task_fail_slack_alert


clientes = ['CAIXA','SECTIDES']

def grava_programas():


    for cliente in clientes:
        # Recupera o JSON inteiro
        dados = Variable.get(f"authorization_coursera_{cliente.lower()}", deserialize_json=True)

        # Cria variáveis separadas
        orgid = dados["ordid"]
        password = dados["password"]
        refresh_token = dados["refresh_token"]
        user = dados["user"]
        token = fnc.get_coursera_token(user, password,refresh_token)

        resultado = fnc.get_programs(token, orgid, cliente)

        print(f'Gravando no S3 para o cliente {cliente}!')
        fnc.save_df_to_s3_jsonl(resultado, 'airbyte-data-lake-transient', 'coursera_up', 'programs')

def grava_membros():

    for cliente in clientes:
        # Recupera o JSON inteiro
        dados = Variable.get(f"authorization_coursera_{cliente.lower()}", deserialize_json=True)

        # Cria variáveis separadas
        orgid = dados["ordid"]
        password = dados["password"]
        refresh_token = dados["refresh_token"]
        user = dados["user"]
        token = fnc.get_coursera_token(user, password, refresh_token)

        resultado = fnc.get_programs(token, orgid, cliente)
        programs = set(list(resultado['id']))
        resultados_mb = fnc.get_memberships(token, orgid, cliente, programs)

        print(f'Gravando no S3 para o cliente {cliente}')
        fnc.save_df_to_s3_jsonl(resultados_mb, 'airbyte-data-lake-transient', 'coursera_up', 'memberships')

def grava_convites():


    for cliente in clientes:
        # Recupera o JSON inteiro
        dados = Variable.get(f"authorization_coursera_{cliente.lower()}", deserialize_json=True)

        # Cria variáveis separadas
        orgid = dados["ordid"]
        password = dados["password"]
        refresh_token = dados["refresh_token"]
        user = dados["user"]
        token = fnc.get_coursera_token(user, password, refresh_token)

        resultado = fnc.get_programs(token, orgid, cliente)
        programs = set(list(resultado['id']))
        resultados_inv = fnc.get_invitations(token, orgid, cliente, programs)

        print(f'Gravando no S3 para o cliente {cliente}')
        fnc.save_df_to_s3_jsonl(resultados_inv, 'airbyte-data-lake-transient', 'coursera_up', 'invitations')

def grava_conteudos():

    for cliente in clientes:
        # Recupera o JSON inteiro
        dados = Variable.get(f"authorization_coursera_{cliente.lower()}", deserialize_json=True)

        # Cria variáveis separadas
        orgid = dados["ordid"]
        password = dados["password"]
        refresh_token = dados["refresh_token"]
        user = dados["user"]
        token = fnc.get_coursera_token(user, password, refresh_token)
        #resultado = fnc.get_programs(token, orgid, cliente)
        #programs = set(list(resultado['id']))
        fnc.get_contents(token, orgid, cliente)

        #print(f'Gravando no S3 para o cliente {cliente}')
        #fnc.save_df_to_s3_jsonl_optimized(resultados_cont, 'airbyte-data-lake-transient', 'coursera', 'contents')

def grava_matriculas():

    for cliente in clientes:
        # Recupera o JSON inteiro
        dados = Variable.get(f"authorization_coursera_{cliente.lower()}", deserialize_json=True)

        # Cria variáveis separadas
        orgid = dados["ordid"]
        password = dados["password"]
        refresh_token = dados["refresh_token"]
        user = dados["user"]
        token = fnc.get_coursera_token(user, password, refresh_token)

        resultados_enroll = fnc.get_enrollments(token, orgid, cliente)

        print(f'Gravando no S3 para o cliente {cliente}')
        fnc.save_df_to_s3_jsonl(resultados_enroll, 'airbyte-data-lake-transient', 'coursera_up', 'enrollments')



# Define argumentos padrão
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
    'on_failure_callback': task_fail_slack_alert,
}

# Define o DAG
with DAG(
    dag_id='raw_coursera_up',
    default_args=default_args,
    description='Extração de dados da API Coursera Caixa e Sectides',
    schedule_interval= '30 7 * * *',
    start_date=datetime(2026, 4, 1),
    catchup=False,
    tags=['coursera', 'clientes'],
) as dag:

    # Extraia programas cadastrados
    grava_programas = PythonOperator(
        task_id='grava_programas',
        python_callable=grava_programas,
    )

    # Extrai membros cadastrados
    grava_membros = PythonOperator(
        task_id='grava_membros',
        python_callable=grava_membros,
    )

    # Extrai convites enviados
    grava_convites = PythonOperator(
        task_id='grava_convites',
        python_callable=grava_convites,
    )

    # Extrai conteúdos cadastrados
    grava_conteudos = PythonOperator(
        task_id='grava_conteudos',
        python_callable=grava_conteudos,
        execution_timeout=timedelta(minutes=30)
    )

    # Extrai matrículas cadastradas
    grava_matriculas = PythonOperator(
        task_id='grava_matriculas',
        python_callable=grava_matriculas,
    )

    # Define a ordem de execução
    grava_programas >> grava_membros >> grava_convites >> grava_matriculas >> grava_conteudos