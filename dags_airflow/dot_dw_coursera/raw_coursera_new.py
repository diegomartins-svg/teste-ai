# from io import StringIO
# import numpy as np
# import datetime as dt
# from datetime import timedelta
# from google.cloud import storage, bigquery
# from airflow import DAG
# from airflow.operators.python_operator import PythonOperator
# from google.cloud.exceptions import NotFound
# import requests
# import pandas as pd
# import json
# from airflow.models import Variable
# import time
# import csv
#
#
# # Obtendo dados de acesso da variável
# api_auth = Variable.get('authorization_dinamize_api')
# api_auth = json.loads(api_auth)
# user = api_auth['user']
# password = api_auth['password']
# clientCode = api_auth['clientCode']
#
# cliente = "caixa"
# client_id = "-C6g1Q1y_XbNx6zVHd6RNw"
# client_secret = "TLn2qL7oIJq7Mm0HeZrP-g"
# refresh_token = "0xpb-5wSkx7x9MZI5Lcf6zti1aG9a6qG37KxeZ551Us"
# org_id = "D-LQv3BJSzi_7yCkaEgvDg"
#
#
#
# # Nome das tabelas que serão criadas dinamicamente
# tabelas = ['programs','contents','invitations','memberships','enrollments','skills']
#
#
# default_args = {
#     'owner': 'airflow',
#     'start_date': dt.datetime(2023, 10, 2),
#     'retries': 1,
#     'retry_delay': dt.timedelta(minutes=5),
# }
#
# dag = DAG(
#     'dot_dw_coursera_new',
#     default_args=default_args,
#     description='Extract data from Coursera API',
#     concurrency=1,
#     schedule_interval='00 3 * * *',
#     catchup=False
# )
#
# def upload_df_to_gcs(df,bucket,filename):
#     df['data_arquivo'] = dt.date.today()
#     gcp_env_auth = Variable.get('authorization_gcp_dot_dw')
#     client = storage.Client.from_service_account_info(json.loads(gcp_env_auth))
#     bucket = client.bucket(bucket)
#     blob = bucket.blob(filename)
#     csv_buffer = StringIO()
#     df = df.replace('\xa0', ' ', regex=True)
#     df = df.replace('\r\n', ' ', regex=True).replace('\n', ' ', regex=True)
#     df.to_csv(csv_buffer, index=False, sep=',', quotechar='"', quoting=csv.QUOTE_MINIMAL, escapechar='\\')
#     #df.to_csv(csv_buffer, index=False,)
#     blob.upload_from_string(csv_buffer.getvalue(), content_type='text/csv')
#
#
# def table_refresh (table):
#     print("#### iniciando atualização da tabela no BigQuery...")
#     # Crie uma conexão com o BigQuery
#     try:
#         gcp_env_auth = Variable.get('authorization_gcp_dot_dw')
#         client = bigquery.Client.from_service_account_info(json.loads(gcp_env_auth))
#         print(f"##### Conectado ao BigQuery com sucesso. #####")
#     except:
#         print(f"##### Falha na conexão com o Big Query! #####")
#
#     # Defina o conjunto de dados e a tabela de destino
#     dataset_id = "raw_coursera"
#     table_id = f"dot-dw.raw_coursera.{table}"
#
#     date = dt.date.today()
#
#
#     # Verifica se a tabela existe
#     try:
#         client.get_table(table_id)  # Faz a requisição para buscar a tabela
#         print(f"##### A tabela {table_id} já existe #####")
#         table_exists = True
#     except NotFound:
#         table_exists = False
#         print(f"##### A tabela {table_id} não existe e vai ser criada #####")
#
#
#     # Crie um job de ETL
#     job_config = bigquery.LoadJobConfig(
#         source_format = bigquery.SourceFormat.CSV,
#         field_delimiter = ",",
#         skip_leading_rows = 1,
#         autodetect = True,
#         time_partitioning = bigquery.TimePartitioning(field="data_arquivo",expiration_ms=15552000000),
#
#     )
#
#     if table_exists:
#         uri = f"gs://coursera-dw/{table}/{table}_{date}.csv"
#         job_config.write_disposition = 'WRITE_APPEND'
#
#         # Exclui os registros da data para não haver duplicação
#         query = f"""  DELETE FROM `{table_id}`  WHERE data_arquivo = '{date}' """
#         query_job = client.query(query)  # Executa a query
#         query_job.result()  # Aguarda a conclusão da query
#
#     else:
#         uri = f"gs://coursera-dw/{table}/{table}_*.csv"
#         job_config.write_disposition = 'WRITE_TRUNCATE'
#
#     # Crie o job
#     job = client.load_table_from_uri(
#         uri,
#         table_id,
#         job_config=job_config,
#     )
#
#     #Limpar dados dos últimos 180 dias
#     # print(f"##### Iniciando processo de limpeza de dados acima de 180 dias da tabela")
#     # date_expired = date - timedelta(days=180)
#     # time.sleep(5)
#     # query = f"""  DELETE FROM `{table_id}`  WHERE data_arquivo <= '{date_expired}' """
#     # query_job = client.query(query)
#     # query_job.result()
#
#
#     # Aguarde o término do job
#     job.result()
#     print(f"#### tabela {table} atualizada com sucesso!")
#
#
# def get_token(client_id,client_secret,refresh_token):
#     url = "https://accounts.coursera.org/oauth2/v1/token"
#     payload = (f'redirect_uri=http%3A%2F%2Flocalhost%3A9876%2Fcallback&'
#                f'client_id={client_id}&client_secret={client_secret}&'
#                f'access_type=offline&'
#                f'Content-Type=application%2Fx-www-form-urlencoded&'
#                f'grant_type=refresh_token&'
#                f'refresh_token={refresh_token}')
#     headers = {
#         'Content-Type': 'application/x-www-form-urlencoded',
#         'Cookie': 'CSRF3-Token=1699301140.9iQsBdiFX07SE0d5; __204u=1731749059-1698437140334'
#     }
#     response = requests.request("POST", url, headers=headers, data=payload)
#     response = response.json()
#     return(response["access_token"])
#
#
#
# def get_programs(org_id,access_token):
#     url = f"https://api.coursera.org/api/businesses.v1/{org_id}/programs?start=0&limit=1000"
#     headers = {
#         "Authorization": f"Bearer {access_token}"
#     }
#     response = requests.request("GET", url, headers=headers)
#     response = response.json()
#     df = pd.DataFrame(response['elements'])
#
#     # Removendo colunas desnecessárias
#     df.drop(['contentIds'], axis=1, inplace=True)
#
#     return(df)
#
#
# def get_contents(org_id,access_token):
#     limit = 1000
#     start = 0
#     df = []
#     while True:
#         url = f"https://api.coursera.org/api/businesses.v1/{org_id}/contents"
#         headers = {"Authorization": f"Bearer {access_token}"}
#         response = requests.request("GET", url, headers=headers, params={"start": start, "limit": limit})
#
#         # Verificando se a requisição foi bem-sucedida
#         if response.status_code != 200:
#             print(f"Erro na requisição: {response.status_code}")
#             break
#         data = response.json()
#         total = data['paging']['total']
#         df_temp = pd.DataFrame(data['elements'])
#
#         # Função para extrair o valor "estimatedLearningTime" do dicionário
#         def extract_estimated_learning_time(metadata):
#             try:
#                 return metadata['definition']['estimatedLearningTime']
#             except (KeyError, TypeError):
#                 return None
#
#         # Função para extrair o valor "typeName" do dicionário
#         def extract_type_name(metadata):
#             try:
#                 return metadata[0]['name']
#             except (IndexError, KeyError, TypeError):
#                 return None
#
#         # Aplicando as funções para extrair os valores e criar as novas colunas
#         df_temp['estimatedLearningTime'] = df_temp['extraMetadata'].apply(extract_estimated_learning_time)
#         df_temp['estimatedLearningTime'].fillna(0, inplace=True)
#         df_temp['estimatedLearningTime'] = np.floor(df_temp['estimatedLearningTime'] / 3600).astype(int)
#         df_temp['name'] = df_temp['partners'].apply(extract_type_name)
#
#         # Removendo colunas desnecessárias
#         df_temp.drop(['subtitleLanguageCodes', 'partners', 'instructors', 'programs', 'extraMetadata'], axis=1, inplace=True)
#
#         df.append(df_temp)
#
#         start += limit
#         if start > total:
#             break
#
#     df_temp = pd.concat(df, ignore_index=True)
#     return(df_temp)
#
#
# def get_invitations(org_id,access_token):
#     df_temp_final =[]
#     df_programas = get_programs(org_id,access_token)
#     for programa_id in df_programas['id']:
#         limit = 1000
#         start = 0
#         df = []
#         while True:
#             url = f"https://api.coursera.org/api/businesses.v1/{org_id}/programs/{programa_id}/invitations"
#             headers = {
#                 "Authorization": f"Bearer {access_token}"
#             }
#             response = requests.request("GET", url, headers=headers, params={"start": start, "limit": limit})
#             # Verificando se a requisição foi bem-sucedida
#             if response.status_code != 200:
#                 print(f"Erro na requisição: {response.status_code}")
#                 break
#             data = response.json()
#             total = data['paging']['total']
#             df_temp = pd.DataFrame(data['elements'])
#             df.append(df_temp)
#             start += limit
#             if start > total:
#                 break
#         df_temp = pd.concat(df, ignore_index=True)
#         if len(df_temp)>0:
#             df_temp_final.append(df_temp)
#         print(programa_id)
#
#     df_final= pd.concat(df_temp_final, ignore_index=True)
#     df_final['createdAt'] = pd.to_datetime(df_final['createdAt'], unit='ms')
#     return (df_final)
#
#
# def get_memberships(org_id, access_token):
#     df_temp_final = []
#     df_programas = get_programs(org_id, access_token)
#     for programa_id in df_programas['id']:
#         limit = 1000
#         start = 0
#         df = []
#         while True:
#             url = f"https://api.coursera.org/api/businesses.v1/{org_id}/programs/{programa_id}/memberships"
#             headers = {
#                 "Authorization": f"Bearer {access_token}"
#             }
#             response = requests.request("GET", url, headers=headers, params={"start": start, "limit": limit})
#             # Verificando se a requisição foi bem-sucedida
#             if response.status_code != 200:
#                 print(f"Erro na requisição: {response.status_code}")
#                 break
#             data = response.json()
#             total = data['paging']['total']
#             df_temp = pd.DataFrame(data['elements'])
#             df.append(df_temp)
#             start += limit
#             if start > total:
#                 break
#         df_temp = pd.concat(df, ignore_index=True)
#         if len(df_temp) > 0:
#             df_temp_final.append(df_temp)
#         print(programa_id)
#
#     df_final = pd.concat(df_temp_final, ignore_index=True)
#     df_final['joinedAt'] = pd.to_datetime(df_final['joinedAt'], unit='ms')
#
#     return (df_final)
#
#
# def get_enrollments(org_id, access_token):
#     limit = 1000
#     start = 0
#     df = []
#     while True:
#         url = f"https://api.coursera.org/api/businesses.v1/{org_id}/enrollmentReports"
#         headers = {
#             "Authorization": f"Bearer {access_token}"
#         }
#         response = requests.request("GET", url, headers=headers,
#                                     params={"start": start, "limit": limit, "includeS12": "true"})
#
#         # Verificando se a requisição foi bem-sucedida
#         if response.status_code != 200:
#             print(f"Erro na requisição: {response.status_code}")
#             break
#
#         data = response.json()
#         total = data['paging']['total']
#         df_temp = pd.DataFrame(data['elements'])
#         df.append(df_temp)
#         start += limit
#         if start > total:
#             break
#
#     df_final = pd.concat(df, ignore_index=True)
#     df_final['completedAt'] = pd.to_datetime(df_final['completedAt'], unit='ms', errors="coerce")
#     df_final['lastActivityAt'] = pd.to_datetime(df_final['lastActivityAt'], unit='ms', errors="coerce")
#     df_final['enrolledAt'] = pd.to_datetime(df_final['enrolledAt'], unit='ms', errors="coerce")
#
#     print(df_final)
#     return (df_final)
#
#
# def list_content_skills(org_id, access_token):
#
#     # Função que lista todas as skills de um curso
#
#     limit = 1000
#     start = 0
#     df = pd.DataFrame(columns=['contentId', 'skillName', 'skillId'])
#
#     while True:
#
#         url = f"https://api.coursera.org/api/businesses.v1/{org_id}/contents"
#         headers = {
#             "Authorization": f"Bearer {access_token}"
#         }
#         response = requests.request("GET", url, headers=headers, params={"start": start, "limit": limit})
#
#         data = response.json()
#         total = data['paging']['total']
#
#
#
#         elements = data['elements']
#         for element in elements:
#             if "skills" in element['extraMetadata']['definition']:
#                 skills = element['extraMetadata']['definition']['skills']
#                 for skill in skills:
#                     nova_linha = pd.DataFrame([{'contentId': element['contentId'],
#                                                 'skillName': skill['skillName'],
#                                                 'skillId': skill['skillId']}])
#
#                     # Usa concat para adicionar a nova linha ao DataFrame existente
#                     df = pd.concat([df, nova_linha], ignore_index=True)
#
#         start += limit
#         if start > total:
#             break
#
#     df.info()
#     return(df)
#
#
# def get_skills(org_id, access_token):
#
#     # Obtem dataframe com skills dos cursos
#     df_skills = list_content_skills(org_id, access_token)
#
#     # Obtem dataframe com informações das matriculas
#     df_enrollments_ = get_enrollments(org_id,access_token)
#     columns = ['email', 'contentId','programId']
#     df_enrollments = df_enrollments_[columns]
#
#     # Limitador de testes
#     #df_enrollments = df_enrollments.head(100)
#     #df_skills = df_skills[df_skills['skillId'] == 'finance']
#
#
#     # Unindo os dois dataframes em apenas um
#     df_merged = df_enrollments.merge(df_skills, on='contentId')
#     df_merged.drop(['skillName'], axis=1, inplace=True)
#
#     # Função responsável por limitar em 10 a quantidade de skills em uma linha (restrição da API)
#     def limitar_skills_agrupadas(grupo, max_itens=10):
#
#         skills_concatenadas = []
#         temp_skills = []
#
#         for skill in grupo:
#             temp_skills.append(skill)
#             if len(temp_skills) == max_itens:
#                 skills_concatenadas.append(','.join(temp_skills))
#                 temp_skills = []
#
#         if temp_skills:
#             skills_concatenadas.append(','.join(temp_skills))
#
#         return pd.Series(skills_concatenadas)
#
#     # Agrupando e concatenando
#     df_merged = df_merged.groupby(['email', 'programId'])['skillId'].apply(lambda x: limitar_skills_agrupadas(x)).reset_index()
#
#
#     # Criar novo token
#     access_token = get_token(client_id, client_secret, refresh_token)
#     token_expiration_time = time.time() + 1800
#
#     # Consultando as skills para cada item da lista
#     df_final = pd.DataFrame(columns=['email', 'skillId', 'skillName', 'skillDescription', 'skillScore', 'skillProficiency'])
#     for index, row_aluno in df_merged.iterrows():
#
#         # Confere se precisa renovar o token
#         if time.time() > token_expiration_time - 300:  # Renova 5 minutos antes de expirar
#             access_token = get_token(client_id, client_secret, refresh_token)
#             token_expiration_time = time.time() + 1800
#
#
#         email = row_aluno['email']
#         programId = row_aluno['programId']
#         skillId = row_aluno['skillId']
#         url = f"https://api.coursera.org/api/rest/v1/enterprise/programs/{programId}/learner-skill-scores?email={email}&skillIds={skillId}"
#         headers = {
#             "Authorization": f"Bearer {access_token}"
#         }
#         response = requests.request("GET", url, headers=headers)
#         data = response.json()
#
#         print (index)
#
#         if "elements" in data:
#             elements = data['elements']
#             for element in elements:
#
#                 # Cria um DataFrame para a nova linha
#                 nova_linha = pd.DataFrame([{'email': email,
#                                             'skillId': element['skillId'],
#                                             'skillName': element['skillName'],
#                                             'skillDescription': element['skillDescription'],
#                                             'skillScore': element['skillScore'],
#                                             'skillProficiency': element['skillProficiency']}])
#
#                 # Usa concat para adicionar a nova linha ao DataFrame existente
#                 df_final = pd.concat([df_final, nova_linha], ignore_index=True)
#
#     return(df_final)
#
#
# def process_tabela(tabela):
#     access_token = get_token(client_id,client_secret,refresh_token)
#     print(f"#### iniciando carga de {tabela}...")
#     nome_funcao = f'get_{tabela}'
#     funcao = globals().get(nome_funcao)
#     df= funcao(org_id,access_token)
#     print(f"#### Dataframe extraído com sucesso...")
#     df.info()
#     filename = f'{tabela}/{tabela}_{dt.date.today()}.csv'
#     bucket = 'coursera-dw'
#     print(f"#### Iniciando Upload para o GCS...")
#     upload_df_to_gcs(df, bucket, filename)
#     print(f"#### Atualizando Tabela no BigQuery...")
#     table_refresh(tabela)
#
#
#
# for tabela in tabelas:
#     task_id = f'process_{tabela}'
#     process_task = PythonOperator(
#         task_id=task_id,
#         python_callable=process_tabela,
#         op_kwargs={'tabela': tabela},
#         dag=dag
# )
#
#
