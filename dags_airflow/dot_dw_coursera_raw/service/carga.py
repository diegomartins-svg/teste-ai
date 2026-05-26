import requests
from datetime import datetime, timezone
from utils.BigqueryHandler import BigqueryHandler
from dot_dw_coursera_raw import urls, dataset_id, project_id
import json
import threading
from threading import Thread
import time
from typing import Optional


class CourseraCarga:
    def __init__(
            self,
            client: dict,
            table_name: str,
            program_id: Optional[str] = None,
            program_name: Optional[str] = None
    ):
        self.bq = BigqueryHandler()
        self.org_id = client['ordid']
        self.program_id = program_id
        self.program_name = program_name

        self.url = urls.get(table_name, '').replace('<<--org_id-->>', self.org_id)
        if table_name == 'invitations':
            self.url = self.url.replace('<<--program_id-->>', self.program_id)

        self.access_token = self._get_token(client['user'], client['password'], client['refresh_token'])
        self.client = client['client']
        self.table_name = table_name if program_id is None else f'{table_name}_{program_id}'
        self.all_contents = []

        self.columns = ['client', 'extract_date']
        if program_name is not None:
            self.columns.append('program_name')

        self.dataset_id = dataset_id
        self.project_id = project_id

    def start(self):
        self.join_all_contents()
        if self.all_contents == []:
            print(f"Nenhum dado encontrado para {self.table_name}")
            return
        self.save_table()

    def start_skills(self):
        self.get_skills_set()
        self.get_enrollments()

    def get_enrollments(self):
        self.enrollments = []
        self.enrollments_ids = []
        enrollments_metadatas = self.bq.run_queries(
            f"SELECT id, email, contentId, programId FROM `{self.project_id}.{self.dataset_id}.enrollments`"
        )
        enrollments_metadatas = [e for e in enrollments_metadatas]
        for enrollment_metadata in enrollments_metadatas:
            self.enrollments.append({
                'id': json.loads(enrollment_metadata[0]),
                'email': json.loads(enrollment_metadata[1]),
                'contentId': json.loads(enrollment_metadata[2]),
                'programId': json.loads(enrollment_metadata[3])
            })

    def get_skills_set(self):
        content = self._get_contents(0, 1)
        extra_metadatas = self.bq.run_queries(
            f"SELECT extraMetadata FROM `{self.project_id}.{self.dataset_id}.contents`"
        )
        self.skills = []
        skills_ids = []
        for extra_metadata in extra_metadatas:
            definitions = json.loads(extra_metadata[0]).get('definition', None)
            skills_definitions = None
            if definitions is not None:
                skills_definitions = definitions.get('skills', None)

            if skills_definitions is not None:
                for s in skills_definitions:
                    if s['id'] not in skills_ids:
                        skills_ids.append(s['id'])
                        self.skills.append(s)

    def join_all_contents(self):
        print(f"Iniciando a carga de {self.table_name} para o cliente {self.client}")
        today = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
        first = self._get_contents(0, 1)
        total = first['paging']['total']
        if total == 0:
            self.all_contents = []
            return

        limit = 1000
        lock = threading.Lock()
        threads = []
        all_items = []

        def worker(start_offset):
            page = self._get_contents(start_offset, limit)
            items = page.get('elements', [])
            with lock:
                all_items.extend(items)

        for offset in range(0, total, limit):
            t = Thread(target=worker, args=(offset,))
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

        print(f"Total de {self.table_name}: {len(all_items)}")
        for item in all_items:
            new_line = {}
            for col, val in item.items():
                if col not in self.columns:
                    self.columns.append(col)
                new_line[col] = json.dumps(val, ensure_ascii=False)

            new_line['client'] = json.dumps(self.client, ensure_ascii=False)
            new_line['extract_date'] = json.dumps(today, ensure_ascii=False)
            if self.table_name == 'invitations':
                new_line['program_name'] = json.dumps(self.program_name, ensure_ascii=False)
            self.all_contents.append(new_line)

    def _get_contents(self, start, limit):
        headers = {"Authorization": f"Bearer {self.access_token}"}
        params = {
            "start": start,
            "limit": limit
        }
        if self.table_name == 'enrollments':
            params.update({
                "includeS12": "true",
                "includeDeletedMembers": "true",
                "includeExpiredContracts": "true"
            })
        elif 'memberships' in self.table_name:
            self.url = self.url.replace('<<--program_id-->>', self.program_id)
        elif self.table_name == 'programs':
            params.update({
                "excludeContent": "true",
            })

        resp = requests.get(
            self.url,
            headers=headers,
            params=params
        )

        if resp.status_code != 200:
            print(f"Erro na requisição: {resp.status_code}")
            raise Exception(f"Erro na requisição: {resp.status_code}")

        return resp.json()

    def save_table(self):
        print(f"Salvando os {self.table_name} para o cliente {self.client}")

        table = f'{self.table_name}_{self.client}_aux'
        query_exist_aux = f"DROP TABLE IF EXISTS `{self.project_id}.{self.dataset_id}.{table}`;"
        self.bq.run_queries(query_exist_aux)

        print("Criando tabela auxiliar")

        self.bq.create_table_bq(
            project_id=self.project_id,
            dataset_id=self.dataset_id,
            table_id=f'{self.table_name}_{self.client}_aux',
            schema=[(col, 'STRING', 'NULLABLE') for col in self.columns]
        )
        time.sleep(5)

        batch_size = 100
        total_rows = len(self.all_contents)
        print(f"Inserindo dados na tabela auxiliar {self.table_name}")
        print(f"Progresso da tabela {self.table_name}: 0/{total_rows}")
        for i in range(0, total_rows, batch_size):
            batch = self.all_contents[i:i + batch_size]

            self.bq.insert_many_data_to_bq(
                table_name=f'{self.project_id}.{self.dataset_id}.{self.table_name}_{self.client}_aux',
                values=batch
            )
            print(f"Progresso da tabela {self.table_name}: {min(i + batch_size, total_rows)}/{total_rows}")

    def _get_token(self, client_id: str, client_secret: str, refresh_token: str):
        url = "https://accounts.coursera.org/oauth2/v1/token"
        payload = (
            f'redirect_uri=http%3A%2F%2Flocalhost%3A9876%2Fcallback&'
            f'client_id={client_id}&client_secret={client_secret}&'
            f'access_type=offline&'
            f'Content-Type=application%2Fx-www-form-urlencoded&'
            f'grant_type=refresh_token&'
            f'refresh_token={refresh_token}'
        )

        headers = {
            'Content-Type': 'application/x-www-form-urlencoded',
            'Cookie': 'CSRF3-Token=1699301140.9iQsBdiFX07SE0d5; __204u=1731749059-1698437140334'
        }

        response = requests.post(url, headers=headers, data=payload)
        response = response.json()
        return response["access_token"]


