from dot_dw_coursera_raw.service.carga import CourseraCarga
from dot_dw_coursera_raw.service.join_tables import JoinTables
from dot_dw_coursera_raw import get_credentials
import threading
from typing import List, Dict, Optional


def carga(clients: List[str], table_name: str = 'enrollments'):
    for client in clients:
        credential_client = get_credentials(client)
        credential_client['client'] = client
        if table_name in ('invitations', 'memberships'):
            coursera_programs = CourseraCarga(credential_client, 'programs')
            programs_list = coursera_programs._get_contents(0, 1000)["elements"]
            programs_ids = {
                program['id']: program['name'] for program in programs_list
            }

            threads = []
            for program_id, program_name in programs_ids.items():
                credential_client['program_id'] = program_id
                coursera = CourseraCarga(credential_client, table_name, program_id, program_name)
                thread = threading.Thread(target=coursera.start)
                threads.append(thread)
                thread.start()
            for thread in threads:
                thread.join()

        elif table_name == 'skills':
            coursera = CourseraCarga(credential_client, table_name)
            coursera.start_skills()
            
        else:
            coursera = CourseraCarga(credential_client, table_name)
            coursera.start()


def join_tables(table_name: str, clients: List[str]):
    join = JoinTables(table_name, clients)
    join.join_tables()
    