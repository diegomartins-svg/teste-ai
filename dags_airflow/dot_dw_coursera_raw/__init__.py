import os
import json

def get_credentials(client="caixa"):
    """
    Lê credenciais da Coursera do Airflow Variable.
    Aceita as chaves (case-sensitive) nas formas:
      - authorization_coursera_{client}_api
      - authorization_coursera_{client.lower()}_api
      - authorization_coursera_{client.upper()}_api

    Retorna um dict com, no mínimo:
      user, password, ordid, refresh_token, client
    """
    from airflow.models import Variable

    keys = [
        f'authorization_coursera_{client}_api',
        f'authorization_coursera_{client.lower()}_api',
        f'authorization_coursera_{client.upper()}_api',
    ]

    api_auth = None
    # 1) tenta ler como JSON já desserializado
    for k in keys:
        try:
            api_auth = Variable.get(k, deserialize_json=True)
            if isinstance(api_auth, dict):
                break
            else:
                # se por algum motivo veio string, tenta no fallback logo abaixo
                api_auth = None
        except KeyError:
            continue
        except Exception:
            # pode ser ValueError de JSON inválido; cai no fallback de leitura crua
            api_auth = None

    # 2) se não deu, tenta ler como string e fazer json.loads
    if api_auth is None:
        for k in keys:
            try:
                raw = Variable.get(k)
                api_auth = json.loads(raw)
                if isinstance(api_auth, dict):
                    break
                else:
                    api_auth = None
            except KeyError:
                continue
            except Exception:
                api_auth = None

    # 3) se ainda não achou, tenta variáveis de ambiente (opcional)
    if api_auth is None:
        api_auth = {
            "user": os.environ.get("AUTH_COURSERA_USER"),
            "password": os.environ.get("AUTH_COURSERA_PASSWORD"),
            "ordid": os.environ.get("AUTH_COURSERA_ORDID"),
            "refresh_token": os.environ.get("AUTH_COURSERA_REFRESH_TOKEN"),
            "client": client,
        }
        # precisa de todos (exceto client, que setamos abaixo)
        need = ("user", "password", "ordid", "refresh_token")
        if not all(api_auth.get(n) for n in need):
            raise KeyError(
                f"Não encontrei nenhuma Variable {keys} e variáveis de ambiente não estão completas."
            )

    # 4) garante que o campo 'client' exista (usa exatamente o que foi passado)
    api_auth.setdefault("client", client)

    return api_auth


tabelas = ['programs', 'contents', 'invitations', 'memberships', 'enrollments', 'skills']

urls = {
    'programs': "https://api.coursera.org/api/businesses.v1/<<--org_id-->>/programs",
    'contents': "https://api.coursera.org/api/businesses.v1/<<--org_id-->>/contents",
    'invitations': "https://api.coursera.org/api/businesses.v1/<<--org_id-->>/programs/<<--program_id-->>/invitations",
    'memberships': "https://api.coursera.org/api/businesses.v1/<<--org_id-->>/programs/<<--program_id-->>/memberships",
    'enrollments': "https://api.coursera.org/api/businesses.v1/<<--org_id-->>/enrollmentReports",
    'skills': "https://api.coursera.com/ent/api/rest/v1/enterprise/organizations/<<--org_id-->>/skillsetReport",
}

project_id = 'dot-dw'
dataset_id = 'raw_coursera_up'

enrollments_columns = [
    'id',
    'email',
    'overallProgress',
    'completedAt',
    'contentType',
    'collectionName',
    'externalId',
    'contentSlug',
    'isCompleted',
    'learnerProfileStandardFields',
    'contentId',
    'programSlug',
    'lastActivityAt',
    'deletedAt',
    'courseType',
    'contentCertificateUrl',
    'programName',
    'updatedAt',
    'grade',
    'partnerNames',
    'contractId',
    'contentName',
    'membershipState',
    'fullName',
    'contractName',
    'enrolledAt',
    'approxTotalCourseHrs',
    'programId',
]
