from __future__ import annotations
import requests
import pandas as pd
from typing import Optional
import json
import boto3
from airflow.models import Variable
from datetime import datetime, timedelta, timezone
from io import StringIO, BytesIO
import io
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
import orjson
from tqdm import tqdm
import pyarrow as pa
import pyarrow.parquet as pq
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

logger = logging.getLogger(__name__)

s3 = boto3.client(
    "s3",
    aws_access_key_id= Variable.get('aws_access_key_id'),
    aws_secret_access_key= Variable.get('aws_secret_access_key'),
    region_name="us-east-1"
)

# ─────────────────────────────────────────
# Camada de comunicação com a API
# ─────────────────────────────────────────

def get_coursera_token(app_key: str, app_secret: str) -> Optional[dict]:
    """
    Função para gerar o token de autenticação
    """

    url = "https://api.coursera.com/oauth2/client_credentials/token"
    try:
        response = requests.post(
            url,
            data={"grant_type": "client_credentials"},
            auth=(app_key, app_secret)
        )
        response.raise_for_status()
        return response.json()
    except requests.exceptions.HTTPError as http_err:
        print(f"Erro HTTP ao requisitar o token: {http_err} | Detalhes: {response.text}")
    except Exception as err:
        print(f"Ocorreu um erro inesperado: {err}")
    return None


def _fetch_all_pages(url_base: str, headers: dict, params: Optional[dict] = None) -> list:
    """
    Função auxiliar genérica que percorre todas as páginas de um endpoint
    e retorna a lista completa de elementos.
    """
    all_elements = []
    next_index = "0"
    base_params = params or {}

    while next_index:
        response = requests.get(
            url_base,
            headers=headers,
            params={**base_params, "start": next_index, "limit": 1000}
        )
        response.raise_for_status()
        data = response.json()

        elements = data.get("elements", [])
        all_elements.extend(elements)

        paging = data.get("paging", {})
        next_index = paging.get("next")

        print(f"Progresso: {len(all_elements)} de {paging.get('total')} carregados...")

    return all_elements


def _build_headers(token: str) -> dict:
    return {"Authorization": f"Bearer {token}", "Accept": "application/json"}


# ─────────────────────────────────────────
# Funções de extração
# ─────────────────────────────────────────

def get_programs(token: str, org_id: str, client: str) -> pd.DataFrame:
    """
    Função para extrair os programas cadastrados na Coursera
    """
    print(f"Executando tarefa para o cliente {client}!")
    try:
        url = f"https://api.coursera.com/ent/api/businesses.v1/{org_id}/programs"
        elements = _fetch_all_pages(url, _build_headers(token))

        for item in elements:
            item.setdefault("contentIds", [])

        df = pd.json_normalize(
            elements,
            record_path="contentIds",
            meta=["id", "name", "tagline", "url"],
            errors="ignore"
        )
        df["client"] = client

        ordered_cols = ["client", "id", "name", "tagline", "url", "contentId", "contentType"]
        df = df[[col for col in ordered_cols if col in df.columns]]

        print(f"Concluído! Total de programas coletados: {len(df)}")
        return df
    except Exception as err:
        raise ValueError(f"Erro inesperado ao extrair programas: {err}")


def _get_per_program(
    token: str, org_id: str, client: str, programs: list,
    endpoint: str, label: str,
    timestamp_cols: Optional[list] = None
) -> pd.DataFrame:
    """
    Função auxiliar genérica para endpoints que iteram por programa
    (memberships, invitations, etc.).
    """
    print(f"Executando tarefa para o cliente {client}")
    frames = []
    headers = _build_headers(token)

    for program in programs:
        print(f"Requisitando {label} para o programa: {program}")
        url = f"https://api.coursera.com/ent/api/businesses.v1/{org_id}/programs/{program}/{endpoint}"
        elements = _fetch_all_pages(url, headers)

        if not elements:
            continue

        df = pd.DataFrame(elements)
        for col in (timestamp_cols or []):
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], unit="ms")

        frames.append(df)
        print(f"Concluído para {program}! Total: {len(elements)} itens.")

    if not frames:
        return pd.DataFrame()

    df_final = pd.concat(frames, ignore_index=True)
    df_final["client"] = client
    return df_final


def get_memberships(token: str, org_id: str, client: str, programs: list) -> pd.DataFrame:
    """
    Função extrair os membros cadastrados na Coursera
    """

    return _get_per_program(
        token, org_id, client, programs,
        endpoint="memberships", label="memberships",
        timestamp_cols=["joinedAt"]
    )


def get_invitations(token: str, org_id: str, client: str, programs: list) -> pd.DataFrame:
    """
    Função para extrair os convites enviados
    """

    return _get_per_program(
        token, org_id, client, programs,
        endpoint="invitations", label="invitations",
        timestamp_cols=["joinedAt"]
    )


def get_contents(token: str, org_id: str, client: str) -> pd.DataFrame:
    print(f"Executando tarefa para o cliente {client}")
    try:
        url_base = f"https://api.coursera.com/ent/api/businesses.v1/{org_id}/contents"

        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json"
        }

        all_contents = []
        next_index = '0'  # Começamos do índice zero

        while next_index:
            # Adicionamos o parâmetro 'start' para controlar a paginação
            params = {
                'start': next_index,
                'limit': 1000  # Tentativa de aumentar para 1000
            }

            response = requests.get(url_base, headers=headers, params=params)

            if response.status_code != 200:
                print(f"Erro na requisição: {response.status_code}")
                break

            data = response.json()

            # 2. Carrega o nível principal e achata dicionários aninhados automaticamente
            # O json_normalize vai transformar 'extraMetadata' em colunas como 'extraMetadata.definition.tagline'
            df_principal = pd.json_normalize(data.get('elements', []))

            # 3. Expandindo a lista de 'programs'
            # O comando explode cria uma nova linha para cada item dentro da lista de programas
            df_expandido = df_principal.explode('programs').reset_index(drop=True)

            # 4. Como 'programs' ainda contém pequenos dicionários, vamos extrair os dados deles para colunas
            # Usamos lambda para capturar o valor com segurança (evitando erro se for vazio/NaN)
            df_expandido['programId'] = df_expandido['programs'].apply(
                lambda x: x.get('programId') if isinstance(x, dict) else None
            )
            df_expandido['contentUrl'] = df_expandido['programs'].apply(
                lambda x: x.get('contentUrl') if isinstance(x, dict) else None
            )

            # 5. Limpando o DataFrame (removendo a coluna original de dicionários e colunas muito longas)
            # df_final = df_expandido.drop(columns=['programs', 'description'])

            # Exibindo as primeiras linhas com as colunas mais importantes
            df_final = df_expandido

            df_final['client'] = client
            print(f'Gravando no S3 para o cliente {client}')
            save_df_to_s3_jsonl_optimized(df_final, 'airbyte-data-lake-transient', 'coursera', 'contents')

            # Adiciona os itens atuais à nossa lista mestre
            # O nome da chave da lista (ex: 'elements') pode variar dependendo do endpoint
            elements = data.get('elements', [])
            all_contents.extend(elements)

            # Verifica se existe uma próxima página no objeto 'paging'
            paging = data.get('paging', {})
            next_index = paging.get('next')  # Se não houver 'next', retorna None e para o loop

            print(f"Progresso: {len(all_contents)} de {paging.get('total')} carregados...")
            del df_final, df_expandido, df_principal

        print(f"Concluído! Total de itens coletados: {len(all_contents)}")

    except Exception as err:
        raise ValueError(f"Ocorreu um erro inesperado ao extrair convites: {err}")


def get_contents_full(token: str, org_id: str, client: str) -> pd.DataFrame:
    """
    Função para extrair conteúdos da Coursera
    """
    print(f"Executando tarefa para o cliente {client}")
    try:
        url = f"https://api.coursera.com/ent/api/businesses.v1/{org_id}/contents"
        elements = _fetch_all_pages(url, _build_headers(token))

        df = pd.json_normalize(elements)

        if "programs" in df.columns:
            df = df.explode("programs").reset_index(drop=True)
            df["programId"] = df["programs"].apply(
                lambda x: x.get("programId") if isinstance(x, dict) else None
            )
            df["contentUrl"] = df["programs"].apply(
                lambda x: x.get("contentUrl") if isinstance(x, dict) else None
            )

        df["client"] = client
        print(f"Concluído! Total de conteúdos coletados: {len(df)}")

        print(f'Gravando no S3 para o cliente {client}')
        #save_df_to_s3_jsonl_optimized(df, 'airbyte-data-lake-transient', 'coursera', 'contents')
        upload_df_jsonl_to_s3(df, 'airbyte-data-lake-transient','contents')
        del df
    except Exception as err:
        raise ValueError(f"Erro inesperado ao extrair conteúdos: {err}")


def get_enrollments(token: str, org_id: str, client: str) -> pd.DataFrame:
    """
    Função extrair dados de matrículas realizadas
    """

    print(f"Executando tarefa para o cliente {client}")
    try:
        url = f"https://api.coursera.com/ent/api/businesses.v1/{org_id}/enrollmentReports"
        elements = _fetch_all_pages(url, _build_headers(token))

        df = pd.json_normalize(elements)

        for col in ["enrolledAt", "updatedAt"]:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], unit="ms")

        df["client"] = client
        print(f"Concluído! Total de enrollments coletados: {len(df)}")
        return df
    except Exception as err:
        raise ValueError(f"Erro inesperado ao extrair enrollments: {err}")


# ─────────────────────────────────────────
# Funções de gravação
# ─────────────────────────────────────────

def save_df_to_s3_jsonl_old(df: pd.DataFrame, bucket: str, pasta: str, tabela: str):
    """
    Salva um DataFrame pandas (chunk) no formato JSON Lines (.jsonl) no S3.
    Este formato é mais tolerante a tipos de dados mistos
    """
    if df.empty:
        print("DataFrame vazio. Nada para salvar no S3.")
        return

    # Convertendo o DataFrame para JSON Lines (orient='records' e lines=True)
    jsonl_string = df.to_json(orient='records', lines=True, date_unit='ms', default_handler=str)

    # --- SALVAMENTO ---

    today = datetime.now()
    year = today.year
    month = today.month
    day = today.day

    timestamp_str = today.strftime('%H%M%S%f')
    s3_path = f"{pasta}/entity={tabela}/ingest_year={year}/ingest_month={month}/ingest_day={day}/chunk_{timestamp_str}.{FILE_EXTENSION}"

    # O JSON Lines pode ser gravado diretamente como bytes
    buffer = BytesIO(jsonl_string.encode('utf-8'))

    s3.upload_fileobj(buffer, bucket, s3_path)

    print(f"Chunk salvo em s3://{bucket}/{s3_path}")

def save_df_to_s3_jsonl(df: pd.DataFrame, bucket: str, pasta: str, tabela: str, chunk_size: int = 10000) -> None:
    """
    Salva um DataFrame pandas no formato JSON Lines (.jsonl) no S3,
    dividindo em arquivos de chunk_size registros cada.

    Args:
        df         : DataFrame a ser salvo.
        bucket     : Nome do bucket S3.
        pasta      : Prefixo/pasta no S3.
        tabela     : Nome da entidade/tabela.
        chunk_size : Quantidade de registros por arquivo (default: 10.000).
    """
    FILE_EXTENSION = "jsonl"

    if df.empty:
        print(f"[{tabela}] DataFrame vazio. Nada para salvar no S3.")
        return

    today = datetime.now()
    s3_prefix = (
        f"{pasta}/entity={tabela}/"
        f"ingest_year={today.year}/"
        f"ingest_month={today.month:02d}/"
        f"ingest_day={today.day:02d}"
    )

    chunks = range(0, len(df), chunk_size)
    total_chunks = len(chunks) if hasattr(chunks, '__len__') else (len(df) + chunk_size - 1) // chunk_size

    for i, start in enumerate(range(0, len(df), chunk_size)):
        chunk = df.iloc[start : start + chunk_size]

        jsonl_string = chunk.to_json(
            orient="records",
            lines=True,
            date_unit="ms",
            default_handler=str
        )

        timestamp_str = datetime.now().strftime("%H%M%S%f")
        s3_path = f"{s3_prefix}/chunk_{i+1:04d}_{timestamp_str}.{FILE_EXTENSION}"

        buffer = BytesIO(jsonl_string.encode("utf-8"))
        s3.upload_fileobj(buffer, bucket, s3_path)

        print(f"[{tabela}] Chunk {i+1}/{total_chunks} salvo em s3://{bucket}/{s3_path} ({len(chunk)} registros)")

    print(f"[{tabela}] Concluído! {len(df)} registros salvos em {total_chunks} arquivo(s).")

def _upload_chunk(
    chunk: pd.DataFrame,
    bucket: str,
    s3_path: str,
    chunk_index: int,
) -> tuple[int, int]:
    """Serializa e faz upload de um único chunk. Executado em thread separada."""
    # orjson: serialização ~3-10x mais rápida, retorna bytes diretamente
    records = chunk.to_dict(orient="records")
    jsonl_bytes = b"\n".join(orjson.dumps(r, option=orjson.OPT_NON_STR_KEYS) for r in records)

    s3.upload_fileobj(io.BytesIO(jsonl_bytes), bucket, s3_path)
    return chunk_index, len(chunk)


def save_df_to_s3_jsonl_optimized(
    df: pd.DataFrame,
    bucket: str,
    pasta: str,
    tabela: str,
    chunk_size: int = 50_000,          # maior chunk = menos arquivos, menos overhead
    max_workers: int = 8,              # paralelismo I/O-bound (ajuste conforme banda/cota S3)
    file_extension: str = "jsonl",
) -> None:
    """
    Salva um DataFrame no formato JSON Lines no S3 com upload paralelo.

    Otimizações:
      - ThreadPoolExecutor: uploads concorrentes (I/O-bound, não limitado pelo GIL)
      - orjson: serialização JSON significativamente mais rápida
      - chunk_size maior: menos roundtrips para a API S3
      - tqdm: barra de progresso precisa sem print por chunk

    Args:
        df            : DataFrame a ser salvo.
        bucket        : Nome do bucket S3.
        pasta         : Prefixo/pasta no S3.
        tabela        : Nome da entidade/tabela.
        chunk_size    : Registros por arquivo (padrão: 50.000).
        max_workers   : Threads paralelas para upload (padrão: 8).
        file_extension: Extensão do arquivo (padrão: "jsonl").
    """
    if df.empty:
        logger.warning("[%s] DataFrame vazio. Nada para salvar no S3.", tabela)
        return

    today = datetime.now()
    s3_prefix = (
        f"{pasta}/entity={tabela}/"
        f"ingest_year={today.year}/"
        f"ingest_month={today.month:02d}/"
        f"ingest_day={today.day:02d}"
    )

    # Pré-calcula todos os intervalos e caminhos S3 antes de disparar as threads
    timestamp_base = today.strftime("%H%M%S%f")
    chunks_info = [
        (
            i,
            df.iloc[start : start + chunk_size],
            f"{s3_prefix}/chunk_{i + 1:04d}_{timestamp_base}.{file_extension}",
        )
        for i, start in enumerate(range(0, len(df), chunk_size))
    ]
    total_chunks = len(chunks_info)
    total_records = len(df)

    logger.info(
        "[%s] Iniciando upload de %d registros em %d chunks (workers=%d).",
        tabela, total_records, total_chunks, max_workers,
    )

    errors: list[Exception] = []

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(_upload_chunk, chunk, bucket, s3_path, i): i
            for i, chunk, s3_path in chunks_info
        }

        with tqdm(total=total_chunks, desc=f"[{tabela}] upload", unit="chunk") as pbar:
            for future in as_completed(futures):
                try:
                    chunk_index, n_records = future.result()
                    _, _, s3_path = chunks_info[chunk_index]
                    logger.debug(
                        "[%s] Chunk %d/%d → s3://%s/%s (%d registros)",
                        tabela, chunk_index + 1, total_chunks, bucket, s3_path, n_records,
                    )
                except Exception as exc:  # noqa: BLE001
                    errors.append(exc)
                    logger.error("[%s] Falha no upload: %s", tabela, exc)
                finally:
                    pbar.update(1)

    if errors:
        raise RuntimeError(
            f"[{tabela}] {len(errors)}/{total_chunks} chunks falharam. "
            f"Primeiro erro: {errors[0]}"
        ) from errors[0]

    logger.info(
        "[%s] Concluído! %d registros salvos em %d arquivo(s).",
        tabela, total_records, total_chunks,
    )


def _upload_chunk_parquet(
    chunk: pd.DataFrame,
    bucket: str,
    s3_path: str,
    chunk_index: int,
    compression: str,
    schema: pa.Schema | None,
) -> Tuple[int, int]:
    buffer = io.BytesIO()
    table = pa.Table.from_pandas(chunk, schema=schema, preserve_index=False)
    pq.write_table(table, buffer, compression=compression)
    buffer.seek(0)
    s3.upload_fileobj(buffer, bucket, s3_path)
    return chunk_index, len(chunk)


def upload_df_jsonl_to_s3(
    df: pd.DataFrame,
    bucket: str,
    entity: str,
    chunk_size: int = 200_000,
    min_part_size_mb: int = 5,
    ingest_date: datetime = None,
):
    ingest_date = ingest_date or datetime.utcnow()

    year  = ingest_date.strftime("%Y")
    month = ingest_date.strftime("%m")
    day   = ingest_date.strftime("%d")
    ts    = ingest_date.strftime("%Y%m%d_%H%M%S")

    key = (
        f"coursera/"
        f"entity={entity}/"
        f"ingest_year={year}/"
        f"ingest_month={month}/"
        f"ingest_day={day}/"
        f"{entity}_{ts}.jsonl"
    )

    s3_path = f"s3://{bucket}/{key}"
    logging.info(f"Iniciando upload para: {s3_path} | Linhas: {len(df):,}")

    # ✅ Sua autenticação direta via Airflow Variables
    s3_client = s3

    mpu = s3_client.create_multipart_upload(
        Bucket=bucket,
        Key=key,
        ContentType="application/x-ndjson",
    )
    upload_id = mpu["UploadId"]
    parts = []
    part_number = 1
    buffer = io.BytesIO()
    min_part_bytes = min_part_size_mb * 1024 * 1024
    total_rows_sent = 0

    try:
        for start in range(0, len(df), chunk_size):
            chunk = df.iloc[start : start + chunk_size]
            jsonl_bytes = (
                chunk.to_json(orient="records", lines=True, force_ascii=False)
                .encode("utf-8")
            )
            buffer.write(jsonl_bytes)

            if buffer.tell() >= min_part_bytes:
                buffer.seek(0)
                resp = s3_client.upload_part(
                    Bucket=bucket,
                    Key=key,
                    PartNumber=part_number,
                    UploadId=upload_id,
                    Body=buffer.read(),
                )
                parts.append({"PartNumber": part_number, "ETag": resp["ETag"]})
                total_rows_sent = start + len(chunk)
                logging.info(
                    f"Parte {part_number} enviada | "
                    f"Linhas acumuladas: {total_rows_sent:,}"
                )
                part_number += 1
                buffer = io.BytesIO()

        if buffer.tell() > 0:
            buffer.seek(0)
            resp = s3_client.upload_part(
                Bucket=bucket,
                Key=key,
                PartNumber=part_number,
                UploadId=upload_id,
                Body=buffer.read(),
            )
            parts.append({"PartNumber": part_number, "ETag": resp["ETag"]})
            logging.info(f"Parte final ({part_number}) enviada.")

        s3_client.complete_multipart_upload(
            Bucket=bucket,
            Key=key,
            MultipartUpload={"Parts": parts},
            UploadId=upload_id,
        )
        logging.info(f"✅ Upload concluído com sucesso: {s3_path}")
        return s3_path

    except Exception as e:
        logging.error(f"❌ Falha no upload. Abortando multipart: {upload_id}")
        s3_client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        raise e