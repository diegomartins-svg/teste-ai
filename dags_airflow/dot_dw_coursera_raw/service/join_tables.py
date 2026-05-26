import time
from typing import List
from utils.BigqueryHandler import BigqueryHandler
from dot_dw_coursera_raw import dataset_id, project_id

class JoinTables:


    def __init__(self, table_name: str, clients: List[str]):
        self.table_name = table_name
        self.clients = clients
        self.dataset_id = dataset_id
        self.project_id = project_id
        self.bq = BigqueryHandler()

    def _list_existing_aux_tables(self) -> List[str]:

        sql = (
            f"SELECT table_name "
            f"FROM `{self.project_id}.{self.dataset_id}.INFORMATION_SCHEMA.TABLES` "
            f"WHERE STARTS_WITH(table_name, '{self.table_name}_') "
            f"  AND ENDS_WITH(table_name, '_aux')"
        )
        rows = list(self.bq.run_queries(sql))

        def _get_name(row):
            if isinstance(row, (list, tuple)):
                return row[0]
            return row.get("table_name")

        all_candidates = [_get_name(r) for r in rows if r]
        if not all_candidates:
            return []

        filtered = []
        for t in all_candidates:
            if not isinstance(t, str):
                continue
            for c in self.clients:
                if t == f"{self.table_name}_{c}_aux" or t.endswith(f"_{c}_aux"):
                    filtered.append(t)
                    break
        return sorted(set(filtered))


    def join_tables(self):
        # 1) Descobre as auxiliares
        existing_aux = self._list_existing_aux_tables()
        if not existing_aux:
            print(f"[JoinTables] Nenhuma tabela auxiliar encontrada para '{self.table_name}'. Nada a unir.")
            return
        print(f"[JoinTables] Encontradas as seguintes tabelas auxiliares: {existing_aux}")

        aux_in_clause = ", ".join([f"'{t}'" for t in existing_aux])
        cols_sql = (
            f"SELECT DISTINCT column_name "
            f"FROM `{self.project_id}.{self.dataset_id}.INFORMATION_SCHEMA.COLUMNS` "
            f"WHERE table_name IN ({aux_in_clause}) "
            f"  AND is_hidden = 'NO' "
            f"ORDER BY column_name"
        )
        all_cols_rows = list(self.bq.run_queries(cols_sql))
        def _colname(r): return r[0] if isinstance(r, (list, tuple)) else r.get("column_name")
        all_cols = [c for c in (_colname(r) for r in all_cols_rows) if c]

        if not all_cols:
            print(f"[JoinTables] Nenhuma coluna encontrada nas auxiliares de '{self.table_name}'. Abortando.")
            return

        per_table_cols = {}
        for t in existing_aux:
            t_cols_sql = (
                f"SELECT column_name "
                f"FROM `{self.project_id}.{self.dataset_id}.INFORMATION_SCHEMA.COLUMNS` "
                f"WHERE table_name = '{t}' AND is_hidden = 'NO'"
            )
            rows = list(self.bq.run_queries(t_cols_sql))
            per_table_cols[t] = set(_colname(r) for r in rows if r)

        aligned_selects = []
        for t in existing_aux:
            pieces = []
            has_cols = per_table_cols[t]
            for col in all_cols:
                if col in has_cols:
                    pieces.append(f"`{col}`")
                else:
                    pieces.append(f"CAST(NULL AS STRING) AS `{col}`")
            aligned_selects.append(
                f"SELECT {', '.join(pieces)} FROM `{self.project_id}.{self.dataset_id}.{t}`"
            )

        union_sql = "\nUNION ALL\n".join(aligned_selects)
        final_sql = (
            f"CREATE OR REPLACE TABLE `{self.project_id}.{self.dataset_id}.{self.table_name}` AS\n{union_sql}"
        )
        print(final_sql)
        self.bq.run_queries(final_sql)
        print(f"[JoinTables] Tabela {self.table_name} criada/substituída com sucesso.")

        count_sql = f"SELECT COUNT(*) AS n FROM `{self.project_id}.{self.dataset_id}.{self.table_name}`"
        rows = list(self.bq.run_queries(count_sql))
        total = rows[0][0] if rows else 0
        print(f"[JoinTables] Linhas consolidadas em {self.table_name}: {total}")

        for t in existing_aux:
            drop_aux_sql = f"DROP TABLE IF EXISTS `{self.project_id}.{self.dataset_id}.{t}`"
            self.bq.run_queries(drop_aux_sql)
            print(f"[JoinTables] Tabela auxiliar {t} removida.")


