"""
CAPA DE PERSISTENCIA (DATABRICKS / LAKEBASE)
============================================
Única capa que habla con Databricks. Características:

* Conexión perezosa: el ``WorkspaceClient`` se crea en la primera consulta real,
  nunca al importar el módulo, de modo que la aplicación arranca aunque no haya
  conexión configurada.
* Interruptor de Lakebase: si ``DQ_LAKEBASE_ENABLED`` no está activo (o falta
  catálogo / esquema), cualquier operación de datos lanza
  ``LakebaseUnavailableError`` y la interfaz se muestra sin datos.
* SQL seguro: valores escapados con ``core.sql_utils`` o parámetros nativos.
"""
import json
import logging
import threading
from typing import Any, List, Optional, Sequence, Set, Tuple

import pandas as pd

from core.catalog_metadata import STATUS_APPROVED, STATUS_DRAFT
from core.models import ValidationPayload
from core.settings import Settings
from core.sql_utils import (
    quote_identifier, split_csv,
    sql_string_array, sql_string_literal,
)

logger = logging.getLogger("app_dq")

# Columnas de la tabla de profiling (nombre lógico -> nombre físico).
# Si el proceso que calcula el profiling usa otros nombres, basta con cambiarlos aquí.
PROFILING_COLUMNS = {
    "executed_at": "executed_at",
    "table_name": "table_name",
    "total_rows": "total_rows",
    "total_columns": "total_columns",
    "global_null_pct": "global_null_pct",
    "columna": "columna",
    "tipo": "tipo",
    "nulos": "nulos",
    "null_pct": "null_pct",
    "unicos": "unicos",
}
MAX_PROFILING_RUNS = 100
ALLOWED_STATUSES = {STATUS_DRAFT, STATUS_APPROVED}

VALIDATION_COLUMNS = (
    "validation_id", "rule_id", "table_id", "perimeter_definition", "is_active",
    "severity", "validation_definition", "owner", "tags", "updated_at",
    "updated_by", "domain", "Param_columns", "Param_value", "Param_value_min",
    "Param_value_max", "Param_range", "Param_data_type", "Param_expression",
    "Param_query_SQL", "Param_merge_columns", "status",
)


class LakebaseUnavailableError(RuntimeError):
    """La conexión a Lakebase no está habilitada o configurada."""

    def __init__(self, message: str = "La conexión a Lakebase no está disponible todavía."):
        super().__init__(message)


class DuplicateValidationError(ValueError):
    """Alguno de los identificadores ya existe en el catálogo."""

    def __init__(self, ids: Set[str]):
        self.ids = ids
        super().__init__("Identificadores ya existentes en el catálogo: " + ", ".join(sorted(ids)))


class DatabricksBackend:
    """Cliente del Statement Execution API y repositorio de datos de gobierno."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self._client = None
        self._warehouse_id: Optional[str] = settings.warehouse_id or None
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ #
    # Conexión
    # ------------------------------------------------------------------ #
    @property
    def available(self) -> bool:
        return self.settings.lakebase_ready

    def _ensure_available(self) -> None:
        if not self.available:
            raise LakebaseUnavailableError()

    def _get_client(self):
        if self._client is None:
            with self._lock:
                if self._client is None:
                    from databricks.sdk import WorkspaceClient  # import diferido
                    self._client = WorkspaceClient()
        return self._client

    def _get_warehouse_id(self) -> str:
        """Warehouse configurado (DQ_WAREHOUSE_ID) o, en su defecto, uno descubierto (se cachea)."""
        if self._warehouse_id:
            return self._warehouse_id
        with self._lock:
            if not self._warehouse_id:
                warehouses = list(self._get_client().warehouses.list())
                if not warehouses:
                    raise RuntimeError("No hay ningún SQL Warehouse accesible para la aplicación.")
                running = [w for w in warehouses if str(getattr(w, "state", "")).endswith("RUNNING")]
                chosen = (running or warehouses)[0]
                logger.warning(
                    "DQ_WAREHOUSE_ID no definido; se usa el warehouse '%s' (%s).", chosen.name, chosen.id
                )
                self._warehouse_id = chosen.id
        return self._warehouse_id

    def execute_query(self, sql: str, parameters: Optional[Sequence[Any]] = None, wait_timeout: str = "30s"):
        """Ejecuta una sentencia y lanza excepción si no termina en SUCCEEDED."""
        self._ensure_available()
        from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout, StatementState

        resp = self._get_client().statement_execution.execute_statement(
            statement=sql,
            warehouse_id=self._get_warehouse_id(),
            catalog=self.settings.catalog,
            schema=self.settings.schema,
            parameters=list(parameters) if parameters else None,
            wait_timeout=wait_timeout,
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CANCEL,
        )
        state = resp.status.state if resp.status else None
        if state != StatementState.SUCCEEDED:
            detail = resp.status.error.message if resp.status and resp.status.error else str(state)
            raise RuntimeError(f"La sentencia SQL no se completó ({state}): {detail}")
        return resp

    @staticmethod
    def _string_param(name: str, value: str):
        from databricks.sdk.service.sql import StatementParameterListItem
        return StatementParameterListItem(name=name, value=value, type="STRING")

    @staticmethod
    def _rows(resp) -> List[List[Any]]:
        return list(resp.result.data_array) if resp.result and resp.result.data_array else []

    def _in_clause(self, prefix: str, values: Sequence[str]) -> Tuple[str, List[Any]]:
        """Genera ``:p_0, :p_1...`` y la lista de parámetros nativos."""
        names = [f"{prefix}_{i}" for i in range(len(values))]
        params = [self._string_param(n, v) for n, v in zip(names, values)]
        return ", ".join(f":{n}" for n in names), params

    # ------------------------------------------------------------------ #
    # Catálogo de validaciones
    # ------------------------------------------------------------------ #
    @staticmethod
    def generate_validation_definition(p: ValidationPayload) -> str:
        """JSON técnico que consume el motor de ejecución DQX."""
        cols = split_csv(p.columns_str)
        rule = p.technical_rule
        if rule in ("is_not_empty", "is_unique"):
            if len(cols) > 1:
                return json.dumps({"columns": cols})
            return json.dumps({"column": cols[0]} if cols else {})
        if rule == "regex_match":
            return json.dumps({"column": cols[0] if cols else "", "regex": p.param_val})
        if rule == "is_in_list":
            return json.dumps({"column": cols[0] if cols else "", "allowed": split_csv(p.param_range)})
        if rule == "sql_expression":
            return json.dumps({"expression": p.param_expr})
        if rule == "sql_query":
            return json.dumps({"query": p.param_query})
        if rule == "compare_datasets":
            return json.dumps({
                "columns": cols,
                "target_table": p.param_val,
                "target_columns": split_csv(p.param_merge),
            })
        return "{}"

    def _values_tuple(self, p: ValidationPayload) -> str:
        lit = sql_string_literal
        tags = split_csv(p.tags_str) or ["Testing"]
        values = [
            lit(p.id_validacion), lit(p.rule_id), lit(p.table_id), lit(p.perimeter),
            "true" if p.is_active else "false",
            lit(p.severity), lit(self.generate_validation_definition(p)), lit(p.owner),
            sql_string_array(tags), "current_timestamp()", lit(p.user_email), lit(p.domain),
            sql_string_array(split_csv(p.columns_str)), lit(p.param_val), lit(""), lit(""),
            lit(p.param_range), lit(""), lit(p.param_expr), lit(p.param_query),
            lit(p.param_merge), lit(p.status),
        ]
        return "(" + ", ".join(values) + ")"

    def build_bulk_insert_sql(self, payloads: List[ValidationPayload]) -> str:
        """Sentencia INSERT única para todo el lote (no requiere conexión: sirve de previsualización)."""
        if not payloads:
            raise ValueError("No hay validaciones para construir la sentencia SQL.")
        values_block = ",\n".join(self._values_tuple(p) for p in payloads)
        return (
            f"INSERT INTO {self.settings.validations_fqn}\n"
            f"({', '.join(VALIDATION_COLUMNS)})\n"
            f"VALUES\n{values_block}"
        )

    def get_existing_validation_ids(self, candidate_ids: List[str]) -> Set[str]:
        """IDs (comparación sin distinguir mayúsculas) que ya existen en el catálogo."""
        clean = sorted({c.strip().lower() for c in candidate_ids if c and c.strip()})
        if not clean:
            return set()
        in_clause, params = self._in_clause("id", clean)
        resp = self.execute_query(
            f"SELECT validation_id FROM {self.settings.validations_fqn} "
            f"WHERE lower(validation_id) IN ({in_clause})",
            parameters=params,
        )
        return {str(r[0]).strip() for r in self._rows(resp) if r and r[0] is not None}

    def insert_validations(self, payloads: List[ValidationPayload], check_duplicates: bool = True):
        """Inserta el lote en una única sentencia, comprobando antes duplicados."""
        self._ensure_available()
        if check_duplicates:
            existing = self.get_existing_validation_ids([p.id_validacion for p in payloads])
            if existing:
                raise DuplicateValidationError(existing)
        return self.execute_query(self.build_bulk_insert_sql(payloads), wait_timeout="50s")

    def fetch_validations(self) -> pd.DataFrame:
        resp = self.execute_query(
            f"""
            SELECT validation_id, rule_id, table_id, domain, severity,
                   is_active, status, owner, Param_columns, Param_value,
                   Param_range, Param_expression, Param_query_SQL,
                   Param_merge_columns, validation_definition
            FROM {self.settings.validations_fqn}
            ORDER BY validation_id ASC
            """
        )
        rows = self._rows(resp)
        if not rows:
            return pd.DataFrame()
        cols = [c.name for c in resp.manifest.schema.columns]
        return pd.DataFrame(rows, columns=cols)

    def update_status(self, validation_ids: List[str], status: str) -> int:
        """Cambia el estado de homologación. Devuelve el número de filas afectadas."""
        if status not in ALLOWED_STATUSES:
            raise ValueError(f"Estado no permitido: {status}")
        if not validation_ids:
            return 0
        in_clause, params = self._in_clause("id", validation_ids)
        params.append(self._string_param("new_status", status))
        resp = self.execute_query(
            f"UPDATE {self.settings.validations_fqn} SET status = :new_status "
            f"WHERE validation_id IN ({in_clause}) AND coalesce(status, '') <> :new_status",
            parameters=params,
        )
        return self._affected_rows(resp, default=len(validation_ids))

    def delete_drafts(self, validation_ids: List[str]) -> int:
        """Elimina únicamente validaciones en estado Draft. Devuelve filas afectadas."""
        if not validation_ids:
            return 0
        in_clause, params = self._in_clause("id", validation_ids)
        params.append(self._string_param("draft", STATUS_DRAFT))
        resp = self.execute_query(
            f"DELETE FROM {self.settings.validations_fqn} "
            f"WHERE validation_id IN ({in_clause}) AND status = :draft",
            parameters=params,
        )
        return self._affected_rows(resp, default=len(validation_ids))

    def _affected_rows(self, resp, default: int) -> int:
        rows = self._rows(resp)
        try:
            return int(rows[0][0])
        except (IndexError, TypeError, ValueError):
            return default

    # ------------------------------------------------------------------ #
    # Profiling (solo lectura)
    # ------------------------------------------------------------------ #
    # El profiling lo calcula un proceso externo en Databricks y lo guarda en
    # la tabla de profiling. La aplicación solo consulta esos resultados, sin
    # lanzar cálculos sobre las tablas de negocio (ahorro de coste).
    def _prof_col(self, logical: str) -> str:
        return quote_identifier(PROFILING_COLUMNS[logical])

    def list_profiled_tables(self) -> List[str]:
        """Tablas que tienen al menos un profiling guardado."""
        t = self._prof_col("table_name")
        resp = self.execute_query(
            f"SELECT DISTINCT {t} FROM {self.settings.profiling_fqn} WHERE {t} IS NOT NULL ORDER BY {t}"
        )
        return [str(r[0]) for r in self._rows(resp) if r and r[0] is not None]

    def list_profiling_runs(self, table_name: str) -> pd.DataFrame:
        """Ejecuciones guardadas de una tabla (más reciente primero) con su resumen global."""
        c = self._prof_col
        resp = self.execute_query(
            f"""
            SELECT CAST({c("executed_at")} AS STRING) AS run_key,
                   MAX({c("total_rows")}) AS total_rows,
                   MAX({c("total_columns")}) AS total_columns,
                   MAX({c("global_null_pct")}) AS global_null_pct
            FROM {self.settings.profiling_fqn}
            WHERE {c("table_name")} = :table_name
            GROUP BY CAST({c("executed_at")} AS STRING)
            ORDER BY run_key DESC
            LIMIT {MAX_PROFILING_RUNS}
            """,
            parameters=[self._string_param("table_name", table_name)],
        )
        df = pd.DataFrame(
            self._rows(resp), columns=["run_key", "total_rows", "total_columns", "global_null_pct"]
        )
        if not df.empty:
            # run_key se conserva tal cual para filtrar; executed_at es solo para mostrar
            df["executed_at"] = pd.to_datetime(df["run_key"], errors="coerce")
            for col in ("total_rows", "total_columns", "global_null_pct"):
                df[col] = pd.to_numeric(df[col], errors="coerce")
        return df

    def get_profiling_columns(self, table_name: str, run_key: str) -> pd.DataFrame:
        """Métricas por columna de una ejecución concreta (run_key de list_profiling_runs)."""
        c = self._prof_col
        resp = self.execute_query(
            f"""
            SELECT {c("columna")}, {c("tipo")}, {c("nulos")}, {c("null_pct")}, {c("unicos")}
            FROM {self.settings.profiling_fqn}
            WHERE {c("table_name")} = :table_name
              AND CAST({c("executed_at")} AS STRING) = :run_key
            ORDER BY {c("columna")}
            """,
            parameters=[
                self._string_param("table_name", table_name),
                self._string_param("run_key", run_key),
            ],
        )
        df = pd.DataFrame(self._rows(resp), columns=["columna", "tipo", "nulos", "null_pct", "unicos"])
        for col in ("nulos", "null_pct", "unicos"):
            df[col] = pd.to_numeric(df[col], errors="coerce")
        return df
