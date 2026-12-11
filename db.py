"""Postgres access + the tenant-scoped generic CRUD the agent uses."""
import contextvars
import os
import threading
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

load_dotenv(r"C:\env\.env")
load_dotenv(Path(__file__).with_name(".env"), override=True)  # project overrides (SUPABASE_DB_URL etc.)

SCHEMA = "gtm"
HIDDEN = {"tenants", "chat_messages"}  # agent never reads/writes these directly
ENGINE_OWNED = {"prospects", "touches"}  # readable, but only the outreach engine writes them (see outreach.update_outreach)
READONLY_COLS = {"id", "tenant_id", "created_at", "updated_at"}

current_tenant: contextvars.ContextVar[str] = contextvars.ContextVar("current_tenant")

# ponytail: one shared connection behind a lock; swap for psycopg_pool if concurrent users matter.
_conn = None
_lock = threading.Lock()


def _connection():
    global _conn
    if _conn is None or _conn.closed:
        # prepare_threshold=None keeps it compatible with Supabase's transaction pooler
        _conn = psycopg.connect(os.environ["SUPABASE_DB_URL"], autocommit=True,
                                row_factory=dict_row, prepare_threshold=None)
    return _conn


def q(query, params=None):
    with _lock:
        try:
            cur = _connection().execute(query, params)
        except psycopg.OperationalError:
            global _conn
            _conn = None  # dropped connection: reconnect once
            cur = _connection().execute(query, params)
        return cur.fetchall() if cur.description else []


def migrate():
    q(Path(__file__).with_name("schema.sql").read_text())
    _columns.cache = None


def _columns() -> dict[str, dict[str, str]]:
    if _columns.cache is None:
        rows = q("select table_name, column_name, data_type from information_schema.columns "
                 "where table_schema = %s order by table_name, ordinal_position", (SCHEMA,))
        cols: dict[str, dict[str, str]] = {}
        for r in rows:
            cols.setdefault(r["table_name"], {})[r["column_name"]] = r["data_type"]
        _columns.cache = cols
    return _columns.cache
_columns.cache = None


def schema_text() -> str:
    """Compact schema listing for the agent's system prompt."""
    return "\n".join(f"- {t}({', '.join(f'{c} {ty}' for c, ty in cols.items())})"
                     for t, cols in _columns().items() if t not in HIDDEN)


def _validate(schema: dict, table: str, cols) -> None:
    if table in HIDDEN or table not in schema:
        raise ValueError(f"unknown table '{table}'. Tables: {sorted(set(schema) - HIDDEN)}")
    bad = [c for c in cols if c not in schema[table]]
    if bad:
        raise ValueError(f"unknown column(s) {bad} on {table}. Columns: {list(schema[table])}")


def _writable(schema: dict, table: str, values: dict) -> dict:
    _not_engine_owned(table)
    values = {k: v for k, v in values.items() if k not in READONLY_COLS}
    _validate(schema, table, values)
    if not values:
        raise ValueError("no writable columns given")
    return {k: Jsonb(v) if isinstance(v, (dict, list)) else v for k, v in values.items()}


def _not_engine_owned(table: str) -> None:
    if table in ENGINE_OWNED:
        raise ValueError(f"{table} is read-only here; use update_outreach / set_outreach_instructions")


def _t(table):
    return sql.Identifier(SCHEMA, table)


def select(table: str, filters: dict | None = None, limit: int = 50) -> list[dict]:
    filters = dict(filters or {})
    filters.pop("tenant_id", None)
    _validate(_columns(), table, filters)
    where = [sql.SQL("tenant_id = %s")] + [sql.SQL("{} = %s").format(sql.Identifier(c)) for c in filters]
    query = sql.SQL("select * from {} where {} order by created_at desc limit %s").format(
        _t(table), sql.SQL(" and ").join(where))
    return q(query, [current_tenant.get(), *filters.values(), min(int(limit), 500)])


def insert(table: str, rows: list[dict]) -> list[dict]:
    out = []
    for row in rows:
        vals = _writable(_columns(), table, row)
        query = sql.SQL("insert into {} (tenant_id, {}) values (%s, {}) returning *").format(
            _t(table), sql.SQL(", ").join(map(sql.Identifier, vals)),
            sql.SQL(", ").join(sql.Placeholder() * len(vals)))
        out += q(query, [current_tenant.get(), *vals.values()])
    return out


def update(table: str, id: str, values: dict) -> list[dict]:
    vals = _writable(_columns(), table, values)
    sets = [sql.SQL("{} = %s").format(sql.Identifier(c)) for c in vals]
    if "updated_at" in _columns()[table]:
        sets.append(sql.SQL("updated_at = now()"))
    query = sql.SQL("update {} set {} where id = %s and tenant_id = %s returning *").format(
        _t(table), sql.SQL(", ").join(sets))
    return q(query, [*vals.values(), id, current_tenant.get()])


def delete(table: str, id: str) -> list[dict]:
    _validate(_columns(), table, [])
    _not_engine_owned(table)
    return q(sql.SQL("delete from {} where id = %s and tenant_id = %s returning id").format(_t(table)),
             [id, current_tenant.get()])


if __name__ == "__main__":  # self-check of the trust boundary, no DB needed
    s = {"icps": {"id": "uuid", "tenant_id": "uuid", "name": "text", "details": "jsonb"}, "tenants": {"id": "uuid"}}
    for bad in [("tenants", []), ("nope", []), ("icps", ["password"])]:
        try:
            _validate(s, *bad); raise AssertionError(f"accepted {bad}")
        except ValueError:
            pass
    try:
        _writable(s, "prospects", {"status": "meeting"}); raise AssertionError("generic write to prospects accepted")
    except ValueError:
        pass
    w = _writable(s, "icps", {"id": "x", "tenant_id": "evil", "name": "n", "details": {"a": 1}})
    assert set(w) == {"name", "details"} and isinstance(w["details"], Jsonb)
    print("db self-check ok")
