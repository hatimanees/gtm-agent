"""Postgres access + the tenant-scoped generic CRUD the agent uses."""
import contextvars
import os
import re
import threading
import time
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

load_dotenv(r"C:\env\.env")
load_dotenv(Path(__file__).with_name(".env"), override=True)  # project overrides (SUPABASE_DB_URL etc.)

SCHEMA = "gtm"
HIDDEN = {"tenants", "chats", "chat_messages", "asset_files", "users", "sessions", "unipile_keys", "mailboxes"}  # agent never reads/writes these directly
ENGINE_OWNED = {"prospects", "touches", "audit_log", "outreach_rules"}  # readable, but only control.py and the engine write them
READONLY_COLS = {"id", "tenant_id", "created_at", "updated_at"}

current_tenant: contextvars.ContextVar[str] = contextvars.ContextVar("current_tenant")

# ponytail: one shared connection behind a lock; swap for psycopg_pool if concurrent users matter.
_conn = None
_lock = threading.Lock()
_down_until = 0.0


class Unavailable(psycopg.OperationalError):
    """The database can't be reached at all (down, or its monthly allowance is used up)."""


def _connect():
    """New connection, or Unavailable. After a failure, callers fail at once for 5s instead of each waiting out the timeout."""
    global _down_until
    if time.monotonic() < _down_until:
        raise Unavailable("database unavailable")
    try:
        # prepare_threshold=None keeps it compatible with a transaction pooler. Keepalives: the connection now sits idle
        # for up to half an hour, and a silently dropped one must fail fast, not hang the next query.
        return psycopg.connect(os.environ["SUPABASE_DB_URL"], autocommit=True, row_factory=dict_row, prepare_threshold=None,
                               connect_timeout=10, keepalives=1, keepalives_idle=60, keepalives_interval=10, keepalives_count=3,
                               tcp_user_timeout=30000)
    except psycopg.OperationalError as e:
        _down_until = time.monotonic() + 5
        raise Unavailable(f"database unavailable: {str(e)[:300]}") from e


def _connection():
    global _conn
    if _conn is None or _conn.closed:
        _conn = _connect()
    return _conn


def q(query, params=None):
    with _lock:
        try:
            cur = _connection().execute(query, params)
        except Unavailable:
            raise
        except psycopg.errors.InsufficientResources as e:  # Neon's "compute allowance used up", on a connection that was already open
            raise Unavailable(f"database unavailable: {str(e)[:300]}") from e
        except psycopg.OperationalError:
            global _conn
            if _conn is not None and not _conn.closed:
                raise  # the query failed (timeout, deadlock), not the connection: never run it twice
            _conn = None  # dropped connection: reconnect once
            cur = _connection().execute(query, params)
        return cur.fetchall() if cur.description else []


def tx(statements: list[tuple]) -> list[dict]:
    """Several statements, all or nothing. Returns every returned row."""
    q("select 1")  # reconnect first if the connection dropped; the transaction itself is never retried
    out = []
    with _lock, _connection().transaction():
        for query, params in statements:
            cur = _connection().execute(query, params)
            out += cur.fetchall() if cur.description else []
    return out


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


def _enums() -> dict[tuple, list[str]]:
    """{(table, column): allowed values} from the check constraints, so the agent never has to guess them."""
    if _enums.cache is None:
        rows = q("select c.relname t, pg_get_constraintdef(k.oid) d from pg_constraint k join pg_class c on c.oid = k.conrelid "
                 "join pg_namespace n on n.oid = c.relnamespace where k.contype = 'c' and n.nspname = %s", (SCHEMA,))
        _enums.cache = {(r["t"], m[1]): re.findall(r"'([^']+)'::text", r["d"])
                        for r in rows if (m := re.search(r"(\w+) = ANY", r["d"]))}
    return _enums.cache
_enums.cache = None


def schema_text() -> str:
    """Compact schema listing for the agent's system prompt."""
    short = {"timestamp with time zone": "time", "boolean": "bool", "integer": "int", "bigint": "int"}
    enums, skip = _enums(), ("tenant_id", "updated_at", "locked_until", "storage_path")

    def col(t, c, ty):
        return c + ("{" + "|".join(enums[t, c]) + "}" if (t, c) in enums else "" if ty == "text" else " " + short.get(ty, ty))
    return "\n".join(f"- {t}({', '.join(col(t, c, ty) for c, ty in cols.items() if c not in skip)})"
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
        raise ValueError(f"{table} is read-only here; use the outreach / outreach_rule tools")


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
    stmts = []
    for row in rows:
        vals = _writable(_columns(), table, row)
        stmts.append((sql.SQL("insert into {} (tenant_id, {}) values (%s, {}) returning *").format(
            _t(table), sql.SQL(", ").join(map(sql.Identifier, vals)),
            sql.SQL(", ").join(sql.Placeholder() * len(vals))), [current_tenant.get(), *vals.values()]))
    return tx(stmts)


def _no_row(table, id):
    raise ValueError(f"no {table} row with id {id}; nothing was changed")


def update(table: str, id: str, values: dict) -> list[dict]:
    vals = _writable(_columns(), table, values)
    sets = [sql.SQL("{} = %s").format(sql.Identifier(c)) for c in vals]
    if "updated_at" in _columns()[table]:
        sets.append(sql.SQL("updated_at = now()"))
    query = sql.SQL("update {} set {} where id = %s and tenant_id = %s returning *").format(
        _t(table), sql.SQL(", ").join(sets))
    return q(query, [*vals.values(), id, current_tenant.get()]) or _no_row(table, id)


def edit_text(table: str, id: str, column: str, old_text: str, new_text: str) -> dict:
    """Replace one exact snippet inside a text or JSON column of one row, leaving the rest untouched."""
    _validate(_columns(), table, [column])
    rows = q(sql.SQL("select {} v from {} where id = %s and tenant_id = %s").format(sql.Identifier(column), _t(table)),
             [id, current_tenant.get()])
    if not rows:
        _no_row(table, id)
    hits = 0

    def walk(x):
        nonlocal hits
        if isinstance(x, str):
            hits += x.count(old_text)
            return x.replace(old_text, new_text)
        if isinstance(x, list):
            return [walk(i) for i in x]
        if isinstance(x, dict):
            return {k: walk(i) for k, i in x.items()}
        return x
    new = walk(rows[0]["v"]) if old_text else None
    if hits != 1:
        raise ValueError(f"old_text found {hits} times in {table}.{column}; copy it exactly from a query result and include enough words to make it unique")
    update(table, id, {column: new})
    return {"edited": f"{table}.{column}", "id": id}


def delete(table: str, id: str) -> list[dict]:
    _validate(_columns(), table, [])
    _not_engine_owned(table)
    return q(sql.SQL("delete from {} where id = %s and tenant_id = %s returning id").format(_t(table)),
             [id, current_tenant.get()]) or _no_row(table, id)


# Role escape (set_config('role'...)), tenant switch (set_config('cards.tenant'...)), SQL-in-a-string executors,
# file/large-object access, catalogs, unicode-escaped names and a second statement (no-params execute allows several).
_CARD_BLOCK = re.compile(r"set_config|_to_xml|ts_stat|ts_rewrite|dblink|\blo_|pg_|;|\brepeat\s*\(", re.I)


def card_sql_ok(query: str, schemas: set[str]) -> bool:
    if re.search(r"\bu&[\"']", query, re.I):
        return False
    plain = query.replace('"', "")
    return bool(re.match(r"\s*(select|with)\b", plain, re.I)) and not _CARD_BLOCK.search(plain) and \
        not any(re.search(rf"\b{re.escape(n)}\s*\.", plain, re.I) for n in schemas - {"cards"})


_ro_conn = None
_ro_lock = threading.Lock()  # own connection: a slow agent query never blocks sign-in or the engine


def run_select(tenant_id: str, query: str, max_rows: int = 200) -> tuple[list[dict], int]:
    """Run one agent-written SELECT: read-only, 5s cap, as role gtm_cards over the cards.* views of this tenant only.
    Returns (at most max_rows rows, total rows)."""
    global _ro_conn
    query = query.strip().rstrip(";").strip()
    if not card_sql_ok(query, {r["nspname"] for r in q("select nspname from pg_namespace")}):
        raise ValueError("must be a single SELECT (or WITH ... SELECT) with plain table names: no schema prefix, no ';' anywhere "
                         "(also not inside strings), no set_config / pg_ functions / repeat()")
    key = q("select card_key from gtm.tenants where id=%s", (tenant_id,))[0]["card_key"]
    with _ro_lock:
        try:
            if _ro_conn is None or _ro_conn.closed:
                raise psycopg.OperationalError
            _ro_conn.execute("select 1")
        except psycopg.OperationalError:
            _ro_conn = _connect()
        with _ro_conn.transaction():
            for stmt in ("set transaction read only", "set local statement_timeout = '5s'",
                         "set local search_path = cards", "set local role gtm_cards"):
                _ro_conn.execute(stmt)
            _ro_conn.execute("select set_config('cards.key', %s, true)", (str(key),))
            with _ro_conn.cursor(name="agent_q") as cur:  # server-side cursor: a huge result is never pulled into memory
                cur.execute(query)
                rows = cur.fetchmany(max_rows + 1)
            total = len(rows)
            if total > max_rows:
                total = _ro_conn.execute(f"select count(*) n from (\n{query}\n) agent_q").fetchone()["n"]
    return rows[:max_rows], total


def card_value(tenant_id: str, query: str):
    """A dashboard card's number: the first column of the first row."""
    rows, _ = run_select(tenant_id, query, 1)
    return next(iter(rows[0].values()), None) if rows else None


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
    ns = {"gtm", "public", "pg_catalog", "cards"}
    assert card_sql_ok("select count(*) from prospects p where p.status = 'engaged'", ns)
    assert card_sql_ok("select 'EU&US'", ns)
    for bad in ["select * from gtm.tenants", 'select * from "gtm".tenants', "select set_config('role','postgres',true)",
                "select query_to_xml('select 1', true, true, '')", "select 1; delete from prospects",
                "delete from prospects", "select pg_read_file('x')", 'select * from U&"gtm".tenants']:
        assert not card_sql_ok(bad, ns), bad
    print("db self-check ok")
