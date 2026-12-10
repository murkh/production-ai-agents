import json
from typing import LiteralString, cast

import psycopg

DB_NAME = "agents"
DB_USER = "agent"
DB_PASS = "agent"
DB_HOST = "127.0.0.1"
DB_PORT = "5434"


# autocommit: read_query's conn.transaction() must issue a real BEGIN, not a savepoint.
conn = psycopg.connect(
    dbname=DB_NAME,
    user=DB_USER,
    password=DB_PASS,
    host=DB_HOST,
    port=DB_PORT,
    autocommit=True,
)


ALLOWED_TABLES = {"customers", "orders"}


def list_tables() -> str:
    return json.dumps(sorted(ALLOWED_TABLES))


def describe_table(table_name: str) -> str:
    if table_name not in ALLOWED_TABLES:
        raise ValueError(f"Unknown table: {table_name}")
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = %s
            ORDER BY ordinal_position;
            """,
            (table_name,),
        )
        return json.dumps(
            [f"{column} {datatype}" for column, datatype in cur.fetchall()]
        )


READ_QUERY_SCHEMA = {
    "type": "object",
    "properties": {
        "sql": {"type": "string"},
        "max_rows": {"type": "integer", "minimum": 1, "maximum": 100},
    },
    "required": ["sql"],
    "additionalProperties": False,
}


def read_query(sql: str, *, scopes: set[str], max_rows: int = 100) -> str:
    sql = sql.strip().rstrip(";")  # LLMs often append a trailing ;
    if ";" in sql:
        raise ValueError("Stacked statements not allowed")
    if not sql.upper().startswith(("SELECT", "WITH")):
        raise ValueError("Only SELECT queries allowed")
    with conn.transaction():
        with conn.cursor() as setup:
            if "admin" not in scopes:
                setup.execute("SET LOCAL ROLE mcp_readonly")
            setup.execute("SET TRANSACTION READ ONLY")
            setup.execute("SET LOCAL statement_timeout = '3000ms'")
        # Named cursor = server-side: rows stream instead of loading the full result.
        with conn.cursor(name="read_query") as cur:
            cur.execute(cast(LiteralString, sql))
            rows = cur.fetchmany(max_rows)
            truncated = bool(cur.fetchmany(1))
            columns = [col.name for col in cur.description or []]

    return json.dumps(
        {"columns": columns, "rows": rows, "truncated": truncated}, default=str
    )
