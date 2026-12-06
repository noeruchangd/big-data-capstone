import os
import sys
from pathlib import Path
from dotenv import load_dotenv
import mysql.connector

load_dotenv()

_REQUIRED_ENV_VARS = [
    "MYSQL_HOST",
    "MYSQL_PORT",
    "MYSQL_DATABASE",
    "MYSQL_USER",
    "MYSQL_PASSWORD",
]


def _validate_env():
    missing = [k for k in _REQUIRED_ENV_VARS if not os.environ.get(k)]
    if missing:
        raise RuntimeError(f"Missing required environment variables: {', '.join(missing)}")


_validate_env()


def split_sql_statements(sql_text: str) -> list[str]:
    """Split SQL script into statements"""
    lines = []
    in_block_comment = False

    for line in sql_text.splitlines():
        stripped = line.strip()

        if in_block_comment:
            if "*/" in stripped:
                in_block_comment = False
            continue

        if stripped.startswith("/*"):
            if "*/" not in stripped:
                in_block_comment = True
            continue

        if not stripped or stripped.startswith("--"):
            continue

        lines.append(line)

    cleaned_sql = "\n".join(lines)
    return [stmt.strip() for stmt in cleaned_sql.split(";") if stmt.strip()]


def run_sql_file(cursor, sql_path: Path) -> None:
    if not sql_path.exists():
        raise FileNotFoundError(f"SQL file not found: {sql_path}")

    print(f"Running {sql_path}...")
    sql_content = sql_path.read_text(encoding="utf-8")
    statements = split_sql_statements(sql_content)

    for statement in statements:
        cursor.execute(statement)
        # Consume any result set (e.g., from SELECT/SHOW) if present
        if cursor.with_rows:
            cursor.fetchall()

    print(f"Finished {sql_path} ({len(statements)} statements executed).")


def main() -> None:
    base_dir = Path(__file__).resolve().parent
    schema_file = Path(sys.argv[1]) if len(sys.argv) > 1 else base_dir / "schema.sql"
    seed_file = Path(sys.argv[2]) if len(sys.argv) > 2 else base_dir / "seed.sql"

    conn = mysql.connector.connect(
        host=os.environ["MYSQL_HOST"],
        port=int(os.environ["MYSQL_PORT"]),
        database=os.environ["MYSQL_DATABASE"],
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
    )

    try:
        cursor = conn.cursor()
        run_sql_file(cursor, schema_file)
        conn.commit()

        run_sql_file(cursor, seed_file)
        conn.commit()

        print("Both schema.sql and seed.sql ran successfully.")
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    main()