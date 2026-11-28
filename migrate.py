# Применяет SQL-миграцию к БД из .env без установленного psql.
# Запуск: python migrate.py migrations/001_empty_strings_and_nullable.sql

import sys
from pathlib import Path

import psycopg

from src.main import GraderETL


def main() -> int:
    if len(sys.argv) != 2:
        print("Usage: python migrate.py <file.sql>")
        return 1

    sql_file = Path(sys.argv[1])
    sql = sql_file.read_text(encoding="utf-8")

    # Настройки подключения берутся так же, как в ETL (из .env).
    db_config = GraderETL(Path(__file__).resolve().parent).db_config

    # BEGIN/COMMIT внутри файла выполнят всё одной транзакцией:
    # при ошибке ни одно изменение не применится.
    with psycopg.connect(**db_config, autocommit=True) as connection:
        connection.execute(sql)

        print(f"Applied: {sql_file}")
        rows = connection.execute("""
            SELECT column_name, is_nullable, column_default
            FROM information_schema.columns
            WHERE table_name = 'grader_attempts'
            ORDER BY ordinal_position
        """).fetchall()
        for name, nullable, default in rows:
            print(f"  {name:25} nullable={nullable:3} default={default}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
