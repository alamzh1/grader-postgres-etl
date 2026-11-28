# Грейдер: PostgreSQL ETL

Скрипт скачивает статистику из API Skillfactory/ITResume, валидирует данные, сохраняет лог и загружает уникальные попытки в PostgreSQL.

## Быстрый запуск

```bash
cd /Users/a123/Desktop/Грейдер
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Заполните параметры PostgreSQL в `.env`, создайте базу данных PostgreSQL и запустите:

```bash
python src/main.py
```

Логи сохраняются в `logs/grader_YYYY-MM-DD.log`. При запуске удаляются логи старше трех дней.

## Проверка без базы данных

```bash
python -m unittest -v
```

SQL-схема находится в `schema.sql`. Скрипт также создаёт таблицу автоматически при наличии подключения к PostgreSQL.

## Миграции

Если таблица `grader_attempts` уже создана старой версией скрипта, примените миграцию один раз:

```bash
python migrate.py migrations/001_empty_strings_and_nullable.sql
```

## Поведение валидации

- Пустые или отсутствующие поля валидны:
  - текстовые поля `passback_params` (`oauth_consumer_key`, `lis_result_sourcedid`, `lis_outcome_service_url`) сохраняются как `''`;
  - `lti_user_id`, `attempt_type`, `is_correct`, `created_at` сохраняются как `NULL`.
- Типы проверяются строго, без неявных преобразований. `is_correct` принимает только `null`, `true`/`false` или `0`/`1`.
- Запись пропускается (с причиной в логе), если:
  - у поля неверный тип;
  - `attempt_type` не `run`/`submit`;
  - некорректна дата или URL;
  - не разбирается `passback_params`;
  - у `run` непустой `is_correct`.
- Повторная загрузка той же записи пропускается по уникальному SHA-256 хэшу нормализованных данных.
