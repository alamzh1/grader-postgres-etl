# Этот скрипт реализует ETL-процесс: извлекает данные из API, преобразует их
# к нужному виду, проверяет валидность и загружает в PostgreSQL.

import ast
import hashlib
import json
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal, TypedDict, get_args
from urllib.parse import urlparse

import requests
from dotenv import load_dotenv

# psycopg используется только для работы с PostgreSQL. Импорт вынесен в
# try/except, чтобы скрипт мог сначала сообщить понятную ошибку отсутствующей
# библиотеки вместо внезапного падения при загрузке модуля.
try:
    import psycopg
except ImportError:
    psycopg = None


# Значения по умолчанию используются, если соответствующие параметры отсутствуют
# в файле .env. Даты указаны в формате UTC без часового смещения в строке.
API_DEFAULT_START = "2023-04-01 12:46:47.860798"
API_DEFAULT_END = "2026-06-01 00:00:00.000000"

# API допускает два известных типа попыток. Любое другое значение считается
# некорректным и строка будет пропущена с записью в лог.
AttemptType = Literal["run", "submit"]
VALID_ATTEMPT_TYPES: frozenset[str] = frozenset(get_args(AttemptType))


class RawPassbackParams(TypedDict, total=False):
    """Ожидаемая структура вложенного поля passback_params.

    Любой ключ может отсутствовать или быть пустой строкой — это валидно.
    """
    oauth_consumer_key: str | None
    lis_result_sourcedid: str | None
    lis_outcome_service_url: str | None


class RawRecord(TypedDict, total=False):
    """Ожидаемая структура одной записи ответа API.

    passback_params приходит строкой с Python-словарём (или уже dict).
    is_correct приходит как null / 0 / 1 (допускается и true / false).
    Любое поле может отсутствовать, быть null или пустой строкой.
    """
    lti_user_id: str | None
    passback_params: str | RawPassbackParams | None
    attempt_type: AttemptType | None
    is_correct: bool | int | None
    created_at: str | None


class NormalizedRecord(TypedDict):
    """Строка для вставки в grader_attempts.

    Текстовые поля passback_params: пустое значение хранится как ''.
    Остальные поля: None = NULL (значение неизвестно).
    """
    user_id: str | None
    oauth_consumer_key: str          # пустое значение -> ''
    lis_result_sourcedid: str        # пустое значение -> ''
    lis_outcome_service_url: str     # пустое значение -> ''
    is_correct: bool | None
    attempt_type: AttemptType | None
    created_at: datetime | None
    source_hash: str


class RecordValidationError(ValueError):
    """Запись API не соответствует ожидаемой схеме."""


class GraderETL:
    """Класс хранит настройки и выполняет все этапы загрузки данных."""

    def __init__(self, project_dir: Path):
        # Корневой каталог нужен для поиска файла .env и для относительного
        # расположения каталога с логами независимо от каталога запуска.
        self.project_dir = project_dir

        # python-dotenv читает переменные из .env. Если переменной нет или
        # .env отсутствует, далее используются безопасные значения по умолчанию.
        load_dotenv(project_dir / ".env")

        # Параметры доступа к API передаются на сервер при каждом запросе.
        self.api_url = os.getenv("API_URL", "https://api.itresume.ru/statistics/")
        self.client = os.getenv("API_CLIENT", "Skillfactory")
        self.client_key = os.getenv("API_CLIENT_KEY", "M2MGWS")

        # Диапазон определяет, за какой временной промежуток запросить данные.
        self.start_at = os.getenv("START_AT", API_DEFAULT_START)
        self.end_at = os.getenv("END_AT", API_DEFAULT_END)

        # Таймаут ограничивает время ожидания ответа одного HTTP-запроса.
        # API отвечает медленно (~30 с на пустой запрос + ~30 с на 1000 записей).
        self.timeout = int(os.getenv("REQUEST_TIMEOUT", "180"))

        # Период скачивается окнами: один запрос на весь диапазон в несколько
        # лет упирается в таймаут и держит в памяти весь ответ. Час днём —
        # около 800 записей и ~1 минута ответа API.
        self.window_size = timedelta(hours=float(os.getenv("FETCH_WINDOW_HOURS", "1")))

        # Повторы при сетевых сбоях / 5xx: задержка растёт 5, 10, 20 ... секунд.
        self.fetch_retries = int(os.getenv("FETCH_RETRIES", "3"))
        self.retry_backoff = float(os.getenv("FETCH_RETRY_BACKOFF", "5"))

        # Размер пакета для вставки в БД.
        self.batch_size = int(os.getenv("DB_BATCH_SIZE", "1000"))

        # Относительный LOG_DIR преобразуется в абсолютный путь внутри проекта.
        self.log_dir = Path(os.getenv("LOG_DIR", project_dir / "logs"))
        if not self.log_dir.is_absolute():
            self.log_dir = project_dir / self.log_dir

        # В словаре собраны все параметры psycopg.connect(). Так настройки
        # подключения сосредоточены в одном месте и легко меняются через .env.
        self.db_config = {
            "host": os.getenv("DB_HOST", "localhost"),
            "port": int(os.getenv("DB_PORT", "5432")),
            "dbname": os.getenv("DB_NAME", "grader"),
            "user": os.getenv("DB_USER", "postgres"),
            "password": os.getenv("DB_PASSWORD", ""),
        }

    def configure_logging(self):
        """Настраивает вывод логов в терминал и в текстовый файл."""
        # Каталог создаётся заранее, иначе logging.FileHandler не сможет
        # открыть файл журнала при первом запуске скрипта.
        self.log_dir.mkdir(parents=True, exist_ok=True)

        # Логи считаются устаревшими по времени изменения после трех дней.
        # Именно это условие реализует автоматическую ротацию старых журналов.
        cutoff = datetime.now(timezone.utc) - timedelta(days=3)
        for log_file in self.log_dir.glob("*.log"):
            mtime = datetime.fromtimestamp(log_file.stat().st_mtime, tz=timezone.utc)
            if mtime < cutoff:
                log_file.unlink(missing_ok=True)

        # Имя содержит текущую дату. Повторные запуски в этот же день будут
        # дописывать записи в один и тот же файл, а не создавать новый.
        today = datetime.now().strftime("%Y-%m-%d")
        log_file = self.log_dir / f"grader_{today}.log"

        # logging.basicConfig одновременно добавляет файловый и консольный
        # обработчики. force=True сбрасывает прежнюю настройку логирования,
        # например настройки unittest, если скрипт запускался ими ранее.
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
            handlers=[logging.FileHandler(log_file, encoding="utf-8"), logging.StreamHandler(sys.stdout)],
            force=True,
        )
        logging.info("Log initialized: %s", log_file)

    @staticmethod
    def split_into_windows(start: datetime, end: datetime,
                           step: timedelta) -> list[tuple[datetime, datetime]]:
        """Делит период [start, end) на последовательные окна длиной step.

        Последнее окно обрезается по end. Окна не пересекаются: конец одного
        равен началу следующего (возможный дубль на границе отсечёт source_hash).
        """
        if step <= timedelta(0):
            raise ValueError("Window size must be positive")
        windows: list[tuple[datetime, datetime]] = []
        current = start
        while current < end:
            window_end = min(current + step, end)
            windows.append((current, window_end))
            current = window_end
        return windows

    @staticmethod
    def format_api_datetime(value: datetime) -> str:
        """Формат даты, который принимает API: 'YYYY-MM-DD HH:MM:SS.ffffff' (UTC)."""
        return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")

    def fetch_window(self, start: str, end: str) -> list[Any]:
        """Скачивает одно окно с повторными попытками при сбое.

        Повторяются сетевые ошибки, таймауты, HTTP 5xx и 429. Ошибки клиента
        (4xx, например 403) и некорректный ответ сразу пробрасываются: повтор
        их не исправит.
        """
        params = {
            "client": self.client,
            "client_key": self.client_key,
            "start": start,
            "end": end,
        }

        for attempt in range(1, self.fetch_retries + 1):
            started = time.monotonic()
            try:
                response = requests.get(self.api_url, params=params, timeout=self.timeout)
                if response.status_code >= 500 or response.status_code == 429:
                    raise requests.HTTPError(
                        f"API returned HTTP {response.status_code}", response=response)
            except requests.RequestException as exc:
                if attempt == self.fetch_retries:
                    raise
                delay = self.retry_backoff * 2 ** (attempt - 1)
                logging.warning("Window %s..%s: attempt %d/%d failed (%s), retry in %.0f s",
                                start, end, attempt, self.fetch_retries, exc, delay)
                time.sleep(delay)
                continue

            if not response.ok:
                raise RuntimeError(
                    f"API access error: HTTP {response.status_code} {response.reason}")

            data = response.json()
            # В задании ожидается именно список словарей с попытками студентов.
            if not isinstance(data, list):
                raise ValueError("API response must be a JSON list")

            logging.info("Window %s..%s: received %d records in %.2f seconds",
                         start, end, len(data), time.monotonic() - started)
            return data

        raise AssertionError("unreachable")

    def fetch_data(self) -> list[Any]:
        """Скачивает весь период START_AT..END_AT (по окнам) в один список.

        Удобно для небольших периодов и отладки. Основной запуск (run)
        обрабатывает окна по одному, не держа весь период в памяти.
        """
        data: list[Any] = []
        for start, end in self.windows():
            data.extend(self.fetch_window(start, end))
        return data

    def windows(self) -> list[tuple[str, str]]:
        """Окна загрузки для периода START_AT..END_AT в формате API."""
        start = self.parse_datetime(self.start_at)
        end = self.parse_datetime(self.end_at)
        if start is None or end is None:
            raise ValueError(f"Invalid START_AT/END_AT: {self.start_at!r}, {self.end_at!r}")
        if start >= end:
            raise ValueError(f"START_AT must be earlier than END_AT: {self.start_at} >= {self.end_at}")
        return [(self.format_api_datetime(a), self.format_api_datetime(b))
                for a, b in self.split_into_windows(start, end, self.window_size)]

    @staticmethod
    def parse_datetime(value: object) -> datetime | None:
        """Преобразует строку даты из API в UTC datetime."""
        if not isinstance(value, str) or not value.strip():
            return None

        text = value.strip()

        # Сокращение Z означает UTC; Python требует числовое смещение +00:00.
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"

        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            # Также поддерживаются типичные форматы API с микросекундами и без них.
            for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
                try:
                    parsed = datetime.strptime(text, fmt)
                    break
                except ValueError:
                    continue
            else:
                return None

        # Если часовой пояс не указан, дату следует считать UTC — как требуется
        # сервером API для передаваемых диапазонов.
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)

        return parsed.astimezone(timezone.utc)

    @staticmethod
    def parse_passback(value: object) -> dict[str, Any] | None:
        """Разбирает passback_params в словарь Python."""
        # API уже может прислать dict при внутреннем вызове или тестировании.
        if isinstance(value, dict):
            return value

        if not isinstance(value, str) or not value.strip():
            return None

        try:
            # ast.literal_eval безопасно разбирает Python-подобную строку словаря
            # и не выполняет произвольный код из строки данных.
            result = ast.literal_eval(value)
        except (SyntaxError, ValueError):
            try:
                # Запасной вариант: формат может оказаться стандартным JSON.
                result = json.loads(value)
            except json.JSONDecodeError:
                return None

        return result if isinstance(result, dict) else None

    @staticmethod
    def valid_url(value: object) -> bool:
        """Проверяет, что поле является HTTP или HTTPS адресом."""
        if not isinstance(value, str):
            return False
        parsed = urlparse(value.strip())
        return parsed.scheme in {"http", "https"} and bool(parsed.netloc)

    @staticmethod
    def optional_str(container: dict[str, Any], key: str, source: str) -> str | None:
        """Возвращает строку или None, если поле отсутствует / null / пустое.

        Пустое значение — валидно (API так присылает). Ошибка только если
        тип неверный: число, dict и т.п. не превращаются в строку через str().
        """
        value = container.get(key)
        if value is None:
            return None
        if type(value) is not str:
            raise RecordValidationError(
                f"{source}.{key} must be str or null, got {type(value).__name__}={value!r}")
        value = value.strip()
        return value or None

    @classmethod
    def str_or_empty(cls, container: dict[str, Any], key: str, source: str) -> str:
        """Как optional_str, но пустое / отсутствующее значение -> ''.

        Для текстовых полей, где пустая строка — нормальное значение API.
        """
        return cls.optional_str(container, key, source) or ""

    @staticmethod
    def parse_is_correct(value: object) -> bool | None:
        """Строго приводит is_correct к bool | None.

        Допустимы null / пустая строка, true/false и целые 0/1 (так их
        присылает API). Строки "1", числа 2, 1.0 и т.п. отклоняются.
        """
        if value is None or type(value) is bool:
            return value
        if type(value) is int and value in (0, 1):
            return value == 1
        if type(value) is str and not value.strip():
            return None
        raise RecordValidationError(
            f"is_correct must be null, bool or 0/1, got {type(value).__name__}={value!r}")

    def validate_record(self, record: object) -> NormalizedRecord:
        """Проверяет запись по схеме RawRecord и возвращает NormalizedRecord.

        Пустые / отсутствующие поля допустимы и становятся None (NULL в БД).
        RecordValidationError бросается только при неверном типе или
        заведомо некорректном непустом значении.
        """
        if not isinstance(record, dict):
            raise RecordValidationError(
                f"record must be an object, got {type(record).__name__}")

        # --- Поля верхнего уровня -------------------------------------------
        user_id = self.optional_str(record, "lti_user_id", "record")

        attempt_type = self.optional_str(record, "attempt_type", "record")
        if attempt_type is not None and attempt_type not in VALID_ATTEMPT_TYPES:
            raise RecordValidationError(
                f"attempt_type must be one of {sorted(VALID_ATTEMPT_TYPES)} or empty, got {attempt_type!r}")

        is_correct = self.parse_is_correct(record.get("is_correct"))

        # У run результата быть не может — это противоречие, а не пустое поле.
        if attempt_type == "run" and is_correct is not None:
            raise RecordValidationError("run attempt must have is_correct=null")

        created_at_raw = self.optional_str(record, "created_at", "record")
        created_at = None
        if created_at_raw is not None:
            created_at = self.parse_datetime(created_at_raw)
            if created_at is None:
                raise RecordValidationError(f"created_at has invalid format: {created_at_raw!r}")

        # --- Вложенные passback_params ---------------------------------------
        # Пустой / отсутствующий passback_params допустим: все вложенные поля = None.
        # Непустая, но неразбираемая строка — ошибка.
        raw_passback = record.get("passback_params")
        if raw_passback is None or (isinstance(raw_passback, str) and not raw_passback.strip()):
            passback: dict[str, Any] = {}
        else:
            parsed_passback = self.parse_passback(raw_passback)
            if parsed_passback is None:
                raise RecordValidationError("passback_params is malformed")
            passback = parsed_passback

        oauth_key = self.str_or_empty(passback, "oauth_consumer_key", "passback_params")
        sourcedid = self.str_or_empty(passback, "lis_result_sourcedid", "passback_params")
        outcome_url = self.str_or_empty(passback, "lis_outcome_service_url", "passback_params")
        if outcome_url and not self.valid_url(outcome_url):
            raise RecordValidationError(
                f"lis_outcome_service_url is not a http(s) URL: {outcome_url!r}")

        # SHA-256 формируется из нормализованных данных. Он нужен для защиты от
        # повторной загрузки одной и той же записи при повторном запуске скрипта.
        source_hash = hashlib.sha256(json.dumps({
            "user_id": user_id,
            "oauth_consumer_key": oauth_key,
            "lis_result_sourcedid": sourcedid,
            "lis_outcome_service_url": outcome_url,
            "is_correct": is_correct,
            "attempt_type": attempt_type,
            "created_at": created_at.isoformat() if created_at else None,
        }, sort_keys=True).encode("utf-8")).hexdigest()

        return NormalizedRecord(
            user_id=user_id,
            oauth_consumer_key=oauth_key,
            lis_result_sourcedid=sourcedid,
            lis_outcome_service_url=outcome_url,
            is_correct=is_correct,
            attempt_type=attempt_type,  # type: ignore[typeddict-item]  # проверено выше
            created_at=created_at,
            source_hash=source_hash,
        )

    def normalize_record(self, record: object, index: int) -> NormalizedRecord | None:
        """Возвращает нормализованную запись или None (причина пишется в лог)."""
        try:
            return self.validate_record(record)
        except RecordValidationError as exc:
            logging.warning("Skipping record %d: %s", index, exc)
            return None

    def normalize_data(self, data: list[Any]) -> list[NormalizedRecord]:
        """Обрабатывает весь ответ API и считает пропущенные записи."""
        logging.info("Data processing started: %d raw records", len(data))
        normalized: list[NormalizedRecord] = []
        skipped = 0

        for index, record in enumerate(data, start=1):
            item = self.normalize_record(record, index)
            if item is None:
                skipped += 1
            else:
                normalized.append(item)

        logging.info("Data processing finished: valid=%d, skipped=%d", len(normalized), skipped)

        # submit без результата формально допустим (пустое поле), но в реальных
        # данных API не встречался: у submit всегда 0/1. Такие записи загружаются,
        # а их количество пишется в лог, чтобы аномалию было видно сразу.
        submit_without_result = sum(
            1 for item in normalized if item["attempt_type"] == "submit" and item["is_correct"] is None)
        if submit_without_result:
            logging.warning("Loaded %d submit attempt(s) with is_correct=NULL (unexpected for API data)",
                            submit_without_result)
        return normalized

    CREATE_SCHEMA_SQL = """
        CREATE TABLE IF NOT EXISTS grader_attempts (
            id BIGSERIAL PRIMARY KEY,
            user_id VARCHAR(255),
            oauth_consumer_key VARCHAR(255) NOT NULL DEFAULT '',
            lis_result_sourcedid TEXT NOT NULL DEFAULT '',
            lis_outcome_service_url TEXT NOT NULL DEFAULT '',
            is_correct BOOLEAN,
            attempt_type VARCHAR(20) CHECK (attempt_type IN ('run', 'submit')),
            created_at TIMESTAMPTZ,
            source_hash CHAR(64) NOT NULL UNIQUE
        );
        CREATE INDEX IF NOT EXISTS idx_grader_attempts_created_at
            ON grader_attempts(created_at);
        CREATE INDEX IF NOT EXISTS idx_grader_attempts_user_id
            ON grader_attempts(user_id);
    """

    # Named parameters защищают значения от SQL-инъекции.
    # ON CONFLICT исключает повторную загрузку записи с тем же хэшем.
    INSERT_SQL = """
        INSERT INTO grader_attempts (
            user_id, oauth_consumer_key, lis_result_sourcedid,
            lis_outcome_service_url, is_correct, attempt_type,
            created_at, source_hash
        ) VALUES (
            %(user_id)s, %(oauth_consumer_key)s, %(lis_result_sourcedid)s,
            %(lis_outcome_service_url)s, %(is_correct)s, %(attempt_type)s,
            %(created_at)s, %(source_hash)s
        )
        ON CONFLICT (source_hash) DO NOTHING
    """

    def connect(self):
        if psycopg is None:
            raise RuntimeError("The 'psycopg' package is not installed")
        return psycopg.connect(**self.db_config)

    def ensure_schema(self, connection) -> None:
        """Создаёт таблицу и индексы, если их ещё нет (повторно безопасно)."""
        connection.execute(self.CREATE_SCHEMA_SQL)
        connection.commit()

    def insert_batch(self, connection, records: list[NormalizedRecord]) -> int:
        """Пакетно вставляет записи и возвращает число реально вставленных строк.

        executemany в psycopg 3 отправляет запросы конвейером (pipeline mode):
        без ожидания ответа на каждую строку, что в разы быстрее execute в цикле.
        rowcount после executemany — сумма вставленных строк (дубликаты = 0).
        """
        inserted = 0
        with connection.cursor() as cursor:
            for offset in range(0, len(records), self.batch_size):
                chunk = records[offset:offset + self.batch_size]
                cursor.executemany(self.INSERT_SQL, chunk)
                inserted += max(cursor.rowcount, 0)
        return inserted

    def load_data(self, records: list[NormalizedRecord]) -> int:
        """Создаёт структуру БД и загружает записи одной транзакцией."""
        logging.info("Database fill started: %d records", len(records))
        started = time.monotonic()
        # Контекстный менеджер фиксирует транзакцию при успехе и откатывает при ошибке.
        with self.connect() as connection:
            self.ensure_schema(connection)
            inserted = self.insert_batch(connection, records)
        logging.info("Database fill finished: inserted=%d, duplicates_skipped=%d, elapsed=%.2f seconds",
                     inserted, len(records) - inserted, time.monotonic() - started)
        return inserted

    def run(self) -> int:
        """Загружает период окнами: скачать -> проверить -> вставить -> commit.

        Каждое окно фиксируется отдельной транзакцией, поэтому сбой одного окна
        не откатывает уже загруженные. Окно, которое не удалось скачать после
        всех повторов, пропускается и попадает в итоговый список для перезапуска.
        Ошибка БД останавливает процесс: без базы продолжать бессмысленно.
        """
        try:
            self.configure_logging()
            windows = self.windows()
            logging.info("ETL started: %s to %s, %d window(s) of %s",
                         self.start_at, self.end_at, len(windows), self.window_size)
            started = time.monotonic()
            totals = {"received": 0, "valid": 0, "skipped": 0, "inserted": 0}
            failed: list[tuple[str, str]] = []

            with self.connect() as connection:
                self.ensure_schema(connection)

                for number, (start, end) in enumerate(windows, start=1):
                    try:
                        raw = self.fetch_window(start, end)
                    except Exception as exc:
                        logging.error("Window %d/%d %s..%s failed, skipped: %s",
                                      number, len(windows), start, end, exc)
                        failed.append((start, end))
                        continue

                    normalized = self.normalize_data(raw)
                    try:
                        inserted = self.insert_batch(connection, normalized)
                        connection.commit()
                    except Exception:
                        logging.error("Database error in window %d/%d %s..%s; windows before it are "
                                      "saved, restart with START_AT=%s", number, len(windows), start, end, start)
                        raise

                    totals["received"] += len(raw)
                    totals["valid"] += len(normalized)
                    totals["skipped"] += len(raw) - len(normalized)
                    totals["inserted"] += inserted
                    logging.info("Window %d/%d done: inserted=%d, duplicates_skipped=%d",
                                 number, len(windows), inserted, len(normalized) - inserted)

            logging.info("ETL totals: received=%d, valid=%d, skipped=%d, inserted=%d, "
                         "duplicates_skipped=%d, elapsed=%.2f seconds",
                         totals["received"], totals["valid"], totals["skipped"], totals["inserted"],
                         totals["valid"] - totals["inserted"], time.monotonic() - started)

            if failed:
                logging.error("ETL finished with %d failed window(s). To reload, run again with "
                              "START_AT/END_AT set to each range below:", len(failed))
                for start, end in failed:
                    logging.error("  START_AT=%s  END_AT=%s", start, end)
                return 1

            logging.info("ETL process completed successfully")
            return 0
        except Exception as exc:
            # logging.exception сохраняет traceback и помогает понять место сбоя.
            logging.exception("ETL process failed: %s", exc)
            return 1


if __name__ == "__main__":
    # Вычисляем корень проекта относительно этого файла, чтобы он работал даже
    # после запуска из терминала с другим текущим каталогом.
    project_dir = Path(__file__).resolve().parent.parent
    raise SystemExit(GraderETL(project_dir).run())
