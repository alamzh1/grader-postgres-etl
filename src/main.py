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
        self.timeout = int(os.getenv("REQUEST_TIMEOUT", "60"))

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

    def fetch_data(self) -> list[Any]:
        """Скачивает данные из API одним простым GET-запросом."""

        # requests автоматически добавит эти параметры к адресу API в виде
        # ?client=Skillfactory&client_key=M2MGWS&start=...&end=...
        params = {
            "client": self.client,
            "client_key": self.client_key,
            "start": self.start_at,
            "end": self.end_at,
        }

        logging.info("Data download started: %s to %s", self.start_at, self.end_at)
        started = time.monotonic()

        try:
            # timeout не даст скрипту ждать ответ API бесконечно.
            response = requests.get(
                self.api_url,
                params=params,
                timeout=self.timeout,
            )
        except requests.RequestException as exc:
            # Ошибка сети или таймаут попадут в лог целиком с именем исключения.
            logging.error("API connection error: %s", exc)
            raise

        # Сначала проверяем HTTP-статус. Например, 403 означает запрет доступа.
        if not response.ok:
            logging.error(
                "API access error: status_code=%s, reason=%s",
                response.status_code,
                response.reason,
            )
            raise RuntimeError(f"API returned HTTP {response.status_code}")

        try:
            data = response.json()
        except requests.JSONDecodeError as exc:
            logging.error("API returned invalid JSON: %s", exc)
            raise

        # В задании ожидается именно список словарей с попытками студентов.
        if not isinstance(data, list):
            raise ValueError("API response must be a JSON list")

        elapsed = time.monotonic() - started
        logging.info(
            "Data download finished: received %d records in %.2f seconds",
            len(data),
            elapsed,
        )
        return data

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
        return normalized

    def load_data(self, records: list[NormalizedRecord]) -> int:
        """Создаёт структуру БД и загружает нормализованные записи."""
        if psycopg is None:
            raise RuntimeError("The 'psycopg' package is not installed")

        logging.info("Database fill started: %d records", len(records))
        started = time.monotonic()
        inserted = 0

        # Контекстное управление connection автоматически фиксирует транзакцию
        # при успешном выходе и откатывает изменения при исключении.
        with psycopg.connect(**self.db_config) as connection:
            with connection.cursor() as cursor:
                # CREATE TABLE IF NOT EXISTS делает повторный запуск безопасным:
                # существующая таблица не создаётся заново.
                cursor.execute("""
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
                """)

                # Named parameters защищают значения от SQL-инъекции и упрощают
                # сопоставление словарей с колонками через ключи %(name)s.
                insert_sql = """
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

                # ON CONFLICT исключает повторную загрузку записи с тем же хэшом.
                # cursor.rowcount будет равен 1 для вставки и 0 для дубликата.
                for record in records:
                    cursor.execute(insert_sql, record)
                    inserted += cursor.rowcount

        elapsed = time.monotonic() - started
        logging.info("Database fill finished: inserted=%d, duplicates_skipped=%d, elapsed=%.2f seconds",
                     inserted, len(records) - inserted, elapsed)
        return inserted

    def run(self):
        """Организует последовательность ETL-этапов и обработку ошибок."""
        try:
            self.configure_logging()
            raw = self.fetch_data()
            normalized = self.normalize_data(raw)
            self.load_data(normalized)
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
