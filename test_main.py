# Модуль содержит минимальные unit-тесты для проверки нормализации и валидации
# записей ETL-проекта. Сетевые запросы и реальная база PostgreSQL здесь не нужны.

import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import requests

from src.main import GraderETL


class GraderETLTests(unittest.TestCase):
    """Набор тестов для метода normalize_record()."""

    @classmethod
    def setUpClass(cls):
        # Экземпляр создаётся один раз для всех тестов класса. Корневой каталог
        # передаётся, чтобы конфиг считывался так же, как при реальном запуске.
        cls.etl = GraderETL(Path(__file__).resolve().parent)

    def valid_record(self, **changes):
        """Создаёт базовый корректный ответ API для тестирования."""
        # В passback_params строка имитирует вложенный словарь реального API.
        record = {
            "lti_user_id": "user-123",
            "passback_params": "{'oauth_consumer_key': 'token', 'lis_result_sourcedid': 'course:block-1', 'lis_outcome_service_url': 'https://lms.example/grade'}",
            "is_correct": True,
            "attempt_type": "submit",
            "created_at": "2026-05-31 09:16:30.117858",
        }

        # Параметры changes заменяют отдельные поля базовой записи. Это позволяет
        # переиспользовать функцию для проверки различных ошибочных сценариев.
        record.update(changes)
        return record

    def test_valid_submit_record_is_normalized(self):
        """Корректная submit-запись должна успешно преобразоваться."""
        result = self.etl.normalize_record(self.valid_record(), 1)

        # assertIsNotNone проверяет, что запись не была пропущена валидатором.
        self.assertIsNotNone(result)

        # Проверяем два ключевых поля нормализованного словаря.
        self.assertEqual(result["user_id"], "user-123")
        self.assertTrue(result["is_correct"])

    def test_run_must_have_null_result(self):
        """Для run попытки поле is_correct должно быть null, а не True."""
        result = self.etl.normalize_record(
            self.valid_record(attempt_type="run", is_correct=True),
            1,
        )

        # В случае несовместимого типа попытки и результата запись невалидна.
        self.assertIsNone(result)

    def test_malformed_passback_is_rejected(self):
        """Повреждённая строка passback_params не должна попасть в обработку БД."""
        result = self.etl.normalize_record(
            self.valid_record(passback_params="not a dict"),
            1,
        )

        # Метод должен распознать строку как несловарный или некорректный формат
        # и вернуть None, а причину ошибки записать в лог.
        self.assertIsNone(result)

    def test_invalid_outcome_url_is_rejected(self):
        """URL для передачи оценки должен быть валидным HTTP или HTTPS адресом."""
        record = self.valid_record()

        # Меняем только поле lis_outcome_service_url, чтобы оставить остальные
        # данные базовой записи корректными и изолировать одну ошибку.
        record["passback_params"] = "{'oauth_consumer_key': 'token', 'lis_result_sourcedid': 'course:block-1', 'lis_outcome_service_url': 'not-a-url'}"

        # Проверяем результат именно этого сценария валидации URL.
        self.assertIsNone(self.etl.normalize_record(record, 1))

    def test_submit_without_result_is_loaded_with_warning(self):
        """submit с is_correct=null загружается, но попадает в предупреждение лога."""
        with self.assertLogs(level="WARNING") as logs:
            result = self.etl.normalize_data([self.valid_record(is_correct=None)])
        self.assertEqual(len(result), 1)
        self.assertIsNone(result[0]["is_correct"])
        self.assertIn("is_correct=NULL", logs.output[0])


class WindowTests(unittest.TestCase):
    """Разбиение периода на окна загрузки."""

    def test_period_is_split_without_gaps_and_overlaps(self):
        start = datetime(2023, 4, 1, 0, 0, tzinfo=timezone.utc)
        end = datetime(2023, 4, 1, 2, 30, tzinfo=timezone.utc)
        windows = GraderETL.split_into_windows(start, end, timedelta(hours=1))

        self.assertEqual(len(windows), 3)
        self.assertEqual(windows[0][0], start)
        self.assertEqual(windows[-1][1], end)  # последнее окно обрезано по end
        for (_, prev_end), (next_start, _) in zip(windows, windows[1:]):
            self.assertEqual(prev_end, next_start)

    def test_windows_use_api_datetime_format(self):
        etl = GraderETL(Path(__file__).resolve().parent)
        etl.start_at, etl.end_at = "2023-04-01 12:46:47.860798", "2023-04-01 12:47:47.860798"
        self.assertEqual(etl.windows(), [("2023-04-01 12:46:47.860798", "2023-04-01 12:47:47.860798")])

    def test_start_after_end_is_rejected(self):
        etl = GraderETL(Path(__file__).resolve().parent)
        etl.start_at, etl.end_at = "2024-01-02 00:00:00", "2024-01-01 00:00:00"
        with self.assertRaises(ValueError):
            etl.windows()


class FetchRetryTests(unittest.TestCase):
    """Повторные попытки скачивания окна."""

    def setUp(self):
        self.etl = GraderETL(Path(__file__).resolve().parent)
        self.etl.fetch_retries = 3
        self.etl.retry_backoff = 0

    @staticmethod
    def response(status, payload=None):
        resp = mock.Mock(status_code=status, ok=200 <= status < 300, reason="test")
        resp.json.return_value = payload
        return resp

    def test_retries_after_timeout_and_server_error(self):
        side_effect = [requests.Timeout("slow"), self.response(503), self.response(200, [{"a": 1}])]
        with mock.patch("src.main.requests.get", side_effect=side_effect) as get, \
                self.assertLogs(level="WARNING"):
            data = self.etl.fetch_window("s", "e")
        self.assertEqual(data, [{"a": 1}])
        self.assertEqual(get.call_count, 3)

    def test_gives_up_after_all_retries(self):
        with mock.patch("src.main.requests.get", side_effect=requests.Timeout("slow")) as get, \
                self.assertLogs(level="WARNING"):
            with self.assertRaises(requests.Timeout):
                self.etl.fetch_window("s", "e")
        self.assertEqual(get.call_count, 3)

    def test_client_error_is_not_retried(self):
        with mock.patch("src.main.requests.get", return_value=self.response(403)) as get:
            with self.assertRaises(RuntimeError):
                self.etl.fetch_window("s", "e")
        self.assertEqual(get.call_count, 1)


class BatchInsertTests(unittest.TestCase):
    """Пакетная вставка через executemany."""

    def test_records_are_inserted_in_chunks(self):
        etl = GraderETL(Path(__file__).resolve().parent)
        etl.batch_size = 2
        records = [{"n": i} for i in range(5)]

        cursor = mock.MagicMock()
        cursor.rowcount = 2
        connection = mock.MagicMock()
        connection.cursor.return_value.__enter__.return_value = cursor

        inserted = etl.insert_batch(connection, records)

        chunks = [c.args[1] for c in cursor.executemany.call_args_list]
        self.assertEqual(chunks, [records[0:2], records[2:4], records[4:5]])
        self.assertEqual(inserted, 6)  # rowcount=2 на каждый из трёх пакетов


if __name__ == "__main__":
    # Позволяет запустить все тесты прямо из терминала командой python test_main.py.
    unittest.main()
