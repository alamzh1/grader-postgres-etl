# Модуль содержит минимальные unit-тесты для проверки нормализации и валидации
# записей ETL-проекта. Сетевые запросы и реальная база PostgreSQL здесь не нужны.

import unittest
from pathlib import Path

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


if __name__ == "__main__":
    # Позволяет запустить все тесты прямо из терминала командой python test_main.py.
    unittest.main()
