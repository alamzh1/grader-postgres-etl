-- Разовая миграция существующей таблицы grader_attempts.
-- Запуск: psql -d grader -f migrations/001_empty_strings_and_nullable.sql
BEGIN;

-- Поля, которые могут быть неизвестны, допускают NULL.
ALTER TABLE grader_attempts
    ALTER COLUMN user_id DROP NOT NULL,
    ALTER COLUMN attempt_type DROP NOT NULL,
    ALTER COLUMN created_at DROP NOT NULL;

-- Текстовые поля passback_params: пустое значение хранится как ''.
UPDATE grader_attempts SET oauth_consumer_key = ''      WHERE oauth_consumer_key IS NULL;
UPDATE grader_attempts SET lis_result_sourcedid = ''    WHERE lis_result_sourcedid IS NULL;
UPDATE grader_attempts SET lis_outcome_service_url = '' WHERE lis_outcome_service_url IS NULL;

ALTER TABLE grader_attempts
    ALTER COLUMN oauth_consumer_key SET DEFAULT '',
    ALTER COLUMN oauth_consumer_key SET NOT NULL,
    ALTER COLUMN lis_result_sourcedid SET DEFAULT '',
    ALTER COLUMN lis_result_sourcedid SET NOT NULL,
    ALTER COLUMN lis_outcome_service_url SET DEFAULT '',
    ALTER COLUMN lis_outcome_service_url SET NOT NULL;

COMMIT;
