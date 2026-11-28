-- Таблица хранения нормализованных попыток студентов из API грейдера.
-- Таблица создаётся один раз: IF NOT EXISTS позволяет повторно запускать скрипт.
CREATE TABLE IF NOT EXISTS grader_attempts (
    -- Автоматический числовой первичный ключ каждой строки.
    id BIGSERIAL PRIMARY KEY,

    -- Идентификатор пользователя из поля lti_user_id ответа API.
    user_id VARCHAR(255),

    -- Уникальный ключ клиента из вложенного поля passback_params.
    oauth_consumer_key VARCHAR(255) NOT NULL DEFAULT '',

    -- Ссылка на блок задачи внутри ЛМС. TEXT подходит для длинного идентификатора.
    lis_result_sourcedid TEXT NOT NULL DEFAULT '',

    -- Адрес в ЛМС, куда передаётся итоговая оценка попытки.
    lis_outcome_service_url TEXT NOT NULL DEFAULT '',

    -- true или false для submit; NULL для run-попытки запуска кода.
    is_correct BOOLEAN,

    -- Допустимы только два типа попытки: run и submit.
    attempt_type VARCHAR(20) CHECK (attempt_type IN ('run', 'submit')),

    -- Дата попытки с сохранением часового пояса.
    created_at TIMESTAMPTZ,

    -- SHA-256-хэш нормализованной записи. UNIQUE предотвращает загрузку дубликатов.
    source_hash CHAR(64) NOT NULL UNIQUE
);

-- Индекс ускоряет выборки и сортировку попыток по времени.
CREATE INDEX IF NOT EXISTS idx_grader_attempts_created_at
    ON grader_attempts(created_at);

-- Индекс ускоряет выборку всех попыток конкретного пользователя.
CREATE INDEX IF NOT EXISTS idx_grader_attempts_user_id
    ON grader_attempts(user_id);
