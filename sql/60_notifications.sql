-- Notifications (заглушка): отправленные уведомления, отметки об обработке сообщений.
SELECT create_processed_inbox('notifications');

-- «Отправка» = строка здесь. message_id уникален: одно уведомление на сообщение.
CREATE TABLE notifications.sent (
    id         bigserial PRIMARY KEY,
    message_id uuid NOT NULL UNIQUE,
    kind       text NOT NULL CHECK (kind IN ('offer','offer_expired','tickets')),
    user_id    text NOT NULL,
    payload    jsonb NOT NULL,
    sent_at    timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- GET /notifications: уведомления пользователя, новые сверху.
CREATE INDEX sent_user_recent ON notifications.sent (user_id, sent_at DESC, id DESC);
