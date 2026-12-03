-- Один PostgreSQL, отдельная схема на сервис. Межсервисных JOIN и ключей нет.
-- Файлы выполняются по порядку имён при первом старте контейнера.

CREATE SCHEMA booking;
CREATE SCHEMA payments;
CREATE SCHEMA events;
CREATE SCHEMA waitlist;
CREATE SCHEMA ticketing;
CREATE SCHEMA notifications;
CREATE SCHEMA gateway;  -- «внешняя» система: имитатор платёжного провайдера

-- Outbox и блокировка relay: одинаковые у всех сервисов, которые публикуют.
CREATE FUNCTION public.create_outbox(s text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE format('CREATE TABLE %I.outbox (
      id           bigserial PRIMARY KEY,
      message_id   uuid NOT NULL UNIQUE,
      routing_key  text NOT NULL,
      aggregate_id uuid NOT NULL,
      body         jsonb NOT NULL,
      created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
      sent_at      timestamptz,
      sent_by      text)', s);
  EXECUTE format('CREATE INDEX outbox_unsent ON %I.outbox (id) WHERE sent_at IS NULL', s);
  EXECUTE format('CREATE TABLE %I.distlock (
      key text PRIMARY KEY, owner text, expiration_time timestamptz)', s);
END $$;

-- Отметки об обработанных сообщениях (processed). У Waitlist вместо неё полный inbox.
CREATE FUNCTION public.create_processed_inbox(s text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE format('CREATE TABLE %I.inbox (
      message_id   uuid PRIMARY KEY,
      processed_at timestamptz NOT NULL DEFAULT clock_timestamp())', s);
END $$;

-- Результаты HTTP-запросов с Idempotency-Key.
CREATE FUNCTION public.create_idempotency(s text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE format('CREATE TABLE %I.idempotency (
      user_id      text NOT NULL,
      operation    text NOT NULL,
      key          text NOT NULL,
      request_hash text NOT NULL,
      status_code  int,
      response     text,
      created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
      PRIMARY KEY (user_id, operation, key))', s);
END $$;
