-- Events: мероприятия, шаблон зала и проекция состояния продаж для каталога.
SELECT create_outbox('events');
SELECT create_processed_inbox('events');
SELECT create_idempotency('events');

CREATE TABLE events.events (
    event_id      uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    organizer_id  text NOT NULL,
    title         text NOT NULL,
    venue         text NOT NULL,
    starts_at     timestamptz NOT NULL,
    hall          jsonb NOT NULL,  -- {sections: [{name, rows, seats_per_row, price}]}
    state         text NOT NULL DEFAULT 'DRAFT' CHECK (state IN ('DRAFT', 'PUBLISHED')),
    version       bigint NOT NULL DEFAULT 1,
    -- Проекция продаж из Booking. Версия у каждой группы полей своя: квота и
    -- состояние продаж приходят разными сообщениями с общим счётчиком версий,
    -- и запоздавшая квота не должна отбрасываться из-за более нового открытия.
    sales_state   text NOT NULL DEFAULT 'NOT_OPENED'
                  CHECK (sales_state IN ('NOT_OPENED', 'OPEN', 'CLOSED')),
    quota         int,
    capacity      int NOT NULL CHECK (capacity > 0),
    sales_version bigint NOT NULL DEFAULT 0,  -- последнее применённое TicketSalesOpened/Closed
    quota_version bigint NOT NULL DEFAULT 0,  -- последнее применённое TicketQuotaSet
    created_at    timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- Каталог: опубликованные по дате начала.
CREATE INDEX events_catalog ON events.events (starts_at, event_id) WHERE state = 'PUBLISHED';
