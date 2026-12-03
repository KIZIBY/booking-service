-- Waitlist: очереди ожидания по секциям, заявки, предложения, пул ожидающих мест
-- и полный inbox (порядок сообщений по мероприятию).
SELECT create_outbox('waitlist');
SELECT create_idempotency('waitlist');

-- Очередь секции. Создаётся по TicketSalesOpened, закрывается по TicketSalesClosed.
-- Строка очереди служит блокировкой: всё, что меняет заявки, предложения и пул
-- секции, сначала берёт её FOR UPDATE (порядок: queues -> entries -> offers -> pool).
CREATE TABLE waitlist.queues (
    event_id uuid NOT NULL,
    section  text NOT NULL,
    closed   bool NOT NULL DEFAULT false,
    PRIMARY KEY (event_id, section)
);

CREATE TABLE waitlist.entries (
    entry_id  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id  uuid NOT NULL,
    section   text NOT NULL,
    user_id   text NOT NULL,
    seats     int  NOT NULL CHECK (seats BETWEEN 1 AND 6),
    state     text NOT NULL DEFAULT 'WAITING'
              CHECK (state IN ('WAITING', 'OFFERED', 'ACCEPTED', 'EXPIRED')),
    joined_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (event_id, section) REFERENCES waitlist.queues
);
-- Одна активная заявка пользователя на очередь.
CREATE UNIQUE INDEX entries_active ON waitlist.entries (event_id, section, user_id)
    WHERE state IN ('WAITING', 'OFFERED');
-- Голова очереди FIFO.
CREATE INDEX entries_waiting ON waitlist.entries (event_id, section, joined_at, entry_id)
    WHERE state = 'WAITING';
CREATE INDEX entries_user ON waitlist.entries (user_id, joined_at DESC, entry_id DESC);

CREATE TABLE waitlist.offers (
    offer_id   uuid PRIMARY KEY,
    entry_id   uuid NOT NULL REFERENCES waitlist.entries,
    event_id   uuid NOT NULL,
    section    text NOT NULL,
    user_id    text NOT NULL,
    seat_ids   uuid[] NOT NULL,
    seats      jsonb NOT NULL,  -- [{seat_id, handoff_id}]
    booking_id uuid,
    status     text NOT NULL
               CHECK (status IN ('HOLD_REQUESTED', 'OFFERED', 'ACCEPTED', 'EXPIRED', 'REJECTED', 'LAPSED')),
    expires_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- Не больше одного незавершённого предложения на заявку.
CREATE UNIQUE INDEX offers_active ON waitlist.offers (entry_id)
    WHERE status IN ('HOLD_REQUESTED', 'OFFERED');
CREATE INDEX offers_entry ON waitlist.offers (entry_id, created_at DESC);
CREATE INDEX offers_user ON waitlist.offers (user_id, created_at DESC, offer_id DESC);

-- Места в WAITLIST_PENDING, переданные очереди и ещё никому не предложенные.
CREATE TABLE waitlist.pool (
    event_id   uuid NOT NULL,
    section    text NOT NULL,
    seat_id    uuid NOT NULL,
    handoff_id uuid NOT NULL,
    added_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (event_id, seat_id)
);
CREATE INDEX pool_section ON waitlist.pool (event_id, section, seat_id);

-- Полный inbox: receiver только сохраняет, workers применяют по порядку id
-- внутри мероприятия (aggregate_key = event_id).
CREATE TABLE waitlist.inbox (
    id              bigserial PRIMARY KEY,
    message_id      uuid NOT NULL UNIQUE,
    type            text NOT NULL,
    aggregate_key   uuid NOT NULL,
    payload         jsonb NOT NULL,
    status          text NOT NULL DEFAULT 'NEW' CHECK (status IN ('NEW', 'DONE', 'DEAD')),
    attempts        int  NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_error      text,
    received_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- Есть ли незавершённое сообщение раньше по тому же мероприятию (NOT EXISTS в захвате).
CREATE INDEX inbox_pending ON waitlist.inbox (aggregate_key, id) WHERE status <> 'DONE';
-- Готовые к обработке.
CREATE INDEX inbox_ready ON waitlist.inbox (next_attempt_at, id) WHERE status = 'NEW';
