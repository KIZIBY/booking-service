-- Ticketing: ворота брони, билеты, проходы.
SELECT create_outbox('ticketing');
SELECT create_processed_inbox('ticketing');

-- Ворота брони. Блокировка этой строки упорядочивает выпуск билетов,
-- аннулирование и проход: возврат и проход не могут случиться оба.
-- CHECK на «ANNULLED и checked_in вместе» нет намеренно: он сам упорядочил бы
-- две записи в ворота, и режим GATE_LOCK=off не показал бы гонку.
CREATE TABLE ticketing.booking_gates (
    booking_id uuid PRIMARY KEY,
    event_id   uuid NOT NULL,
    state      text NOT NULL DEFAULT 'OPEN' CHECK (state IN ('OPEN', 'ANNULLED')),
    checked_in bool NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Билет на место брони. (booking_id, seat_id) и есть item_id документа:
-- повторный выпуск по той же брони второго билета на место не создаст.
-- version растёт на каждом переходе (USED, CANCELLED) и уходит в aggregate_version.
CREATE TABLE ticketing.tickets (
    ticket_id  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    booking_id uuid NOT NULL REFERENCES ticketing.booking_gates,
    seat_id    uuid NOT NULL,
    event_id   uuid NOT NULL,
    user_id    text NOT NULL,
    token_hash text NOT NULL UNIQUE,  -- sha256 от QR-токена, сам токен не хранится
    state      text NOT NULL DEFAULT 'VALID' CHECK (state IN ('VALID', 'USED', 'CANCELLED')),
    version    bigint NOT NULL DEFAULT 1,
    issued_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (booking_id, seat_id)
);

-- Проход по билету: не больше одного на билет.
CREATE TABLE ticketing.checkins (
    ticket_id     uuid NOT NULL UNIQUE REFERENCES ticketing.tickets,
    booking_id    uuid NOT NULL,
    checked_in_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
