-- Booking: продаваемые места, квота, продажи, брони, отмены.
SELECT create_outbox('booking');
SELECT create_processed_inbox('booking');
SELECT create_idempotency('booking');

-- Состояние продаж мероприятия. Создаётся по EventPublished.
CREATE TABLE booking.sale_events (
    event_id    uuid PRIMARY KEY,
    title       text NOT NULL,
    starts_at   timestamptz NOT NULL,
    sales_state text NOT NULL DEFAULT 'NOT_OPENED'
                CHECK (sales_state IN ('NOT_OPENED', 'OPEN', 'CLOSED')),
    capacity    int NOT NULL,
    quota       int NOT NULL DEFAULT 0 CHECK (quota >= 0 AND quota <= capacity),
    version     bigint NOT NULL DEFAULT 1
);

CREATE TABLE booking.bookings (
    booking_id      uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id         text NOT NULL,
    event_id        uuid NOT NULL REFERENCES booking.sale_events,
    state           text NOT NULL CHECK (state IN ('OFFERED', 'PENDING_PAYMENT', 'CONFIRMED',
                                                    'CANCELLED', 'EXPIRED', 'REFUNDING', 'REFUNDED')),
    amount          bigint NOT NULL CHECK (amount > 0),
    payment_id      uuid,
    source_offer_id uuid UNIQUE,  -- бронь по предложению очереди: вторую по тому же offer_id не создать
    version         bigint NOT NULL DEFAULT 1,
    expires_at      timestamptz NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX ON booking.bookings (user_id, created_at DESC, booking_id DESC);
CREATE INDEX ON booking.bookings (expires_at, booking_id) WHERE state IN ('OFFERED', 'PENDING_PAYMENT');

-- Места. HELD и SOLD принадлежат брони, WAITLIST_PENDING ждёт решения очереди.
CREATE TABLE booking.event_seats (
    event_id   uuid NOT NULL REFERENCES booking.sale_events,
    seat_id    uuid NOT NULL,
    section    text NOT NULL,
    row_label  int  NOT NULL,
    seat_no    int  NOT NULL,
    price      bigint NOT NULL CHECK (price > 0),
    state      text NOT NULL DEFAULT 'BLOCKED'
               CHECK (state IN ('FREE', 'HELD', 'SOLD', 'BLOCKED', 'WAITLIST_PENDING')),
    booking_id uuid REFERENCES booking.bookings,
    handoff_id uuid,
    PRIMARY KEY (event_id, seat_id),
    UNIQUE (event_id, section, row_label, seat_no),
    CHECK ((state IN ('HELD', 'SOLD')) = (booking_id IS NOT NULL)),
    CHECK ((state = 'WAITLIST_PENDING') = (handoff_id IS NOT NULL))
);
CREATE INDEX ON booking.event_seats (booking_id);

CREATE TABLE booking.booking_items (
    booking_id uuid NOT NULL REFERENCES booking.bookings,
    seat_id    uuid NOT NULL,
    price      bigint NOT NULL,
    UNIQUE (booking_id, seat_id)
);

-- Полный возврат оплаченной брони: сага Booking -> Ticketing -> Payments.
CREATE TABLE booking.cancellations (
    cancellation_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    booking_id      uuid NOT NULL REFERENCES booking.bookings,
    state           text NOT NULL CHECK (state IN ('ANNUL_REQUESTED', 'REFUND_REQUESTED', 'DONE', 'REJECTED')),
    reason          text,
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- Не больше одного незавершённого или успешного возврата на бронь.
CREATE UNIQUE INDEX ON booking.cancellations (booking_id) WHERE state <> 'REJECTED';
