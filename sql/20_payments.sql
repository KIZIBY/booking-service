-- Payments: попытки оплаты, возвраты, отметки об обработке команд.
SELECT create_outbox('payments');

CREATE TABLE payments.payments (
    payment_id uuid PRIMARY KEY,
    booking_id uuid NOT NULL,
    amount     bigint NOT NULL,
    status     text NOT NULL CHECK (status IN ('PENDING','SUCCEEDED','FAILED'))
);
CREATE TABLE payments.refunds (
    payment_id uuid PRIMARY KEY REFERENCES payments.payments,
    amount     bigint NOT NULL
);
CREATE TABLE payments.inbox (
    message_id   uuid PRIMARY KEY,
    status       text NOT NULL CHECK (status IN ('IN_PROGRESS','DONE')),
    locked_until timestamptz NOT NULL
);
