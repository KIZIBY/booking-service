-- Имитатор платёжного провайдера. Это «чужая» система: её таблица нужна
-- хаос-тесту, чтобы проверить, сколько раз реально списали деньги.

CREATE TABLE gateway.operations (
    id         bigserial PRIMARY KEY,
    key        text UNIQUE,
    kind       text NOT NULL,
    payment_id uuid NOT NULL,
    booking_id uuid NOT NULL,
    amount     bigint NOT NULL
);
