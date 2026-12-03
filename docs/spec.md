# Спецификация сервисов и контрактов

Рабочий документ для реализации. Источник требований: документ проекта «Архитектура хранения данных системы бронирования билетов» (разделы 1–6) и задания тем 8–10. Если код расходится с этим файлом, прав этот файл; если этот файл расходится с документом проекта, прав документ проекта, а расхождение надо исправить здесь.

## 0. Общее

### Стек и сборка

- C++20, userver 3.3 (образ `booking-userver:3.3`), PostgreSQL 16, RabbitMQ 3.13, Redis 7.
- Каждый сервис: каталог `src/<service>/`, все `.cpp` в нём собираются в `<service>_service` (см. `CMakeLists.txt`). Можно делить сервис на несколько файлов.
- Сборка одного бинарника: `./scripts/build.sh <service>_service` (около минуты, инкрементально быстрее).
- Конфиг: `configs/<service>.yaml`, SQL: `sql/NN_<service>.sql` (выполняются по порядку имён при первом старте Postgres).
- Запуск всего: `docker compose up -d --build`. Порты: booking 28080, events 28081, waitlist 28082, ticketing 28083, notifications 28084, Postgres 25432, RabbitMQ UI 25673.

### Общий код (`src/common/`)

- `messaging.hpp`: `PutOutbox`, `ReliableConsumer`, `Topology`, `ParseMessage`, `MarkProcessed`, `ChaosPoint`, `Enabled`, `PermanentError`, `BusyError`, константы очередей.
- `http.hpp`: `Reply`, `Error`, `Json`, `IsUuid`, `JsonHandler` (базовый HTTP-обработчик), `Idempotent` (Idempotency-Key).
- Relay общий (`src/relay/main.cpp`), на каждую схему два экземпляра. Писать relay не нужно, достаточно таблиц `outbox` и `distlock` (создаёт `create_outbox(schema)`).

### Правила, общие для всех сервисов

1. **Ни одного publish из бизнес-кода.** Все исходящие сообщения: `PutOutbox(trx, "<schema>", routing_key, type, aggregate_id, aggregate_version, payload)` в той же транзакции, что и изменение данных.
2. **Получатель идемпотентен.** По умолчанию: `ReliableConsumer` + `MarkProcessed(trx, "<schema>", message.message_id)` первой командой в транзакции обработки; `false` означает дубль, выйти без изменений. Исключение: Waitlist с полным inbox (раздел 4).
3. **Ошибки:** битое сообщение, незнакомый `type`, нарушение контракта (нет обязательного поля, сущность не найдена там, где обязана быть) → `throw PermanentError(...)` (сразу DLQ). Всё остальное (база, сеть) → обычное исключение (повторы 1/5/25 с, затем DLQ). Бизнес-отказ («поздно», «уже сделано», «устарело») — не ошибка: обработать как штатный исход, при необходимости ответить сообщением-отказом.
4. **aggregate_id** в `PutOutbox` всегда UUID. **aggregate_version** — версия агрегата отправителя (если версии нет, 1).
5. **Время:** только время БД (`clock_timestamp()`), сравнения сроков в SQL.
6. **HTTP:** пользователь в заголовке `X-User-Id` (непустая строка, иначе 401). Создающие операции требуют `Idempotency-Key` (иначе 400) и оборачиваются в `Idempotent(...)`. Ответы JSON. UUID в пути и теле проверяется `IsUuid` (иначе 400).
7. **Точки хаоса:** `ChaosPoint("<service>: <где>")` в местах, где падение процесса опаснее всего (после внешнего эффекта до COMMIT; после COMMIT до ответа). Не внутри открытой транзакции с блокировками дольше, чем нужно.
8. **Логи:** уровень warning и выше; на каждое отклонённое бизнес-действие LOG_INFO не нужен.
9. Код и комментарии на английском в идентификаторах, комментарии на русском, короткие, по делу (стиль существующего кода).

### Конверт сообщения

```json
{"message_id": "uuid", "type": "BookingConfirmed", "schema_version": 1,
 "aggregate_id": "uuid", "aggregate_version": 2, "occurred_at": "...", "payload": {}}
```

Строит `PutOutbox`. Разбирает `ParseMessage` (поле `Message::aggregate_version`, `Message::raw` — исходное тело).

## 1. Сервисы и владение данными

| Сервис | Схема | Владеет | Процессы |
|---|---|---|---|
| Events | events | описание, дата, площадка, шаблон зала; проекция состояния продаж для каталога | events ×1, relay ×2 |
| Booking | booking | места, квота, цены, продажи, брони, отмены | booking ×1, relay ×2 |
| Payments | payments | попытки оплаты, возвраты | payments ×2, relay ×2 |
| Waitlist | waitlist | очереди, заявки, предложения, пул ожидающих мест, полный inbox | waitlist ×1 (4 обработчика inbox), relay ×2 |
| Ticketing | ticketing | билеты, проходы, ворота брони (booking_gates) | ticketing ×1, relay ×2 |
| Notifications | notifications | отправленные уведомления (заглушка) | notifications ×1 |

Межсервисных JOIN, внешних ключей и общих транзакций нет. Чужие таблицы не читать.

## 2. Сообщения

Routing key: `<сервис-владелец контракта>.<объект>.<действие>`. Для команд и ответов на команды владелец контракта — получатель.

| type | routing key | от → кому | aggregate_id | payload |
|---|---|---|---|---|
| EventPublished | events.event.published | Events → Booking | event_id | `{event_id, organizer_id, title, venue, starts_at, hall: {sections: [{name, rows, seats_per_row, price}]}}` |
| TicketQuotaSet | booking.quota.set | Booking → Events | event_id | `{event_id, quota, capacity}` |
| TicketSalesOpened | booking.sales.opened | Booking → Events, Waitlist | event_id | `{event_id, starts_at, sections: [name...]}` |
| TicketSalesClosed | booking.sales.closed | Booking → Events, Waitlist | event_id | `{event_id}` |
| BookingCreated | booking.booking.created | Booking → аудит | booking_id | снимок брони |
| SeatsHeld | booking.seats.held | Booking → аудит | booking_id | снимок брони |
| BookingConfirmed | booking.booking.confirmed | Booking → Ticketing | booking_id | снимок брони |
| BookingCancelled | booking.booking.cancelled | Booking → аудит | booking_id | снимок брони |
| BookingExpired | booking.booking.expired | Booking → Waitlist | booking_id | снимок брони |
| BookingRefunded | booking.booking.refunded | Booking → аудит | booking_id | снимок брони |
| PaymentRequested | payments.charge.requested | Booking → Payments | booking_id | `{payment_id, booking_id, amount, currency}` |
| RefundRequested | payments.refund.requested | Booking → Payments | booking_id | `{payment_id, booking_id, amount, currency, cancellation_id?}` |
| PaymentStarted | payments.payment.started | Payments → аудит | booking_id | `{payment_id, booking_id, amount, currency}` |
| PaymentReceived | payments.payment.received | Payments → Booking | booking_id | то же |
| PaymentFailed | payments.payment.failed | Payments → Booking | booking_id | то же |
| RefundIssued | payments.refund.issued | Payments → Booking | booking_id | то же |
| SeatsHandedToWaitlist | waitlist.seats.handed | Booking → Waitlist | event_id | `{handoff_id, event_id, section, seat_ids: [uuid]}` |
| HoldOfferRequested | booking.offer.hold | Waitlist → Booking | event_id | `{offer_id, event_id, section, user_id, seat_ids: [uuid], seats: [{seat_id, handoff_id}]}` |
| OfferHoldConfirmed | waitlist.offer.held | Booking → Waitlist | event_id | `{offer_id, booking_id, event_id, expires_at}` |
| OfferHoldRejected | waitlist.offer.rejected | Booking → Waitlist | event_id | `{offer_id, event_id, reason, valid_seats: [{seat_id, handoff_id}]}` |
| SeatsReleaseAllowed | booking.handoff.release | Waitlist → Booking | event_id | `{event_id, section, seats: [{seat_id, handoff_id}]}` |
| WaitlistJoined | waitlist.entry.joined | Waitlist → аудит | event_id | `{entry_id, event_id, section, user_id, seats, joined_at}` |
| WaitlistOfferCreated | waitlist.offer.created | Waitlist → Notifications | event_id | `{offer_id, entry_id, user_id, event_id, section, seat_ids, booking_id, expires_at}` |
| WaitlistOfferAccepted | waitlist.offer.accepted | Waitlist → Booking | event_id | `{offer_id, entry_id, booking_id, user_id, event_id}` |
| WaitlistOfferExpired | waitlist.offer.expired | Waitlist → Notifications | event_id | `{offer_id, entry_id, user_id, event_id, booking_id}` |
| TicketsAnnulRequested | ticketing.annul.requested | Booking → Ticketing | booking_id | `{cancellation_id, booking_id, event_id}` |
| TicketsAnnulled | booking.annul.done | Ticketing → Booking | booking_id | `{cancellation_id, booking_id}` |
| TicketsAnnulRejected | booking.annul.rejected | Ticketing → Booking | booking_id | `{cancellation_id, booking_id, reason}` |
| TicketIssued | ticketing.ticket.issued | Ticketing → Notifications | booking_id | `{booking_id, event_id, user_id, tickets: [{ticket_id, seat_id}]}` |
| AttendeeCheckedIn | ticketing.checkin.accepted | Ticketing → аудит | ticket_id | `{ticket_id, booking_id, event_id, checked_in_at}` |
| CheckInRejected | ticketing.checkin.rejected | Ticketing → аудит | ticket_id | `{ticket_id, booking_id, event_id, reason}` |

**aggregate_version Payments:** у платежа нет колонки версии, договорённость: PaymentStarted 1, PaymentReceived/PaymentFailed 2, RefundIssued 3. Получатели версию Payments не читают.

**Снимок брони** (Booking): `{booking_id, event_id, user_id, state, amount, currency: "RUB", expires_at, seat_ids: [uuid, сортировка по seat_id], source_offer_id: uuid | null}`.

Все суммы bigint в копейках, валюта RUB. Даты в payload — строки timestamptz из Postgres (`2026-12-01T12:00:00.123+00:00`).

**Очереди** (объявлены в `Topology`, у каждой `.wait.1s/5s/25s` и `.dlq`):

| Очередь | Потребитель | Routing key |
|---|---|---|
| payments.commands | Payments ×2 | payments.charge.requested, payments.refund.requested |
| booking.inbound | Booking | payments.payment.received, payments.payment.failed, payments.refund.issued, events.event.published, booking.offer.hold, booking.handoff.release, waitlist.offer.accepted, booking.annul.done, booking.annul.rejected |
| events.inbound | Events | booking.quota.set, booking.sales.opened, booking.sales.closed |
| waitlist.inbound | Waitlist (receiver) | waitlist.seats.handed, waitlist.offer.held, waitlist.offer.rejected, booking.sales.opened, booking.sales.closed, booking.booking.expired |
| ticketing.inbound | Ticketing | booking.booking.confirmed, ticketing.annul.requested |
| notifications.inbound | Notifications | waitlist.offer.created, waitlist.offer.expired, ticketing.ticket.issued |
| ticketing.audit | никто (копия всего, до 10 000) | # |

## 3. Events

**Таблицы** (`sql/30_events.sql`): `create_outbox('events')`, `create_processed_inbox('events')`, `create_idempotency('events')`;
`events.events (event_id uuid pk default gen_random_uuid(), organizer_id text, title text, venue text, starts_at timestamptz, hall jsonb, state text DRAFT|PUBLISHED, version bigint default 1, sales_state text default 'NOT_OPENED', quota int null, capacity int, quota_version bigint default 0, sales_version bigint default 0, created_at)`; индекс `(starts_at, event_id) WHERE state = 'PUBLISHED'`.

`capacity` = сумма `rows * seats_per_row` по секциям, считается при создании.

**API:**
- `POST /events` (X-User-Id = организатор, Idempotency-Key): тело `{title, venue, starts_at, hall: {sections: [{name, rows, seats_per_row, price}]}}`. Проверки: title и venue непустые; starts_at в будущем; секций 1–20, имена уникальные, непустые, без `:`; rows 1–100; seats_per_row 1–100; price > 0; capacity ≤ 10 000. Ответ 201 с мероприятием (state DRAFT). Ошибка проверки 400.
- `GET /events`: опубликованные мероприятия, сортировка `starts_at, event_id`, параметр `limit` (по умолчанию 100, максимум 500). Каждый элемент: `{event_id, title, venue, starts_at, capacity, quota, sales_state}`.
- `GET /events/{id}`: мероприятие целиком (с hall), любое состояние. 404 если нет.
- `POST /events/{id}/publish` (X-User-Id должен совпасть с organizer_id, иначе 403): DRAFT → PUBLISHED, `version + 1`, в outbox `EventPublished`. Повтор для PUBLISHED: 200 и то же тело, нового события нет. Мероприятие в прошлом: 409.
- Изменение опубликованного мероприятия не поддерживается (перенос исключён документом).

**Потребитель** `events-consumer` (очередь events.inbound): `TicketQuotaSet` обновляет `quota` и `capacity`, только если `message.aggregate_version > quota_version` (затем `quota_version = aggregate_version`); `TicketSalesOpened` и `TicketSalesClosed` обновляют `sales_state`, только если `aggregate_version > sales_version`. Версия у Booking одна на квоту и продажи, поэтому сравнивать её надо отдельно по каждому полю: иначе квота, вернувшаяся из повтора после более нового открытия продаж, потерялась бы. Старое сообщение после нового игнорируется: это и есть защита порядка по версии. `prefetch_count: 1`. Неизвестное мероприятие → PermanentError.

## 4. Waitlist

**Таблицы** (`sql/40_waitlist.sql`): `create_outbox('waitlist')`, `create_idempotency('waitlist')`;
- `queues (event_id uuid, section text, closed bool default false, PRIMARY KEY (event_id, section))` — создаются по `TicketSalesOpened` (по одной на секцию, ON CONFLICT DO NOTHING; повторное открытие снимает closed).
- `entries (entry_id uuid pk, event_id, section, user_id text, seats int CHECK 1..6, state text WAITING|OFFERED|ACCEPTED|EXPIRED, joined_at timestamptz default clock_timestamp(), FK (event_id, section) → queues)`; уникальный частичный индекс `(event_id, section, user_id) WHERE state IN ('WAITING','OFFERED')`; индекс `(event_id, section, joined_at, entry_id) WHERE state = 'WAITING'`.
- `offers (offer_id uuid pk, entry_id → entries, event_id, section, user_id, seat_ids uuid[], seats jsonb /* [{seat_id, handoff_id}] */, booking_id uuid null, status text HOLD_REQUESTED|OFFERED|ACCEPTED|EXPIRED|REJECTED|LAPSED, expires_at timestamptz null, created_at)`; уникальный частичный индекс `(entry_id) WHERE status IN ('HOLD_REQUESTED','OFFERED')`.
- `pool (event_id, section, seat_id uuid, handoff_id uuid, added_at, PRIMARY KEY (event_id, seat_id))` — места в WAITLIST_PENDING, переданные очереди и ещё никому не предложенные.
- **Полный inbox** `inbox (id bigserial pk, message_id uuid unique, type text, aggregate_key uuid, payload jsonb, status text NEW|DONE|DEAD, attempts int default 0, next_attempt_at timestamptz default clock_timestamp(), last_error text, received_at)`; индекс `(aggregate_key, id) WHERE status <> 'DONE'`; индекс `(next_attempt_at, id) WHERE status = 'NEW'`.

**Почему полный inbox:** очередь сектора строго FIFO, а ответы Booking (удержание подтверждено/отклонено), новые передачи мест и закрытие продаж по одному мероприятию должны применяться в порядке поступления. Брокер с повторами порядок ломает, inbox его сохраняет и разгружает брокер.

**Receiver** `waitlist-receiver` (ReliableConsumer на waitlist.inbound, `prefetch_count: 1`, иначе userver обрабатывает соседние сообщения параллельно и может поменять их порядок в inbox): только `INSERT INTO waitlist.inbox (message_id, type, aggregate_key, payload) ... ON CONFLICT (message_id) DO NOTHING`, где `aggregate_key = payload.event_id`. Неизвестный type или нет event_id → PermanentError (уходит в DLQ брокера). Больше ничего; ack после COMMIT. `ChaosPoint("waitlist receiver: stored, not acked")`.

**Workers** (компонент `waitlist-workers`, параметр `workers`, по умолчанию 4 корутины): цикл — захват одной строки в транзакции:

```sql
SELECT ... FROM waitlist.inbox i
 WHERE i.status = 'NEW' AND i.next_attempt_at <= clock_timestamp()
   AND NOT EXISTS (SELECT 1 FROM waitlist.inbox p
                    WHERE p.aggregate_key = i.aggregate_key AND p.id < i.id AND p.status <> 'DONE')
 ORDER BY i.id LIMIT 1 FOR UPDATE SKIP LOCKED
```

обработка в той же транзакции, `status = 'DONE'`, COMMIT. Нет строк — пауза 100 мс. Ошибка: `ROLLBACK TO SAVEPOINT` (точка сохранения сразу после захвата), затем в той же транзакции `attempts + 1`, `last_error`, `next_attempt_at = now + 0.5 с · 2^(attempts-1)` и COMMIT — строка остаётся заблокированной, пока попытка не записана; отдельной транзакцией только если текущая непригодна (обрыв соединения); PermanentError или `attempts >= 5` → `DEAD`. DEAD блокирует более поздние сообщения того же мероприятия (карантин агрегата), снимается вручную `UPDATE ... SET status = 'NEW', attempts = 0`. `ChaosPoint("waitlist worker: processed, before commit")`.

**Обработка сообщений worker'ом:**
- `TicketSalesOpened`: создать queues для каждой секции (ON CONFLICT DO UPDATE SET closed = false).
- `TicketSalesClosed`: `closed = true` у всех очередей мероприятия; для каждой очереди запустить распределение (оно отпустит пул).
- `SeatsHandedToWaitlist`: заблокировать очередь `SELECT ... FROM queues WHERE event_id, section FOR UPDATE` (если очереди нет — отпустить все места сразу `SeatsReleaseAllowed`); добавить места в pool (`ON CONFLICT (event_id, seat_id) DO UPDATE SET handoff_id = EXCLUDED.handoff_id`); распределение.
- `OfferHoldConfirmed`: блокировка очереди; offer HOLD_REQUESTED → OFFERED, `booking_id`, `expires_at`; outbox `WaitlistOfferCreated`. Если offer не в HOLD_REQUESTED — ничего.
- `OfferHoldRejected`: блокировка очереди; offer HOLD_REQUESTED → REJECTED; entry OFFERED → WAITING (место в очереди сохраняется: joined_at не меняется); в пул вернуть только `valid_seats` (места, которые Booking всё ещё держит в WAITLIST_PENDING с этим handoff_id), устаревшие выбросить; распределение.
- `BookingExpired` с `source_offer_id` не null: блокировка очереди (event_id, section берутся из offer); если offer HOLD_REQUESTED (OfferHoldConfirmed опоздал) — сначала применить подтверждение по снимку брони (booking_id, expires_at; outbox `WaitlistOfferCreated`), дальше как для OFFERED; заявку в WAITING не возвращать, места брони уже переданы следующему. Если offer OFFERED → EXPIRED, entry → EXPIRED, outbox `WaitlistOfferExpired`; если offer ACCEPTED → LAPSED (принял, но не оплатил), entry не менять (остаётся ACCEPTED). Места вернёт Booking новой передачей. Без source_offer_id — игнорировать.

**Распределение** (под блокировкой строки queues):

```
loop:
  если queue.closed или нет заявок WAITING: отпустить весь пул (SeatsReleaseAllowed с seats [{seat_id, handoff_id}]), очистить пул, выход
  first = первая WAITING по (joined_at, entry_id)
  если в пуле < first.seats мест: выход (места ждут; меньшие заявки первую не обходят)
  взять first.seats мест из пула по seat_id; offer_id = gen_random_uuid();
  offers: HOLD_REQUESTED, seat_ids и seats [{seat_id, handoff_id}];
  entry → OFFERED; удалить места из пула; outbox HoldOfferRequested
```

Места одного предложения могут прийти разными передачами, поэтому `HoldOfferRequested` несёт пару `{seat_id, handoff_id}` для каждого места, и Booking проверяет каждое место по своему handoff_id.

**API:**
- `POST /waitlist/entries` (X-User-Id, Idempotency-Key) `{event_id, section, seats}`: очередь должна существовать и быть открытой (иначе 409), seats 1–6 (иначе 400), активная заявка пользователя в этой очереди → 409. Блокировка очереди, вставка entry WAITING, outbox `WaitlistJoined`, распределение (вдруг в пуле уже есть места — например, первая заявка ушла). 201 `{entry_id, state, joined_at, position}`.
- `GET /waitlist/entries` (X-User-Id): заявки пользователя с текущим предложением.
- `GET /waitlist/offers` (X-User-Id): предложения пользователя (все статусы), новые сверху.
- `POST /waitlist/offers/{id}/accept` (X-User-Id): блокировка очереди, offer FOR UPDATE; чужое → 404; уже ACCEPTED → 202 то же тело; не OFFERED, истёк срок (`expires_at <= clock_timestamp()`) или очередь закрыта → 409; иначе offer и entry → ACCEPTED, outbox `WaitlistOfferAccepted`, 202 `{offer_id, booking_id, status}`. Оплата дальше через Booking `POST /bookings/{booking_id}/pay`.

Порядок блокировок в Waitlist: queues → entries → offers → pool.

## 5. Booking (доработки)

**Состояния брони:** `OFFERED` (удержание по предложению очереди) → `PENDING_PAYMENT` → `CONFIRMED` → `REFUNDING` → `REFUNDED`; из `OFFERED`/`PENDING_PAYMENT` также `EXPIRED`, из `PENDING_PAYMENT` — `CANCELLED`; `REFUNDING` → `CONFIRMED` при отказе в аннулировании.

**Состояния места:** `BLOCKED` (вне квоты) ↔ `FREE` (продаётся напрямую) → `HELD` (бронь OFFERED/PENDING_PAYMENT) → `SOLD` (CONFIRMED/REFUNDING). Освобождённые места из HELD/SOLD всегда идут в `WAITLIST_PENDING` с `handoff_id` (передача очереди), из него — в HELD (по предложению) или FREE (очередь разрешила).

**Порядок блокировок:** sale_events (мероприятие) → bookings (бронь) → event_seats по seat_id. Все переходы мест под блокировкой мероприятия.

**Сроки** (env, секунды): `HOLD_TTL_SECONDS` (600) — бронь PENDING_PAYMENT при прямой покупке; `OFFER_TTL_SECONDS` (300) — OFFERED; `PAY_AFTER_ACCEPT_SECONDS` (600) — после принятия предложения. Все ограничены `starts_at`. `EXPIRY_INTERVAL_MS` (5000) — период фонового освобождения.

**seat_id** детерминирован: `md5(event_id::text || ':' || section || ':' || row || ':' || seat_no)::uuid`. Python: `uuid.UUID(hashlib.md5(f"{event_id}:{section}:{row}:{seat}".encode()).hexdigest())`.

**Передача мест очереди** (функция HandOff(trx, booking_id)): места брони группируются по секции; на каждую секцию новый `handoff_id`, места → `WAITLIST_PENDING`, `booking_id = NULL`, outbox `SeatsHandedToWaitlist`. Вызывается при CANCELLED, EXPIRED (и OFFERED, и PENDING_PAYMENT), REFUNDED. Инвалидировать кэш карты мест.

**Новые обработчики сообщений** (booking.inbound, `MarkProcessed` первой командой):
- `EventPublished`: `sale_events` (title, starts_at, capacity, sales_state NOT_OPENED, quota 0) ON CONFLICT DO NOTHING; места из hall через generate_series, state `BLOCKED`, цена секции, seat_id по формуле. Для 5 000 мест одна транзакция.
- `HoldOfferRequested`: блокировка мероприятия; если бронь с этим `source_offer_id` уже есть — ничего. Места FOR UPDATE по seat_id; все должны быть `WAITLIST_PENDING` с `handoff_id` из `payload.seats` для этого места. Да → бронь OFFERED (`expires_at = LEAST(now + OFFER_TTL, starts_at)`, amount = сумма цен, items), места → HELD, `handoff_id = NULL`; outbox `OfferHoldConfirmed`, `SeatsHeld`. Нет → outbox `OfferHoldRejected {reason: "stale handoff", valid_seats}`, где valid_seats — места из запроса, которые всё ещё WAITLIST_PENDING с тем же handoff_id; места не трогать. Продажи для удержания не проверяются (проверяются при принятии).
- `SeatsReleaseAllowed`: блокировка мероприятия; места FOR UPDATE; каждое, что ещё `WAITLIST_PENDING` с тем же handoff_id → `FREE`, остальные пропустить.
- `WaitlistOfferAccepted`: блокировка мероприятия и брони; бронь должна быть OFFERED, `source_offer_id = offer_id`, `user_id` совпадает, `expires_at > now`, `sales_state = OPEN`, `starts_at > now` → `PENDING_PAYMENT`, `expires_at = LEAST(now + PAY_AFTER_ACCEPT, starts_at)`, version + 1. Иначе ничего (бронь истечёт штатно). Брони нет → PermanentError.
- `TicketsAnnulled`: cancellation ANNUL_REQUESTED → REFUND_REQUESTED; outbox `RefundRequested {payment_id: booking.payment_id, booking_id, amount, currency, cancellation_id}`.
- `TicketsAnnulRejected`: cancellation → REJECTED (reason), бронь REFUNDING → CONFIRMED, version + 1.
- `RefundIssued`: если `payment_id = booking.payment_id` и есть cancellation REFUND_REQUESTED → cancellation DONE, бронь → REFUNDED (version + 1), HandOff, outbox `BookingRefunded`. Иначе (возврат лишнего платежа) — только отметка.
- `PaymentReceived` (как раньше): PENDING_PAYMENT и не истекла → CONFIRMED, места SOLD, `BookingConfirmed`; иначе если платёж не принят этой бронью → `RefundRequested` на этот платёж.

**Новые и изменённые API:**
- `PUT /events/{id}/quota` (X-User-Id) `{quota}`: блокировка мероприятия; `quota` 0..capacity (иначе 400); увеличение — первые BLOCKED места по (section, row, seat) → FREE; уменьшение — последние FREE → BLOCKED, если FREE не хватает → 409 («нельзя уменьшить квоту за счёт занятых мест»). `quota` сохраняется, version + 1, outbox `TicketQuotaSet` — всегда, даже если квота не изменилась (Events узнаёт о квоте 0 и о повторной установке). 200 `{event_id, quota, capacity, sales_state}`. Нет мероприятия → 404.
- `POST /events/{id}/sales/open`: требует quota > 0 и starts_at в будущем (иначе 409); NOT_OPENED/CLOSED → OPEN, version + 1, outbox `TicketSalesOpened` (sections — все секции мероприятия). Уже OPEN → 200 без события.
- `POST /events/{id}/sales/close`: OPEN → CLOSED, version + 1, outbox `TicketSalesClosed`. Уже CLOSED/NOT_OPENED → 200 без события.
- `GET /events/{id}/sales`: `{event_id, sales_state, quota, capacity, starts_at}`.
- `POST /bookings` (как было) + проверка `sales_state = 'OPEN'` и `starts_at > now`; места только FREE.
- `GET /bookings?limit=&cursor=` (X-User-Id): брони пользователя, сортировка `created_at DESC, booking_id DESC`, курсор `<created_at>|<booking_id>` из последнего элемента, limit по умолчанию 20, максимум 100. Ответ `{items: [...], next_cursor}`.
- `GET /bookings/{id}`: + `source_offer_id`, `cancellation: {cancellation_id, state, reason} | null`.
- `POST /bookings/{id}/refund` (X-User-Id, Idempotency-Key): бронь пользователя CONFIRMED, `starts_at > now`, нет cancellation кроме REJECTED → cancellation ANNUL_REQUESTED, бронь → REFUNDING, version + 1, outbox `TicketsAnnulRequested`. 202 `{cancellation_id, state}`. Иначе 409 (или 404).
- `POST /bookings/{id}/cancel`: только PENDING_PAYMENT → CANCELLED + HandOff.
- Фоновое освобождение: брони OFFERED и PENDING_PAYMENT с `expires_at <= now` → EXPIRED + HandOff + `BookingExpired`.

**Кэш карты мест** (тема 10) остаётся: инвалидация `INCR seatver:<event_id>` после COMMIT любой транзакции, изменившей места мероприятия (бронь, отмена, истечение, оплата, удержание по предложению, освобождение передачи, квота).

## 6. Ticketing

**Таблицы** (`sql/50_ticketing.sql`): `create_outbox('ticketing')`, `create_processed_inbox('ticketing')`;
- `booking_gates (booking_id uuid pk, event_id uuid, state text OPEN|ANNULLED, checked_in bool default false, updated_at)`;
- `tickets (ticket_id uuid pk default gen_random_uuid(), booking_id → booking_gates, seat_id, event_id, user_id text, token_hash text UNIQUE, state text VALID|USED|CANCELLED, version bigint default 1 (+1 при USED и CANCELLED), issued_at, UNIQUE (booking_id, seat_id))` — `(booking_id, seat_id)` и есть item_id документа;
- `checkins (ticket_id uuid UNIQUE → tickets, booking_id, checked_in_at timestamptz)`.

**QR-токен:** `token = HmacSha256(TICKET_SECRET, ticket_id)` в hex (userver `crypto::hash::HmacSha256`), хранится только `token_hash = Sha256(token)`. Токен можно пересчитать для показа владельцу, по базе его не восстановить.

**Потребитель** `ticketing-consumer` (ticketing.inbound):
- `BookingConfirmed`: `INSERT INTO booking_gates ... ON CONFLICT DO NOTHING`, затем `SELECT ... FOR UPDATE`. Ворота ANNULLED → ничего не выпускать (запоздалый выпуск не отменяет запрет). Иначе билет на каждое место (`ON CONFLICT (booking_id, seat_id) DO NOTHING`), state VALID; если создан хотя бы один — outbox `TicketIssued` со всеми билетами брони.
- `TicketsAnnulRequested`: ворота (создать при отсутствии) FOR UPDATE; `checked_in` → outbox `TicketsAnnulRejected {reason: "checked in"}`; иначе ворота ANNULLED, все билеты брони → CANCELLED, outbox `TicketsAnnulled`. Повтор после ANNULLED → снова `TicketsAnnulled` (ответ не меняется).

**API:**
- `GET /tickets?booking_id=` (X-User-Id): билеты брони этого пользователя с токенами: `[{ticket_id, seat_id, state, token}]`.
- `POST /checkins` `{token, event_id}`: найти билет по `token_hash`; нет → 404 `{result: "rejected", reason: "unknown token"}` без события. Иначе ворота брони FOR UPDATE (та же блокировка, что при аннулировании): ворота ANNULLED или билет CANCELLED → reason `cancelled`; билет USED → `already used`; event_id не совпал → `wrong event`; иначе билет USED, `checkins` вставка, ворота `checked_in = true`, outbox `AttendeeCheckedIn`, 200 `{result: "accepted", ticket_id}`. Отказ: outbox `CheckInRejected`, 409 `{result: "rejected", reason}`. Одна транзакция на проверку.

Гонка «возврат против прохода» решается блокировкой строки booking_gates: либо проход раньше (checked_in = true, аннулирование отклонено), либо аннулирование раньше (ANNULLED, проход отклонён). `POST /checkins` не требует Idempotency-Key: повторный скан получает 409 «already used».

**Режим без защиты** (`GATE_LOCK=off`, только для `tests/chaos.py --break gates`): ворота читаются без FOR UPDATE, а проход держит паузу 2 с между проверкой и записью. Без паузы гонка не воспроизводится: аннулирование идёт через outbox, relay и брокер и приходит позже прямого HTTP-прохода. В обычном режиме паузы нет.

aggregate_version событий Ticketing: TicketIssued 1, AttendeeCheckedIn и CheckInRejected — версия билета, ответы на аннулирование 1.

## 7. Notifications (заглушка)

**Таблицы** (`sql/60_notifications.sql`): `create_processed_inbox('notifications')`; `sent (id bigserial pk, message_id uuid UNIQUE, kind text, user_id text, payload jsonb, sent_at timestamptz default clock_timestamp())`.

**Потребитель** `notifications-consumer` (notifications.inbound): `WaitlistOfferCreated` → kind `offer`, `WaitlistOfferExpired` → `offer_expired`, `TicketIssued` → `tickets`. В одной транзакции `MarkProcessed` и вставка в `sent`; «отправка» — строка в таблице и строка в логе (LOG_WARNING `notify <user>: <kind>`). Неизвестный type → PermanentError.

**API:** `GET /notifications` (X-User-Id): уведомления пользователя, новые сверху, limit 100.

## 8. Что проверяет хаос-тест (для реализации понятно, что важно)

- Ни одно место не продано дважды; состояние места согласовано с состоянием брони.
- Нет двойных списаний и двойных возвратов у провайдера.
- Очередь FIFO: нет заявки WAITING, которая встала раньше заявки, получившей предложение, в той же очереди.
- После затишья: нет мест WAITLIST_PENDING (заявки на 1 место), нет зависших OFFERED/HOLD_REQUESTED.
- У каждой CONFIRMED брони ровно по одному VALID/USED билету на место; у REFUNDED все билеты CANCELLED и ровно один возврат у провайдера.
- Возврат против прохода: для каждой брони либо проход и бронь CONFIRMED, либо возврат и ни одного прохода.
- По одному уведомлению на каждое WaitlistOfferCreated и TicketIssued.
