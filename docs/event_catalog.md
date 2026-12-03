# Event catalog: бронирование билетов

Каталог описывает все потоки сообщений между сервисами системы бронирования: Events, Booking, Payments, Waitlist, Ticketing и Notifications (заглушка). Это 31 сообщение в 9 потоках, все они реализованы в коде. Значения в таблицах взяты из кода сервисов (`src/`), схем БД (`sql/`) и конфигов (`configs/`).

## Общие правила

### Конверт

Все сообщения передаются в JSON одного формата:

```json
{
  "message_id": "uuid, не меняется до конца жизни сообщения",
  "type": "BookingConfirmed",
  "schema_version": 1,
  "aggregate_id": "uuid сущности, к которой относится сообщение",
  "aggregate_version": 3,
  "occurred_at": "2026-12-01T12:00:00.123+00:00",
  "payload": {}
}
```

Конверт собирает функция `PutOutbox` (`src/common/messaging.cpp`) прямо в SQL-вставке в `<схема>.outbox`. Бизнес-код передаёт routing key, `type`, `aggregate_id`, `aggregate_version` и `payload`, остальное заполняет база: `message_id` выдаёт `gen_random_uuid()`, `schema_version` всегда 1, `occurred_at` берётся из времени транзакции. `message_id` появляется один раз вместе со строкой outbox и дальше не меняется: ни при повторной публикации relay, ни в очередях задержки, ни в DLQ, ни при ручном возврате оттуда. На нём держится вся дедупликация.

Получатель разбирает конверт функцией `ParseMessage`. Битый JSON, отсутствие `message_id`, `type`, `aggregate_id` или `schema_version` и любая версия схемы, кроме 1, дают `PermanentError`, и сообщение сразу уходит в DLQ.

Суммы в payload указаны в копейках (bigint), валюта всегда `RUB`. Даты передаются строками timestamptz из Postgres.

### Версия схемы и версия сущности

`schema_version` описывает формат сообщения. Сейчас у всех 31 сообщения она равна 1. Совместимое изменение (новое необязательное поле) версию не меняет: получатели читают только нужные им поля. При ломающем изменении сначала получатель учится принимать обе версии (сейчас `ParseMessage` пропускает только 1), и только потом отправитель переходит на новую.

`aggregate_version` описывает состояние сущности из `aggregate_id` на момент сообщения. Отправители заполняют её всегда, а сравнивает её только Events:

| Отправитель | Сообщения | `aggregate_version` | Кто сравнивает |
|---|---|---|---|
| Events | EventPublished | `events.version` после публикации, то есть 2 | никто |
| Booking | TicketQuotaSet, TicketSalesOpened, TicketSalesClosed | `sale_events.version` после увеличения | Events, отдельно для квоты и для продаж |
| Booking | SeatsHandedToWaitlist, OfferHoldConfirmed, OfferHoldRejected | текущая `sale_events.version` без увеличения, у нескольких сообщений она может совпадать | никто |
| Booking | BookingCreated, SeatsHeld | 1: бронь только что создана | никто |
| Booking | BookingConfirmed, BookingCancelled, BookingExpired, BookingRefunded, TicketsAnnulRequested | `bookings.version` после перехода | никто |
| Booking | PaymentRequested, RefundRequested | текущая `bookings.version` без увеличения | никто |
| Payments | PaymentStarted, PaymentReceived, PaymentFailed, RefundIssued | PaymentStarted 1, PaymentReceived и PaymentFailed 2, RefundIssued 3. Колонки версии у платежа нет, номера закреплены договорённостью | никто |
| Waitlist | все шесть сообщений Waitlist | 1 | никто |
| Ticketing | TicketIssued, TicketsAnnulled, TicketsAnnulRejected | 1 | никто |
| Ticketing | AttendeeCheckedIn | `tickets.version` после перехода билета в USED | никто |
| Ticketing | CheckInRejected | текущая `tickets.version` | никто |

У Events две версии, потому что у Booking один счётчик `sale_events.version` на квоту и на продажи. С одной версией квота, вернувшаяся из повтора после более нового открытия продаж, отбрасывалась бы навсегда. Поэтому Events сравнивает TicketQuotaSet с `quota_version`, а TicketSalesOpened и TicketSalesClosed с `sales_version` и применяет сообщение, только если его версия больше сохранённой.

Остальные получатели отсекают устаревшее не по версии, а проверкой текущего состояния под блокировкой строки: брони в Booking, ворот брони в Ticketing (строка `ticketing.booking_gates`: можно ли по брони выпускать билеты и пускать на вход), предложения в Waitlist. Для места, которое Booking передал в Waitlist (поток 6), роль версии играет `handoff_id`, идентификатор этой передачи: Booking выполняет решение по месту, только если место всё ещё ждёт ту же передачу.

### Транспорт

Брокер: RabbitMQ 3.13. Relay публикует все сообщения в один topic exchange `ticketing.events` (durable). Копии для повторов и DLQ идут мимо него, через default exchange (раздел «DLQ»). Очереди durable, сообщения persistent, relay публикует с publisher confirms (`PublishReliable`) и считает сообщение отправленным только после подтверждения брокера.

Routing key строится по схеме `<владелец контракта>.<объект>.<действие>`. У события владелец контракта - отправитель (`booking.booking.confirmed`). У команды и у ответа на команду владелец - получатель. Поэтому PaymentRequested, который шлёт Booking, идёт с ключом `payments.charge.requested`: контракт команды принадлежит Payments.

Топологию объявляет при старте каждый процесс, и сервисы, и relay (компонент `Topology`): exchange, рабочие очереди, их очереди задержки (`.wait.1s`, `.wait.5s`, `.wait.25s`: через них идут повторы) и DLQ, привязки. Объявление идемпотентно, а список очередей и привязок один на весь проект (`Queues()` в `messaging.cpp`). Поэтому к первой публикации все очереди и привязки уже есть, и сообщение не пропадёт в exchange без очереди, даже если получатель ещё ни разу не запускался.

Очередь `ticketing.audit` привязана к `#` и получает копию каждого сообщения. Её никто не читает, она нужна для разбора инцидентов. Длина ограничена 10 000 сообщений (`x-max-length`), при переполнении RabbitMQ выбрасывает самые старые.

### Outbox и relay

Бизнес-код ничего не публикует сам. Исходящее сообщение - строка в `<схема>.outbox`, которую `PutOutbox` пишет той же транзакцией, что и изменение данных. Без коммита нет и сообщения, а после коммита оно рано или поздно уйдёт.

Публикуют пять сервисов: Events, Booking, Payments, Waitlist и Ticketing. Notifications ничего не отправляет, outbox у него нет. На каждый публикующий сервис запущено два relay: `<сервис>-relay-1` и `<сервис>-relay-2` (общий код `src/relay/main.cpp`). Публикует один из них. Лидер держит распределённую блокировку userver в таблице `<схема>.distlock` (lock-ttl 3 с). Второй relay ждёт и забирает блокировку, когда она истечёт у упавшего лидера.

Лидер в одной транзакции берёт до 50 неотправленных строк `ORDER BY id ... FOR UPDATE`, публикует их по одной с подтверждением, проставляет `sent_at` и `sent_by` и коммитит пачку. `SKIP LOCKED` здесь не стоит намеренно: если старый лидер ещё держит строки, новый ждёт и не обгоняет его. Сообщения уходят в порядке `id` среди уже закоммиченных строк: транзакция, которая получила меньший `id`, но закоммитилась позже, уйдёт позже. Для сообщений Booking об одном мероприятии порядок отправки совпадает с порядком изменений, потому что все они пишутся под блокировкой строки `sale_events` этого мероприятия.

Если relay упадёт между публикацией и коммитом, вся пачка уйдёт повторно. Это дубли, их отсекают получатели. Если RabbitMQ недоступен или не подтвердил публикацию за 2 с, транзакция пачки откатывается, строки остаются неотправленными, и relay повторяет пачку через 500 мс (`restart-delay` в `configs/relay-*.yaml`). Сообщения пачки, которые успели уйти до сбоя, отправятся ещё раз, это тоже дубли. Снаружи сбой виден как растущее отставание outbox.

### Семантика доставки

Везде at least once. Дубли появляются в четырёх случаях: relay повторяет пачку после падения или сбоя публикации; получатель падает после COMMIT, но до ack, и брокер доставляет сообщение снова; получатель уже отправил копию в `.wait.N` или `.dlq`, но упал до ack оригинала, и тогда оригинал придёт снова, а копия вернётся из очереди задержки или останется в DLQ; дежурный возвращает сообщение из DLQ. Кроме того, в Payments экземпляр, перехвативший истёкшую аренду команды (поток 3), повторяет вызов провайдера по тому же сообщению. Поэтому каждый получатель идемпотентен по `message_id`. Там, где эффект выходит за пределы своей базы (вызов платёжного провайдера), он дополнительно передаёт ключ идемпотентности.

Booking, Events, Ticketing и Notifications отсекают дубли одинаково: первой командой в транзакции обработки `MarkProcessed` вставляет `message_id` в `<схема>.inbox` (`ON CONFLICT DO NOTHING`). Если строка уже была, это дубль, и обработчик выходит без изменений. У Payments и Waitlist inbox устроен иначе, это описано в карточках потоков 3 и 2 и в разделе «DLQ».

### Инструменты дежурного

- RabbitMQ UI: http://127.0.0.1:25673, логин и пароль `ticketing` / `ticketing` (`docker-compose.yml`). Глубина очередей, содержимое DLQ, заголовки сообщений.
- SQL: все схемы лежат в одном Postgres, `docker compose exec postgres psql -U ticketing ticketing` (снаружи порт 25432).
- Логи: `docker compose logs <сервис>`. Имена сервисов: `events`, `booking`, `payments-1`, `payments-2`, `waitlist`, `ticketing`, `notifications`, relay `<сервис>-relay-1` и `<сервис>-relay-2`.
- Отставание outbox любого сервиса: `SELECT count(*), min(created_at) FROM <схема>.outbox WHERE sent_at IS NULL`.
- Кто сейчас лидер: `SELECT owner, expiration_time FROM <схема>.distlock`. В `owner` записан hostname контейнера (его ID из `docker ps`), а не имя `<сервис>-relay-N`. Имя relay, который отправил последнее сообщение: `SELECT sent_by, sent_at FROM <схема>.outbox WHERE sent_at IS NOT NULL ORDER BY sent_at DESC LIMIT 1`. Relay при захвате лидерства пишет в лог `<instance> became the leader for <schema>`.
- Получатель пишет `message sent to DLQ, class=..., error=...` (ERROR) при отправке в DLQ и `temporary error, retry N: ...` (WARNING) при каждом повторе.

## Сводная таблица

Все сообщения дополнительно копируются в `ticketing.audit`. «Только аудит» значит, что рабочих подписчиков у сообщения нет.

| Поток | Сообщение | Вид | Routing key | Владелец контракта | Ключ (`aggregate_id`) | Подписчики (очередь) |
|---|---|---|---|---|---|---|
| 1 | EventPublished | событие | `events.event.published` | Events | event_id | `booking.inbound` |
| 2 | TicketQuotaSet | событие | `booking.quota.set` | Booking | event_id | `events.inbound` |
| 2 | TicketSalesOpened | событие | `booking.sales.opened` | Booking | event_id | `events.inbound`, `waitlist.inbound` |
| 2 | TicketSalesClosed | событие | `booking.sales.closed` | Booking | event_id | `events.inbound`, `waitlist.inbound` |
| 3 | PaymentRequested | команда | `payments.charge.requested` | Payments, шлёт Booking | booking_id | `payments.commands` |
| 3 | RefundRequested | команда | `payments.refund.requested` | Payments, шлёт Booking | booking_id | `payments.commands` |
| 4 | PaymentStarted | событие | `payments.payment.started` | Payments | booking_id | только аудит |
| 4 | PaymentReceived | событие | `payments.payment.received` | Payments | booking_id | `booking.inbound` |
| 4 | PaymentFailed | событие | `payments.payment.failed` | Payments | booking_id | `booking.inbound` |
| 4 | RefundIssued | событие | `payments.refund.issued` | Payments | booking_id | `booking.inbound` |
| 5 | BookingCreated | событие | `booking.booking.created` | Booking | booking_id | только аудит |
| 5 | SeatsHeld | событие | `booking.seats.held` | Booking | booking_id | только аудит |
| 5 | BookingConfirmed | событие | `booking.booking.confirmed` | Booking | booking_id | `ticketing.inbound` |
| 5 | BookingCancelled | событие | `booking.booking.cancelled` | Booking | booking_id | только аудит |
| 5 | BookingExpired | событие | `booking.booking.expired` | Booking | booking_id | `waitlist.inbound` |
| 5 | BookingRefunded | событие | `booking.booking.refunded` | Booking | booking_id | только аудит |
| 6 | SeatsHandedToWaitlist | команда | `waitlist.seats.handed` | Waitlist, шлёт Booking | event_id | `waitlist.inbound` |
| 6 | HoldOfferRequested | команда | `booking.offer.hold` | Booking, шлёт Waitlist | event_id | `booking.inbound` |
| 6 | OfferHoldConfirmed | ответ | `waitlist.offer.held` | Waitlist, шлёт Booking | event_id | `waitlist.inbound` |
| 6 | OfferHoldRejected | ответ | `waitlist.offer.rejected` | Waitlist, шлёт Booking | event_id | `waitlist.inbound` |
| 6 | SeatsReleaseAllowed | ответ на передачу мест | `booking.handoff.release` | Booking, шлёт Waitlist | event_id | `booking.inbound` |
| 7 | WaitlistJoined | событие | `waitlist.entry.joined` | Waitlist | event_id | только аудит |
| 7 | WaitlistOfferCreated | событие | `waitlist.offer.created` | Waitlist | event_id | `notifications.inbound` |
| 7 | WaitlistOfferAccepted | событие | `waitlist.offer.accepted` | Waitlist | event_id | `booking.inbound` |
| 7 | WaitlistOfferExpired | событие | `waitlist.offer.expired` | Waitlist | event_id | `notifications.inbound` |
| 8 | TicketsAnnulRequested | команда | `ticketing.annul.requested` | Ticketing, шлёт Booking | booking_id | `ticketing.inbound` |
| 8 | TicketsAnnulled | ответ | `booking.annul.done` | Booking, шлёт Ticketing | booking_id | `booking.inbound` |
| 8 | TicketsAnnulRejected | ответ | `booking.annul.rejected` | Booking, шлёт Ticketing | booking_id | `booking.inbound` |
| 9 | TicketIssued | событие | `ticketing.ticket.issued` | Ticketing | booking_id | `notifications.inbound` |
| 9 | AttendeeCheckedIn | событие | `ticketing.checkin.accepted` | Ticketing | ticket_id | только аудит |
| 9 | CheckInRejected | событие | `ticketing.checkin.rejected` | Ticketing | ticket_id | только аудит |

## Очереди

У каждого сервиса-получателя одна входящая очередь, все привязки описаны в `Queues()` (`src/common/messaging.cpp`). Получатели наследуют общий класс `ReliableConsumer`, который делит ошибки на постоянные и временные и раскладывает их по очередям задержки и DLQ (подробности в разделе «DLQ»). `prefetch_count` берётся из `configs/<сервис>.yaml`. При prefetch 10 userver обрабатывает до 10 сообщений очереди параллельно, поэтому порядок соседних сообщений не гарантирован, и обработчики на него не рассчитывают.

| Очередь | Процесс (компонент) | Routing key | prefetch | Повторы и DLQ |
|---|---|---|---|---|
| `payments.commands` | `payments-1` и `payments-2` (`payments-consumer`) | `payments.charge.requested`, `payments.refund.requested` | 10 на экземпляр | повторы через `.wait.1s/5s/25s`, затем `.dlq`. Команда, которую держит другой экземпляр (`BusyError`), уходит в `.wait.1s` без траты попытки |
| `booking.inbound` | `booking` (`booking-consumer`) | `payments.payment.received`, `payments.payment.failed`, `payments.refund.issued`, `events.event.published`, `booking.offer.hold`, `booking.handoff.release`, `waitlist.offer.accepted`, `booking.annul.done`, `booking.annul.rejected` | 10 | `.wait.1s/5s/25s`, затем `.dlq` |
| `events.inbound` | `events` (`events-consumer`) | `booking.quota.set`, `booking.sales.opened`, `booking.sales.closed` | 1 | `.wait.1s/5s/25s`, затем `.dlq` |
| `waitlist.inbound` | `waitlist`: `waitlist-receiver` пишет в `waitlist.inbox`, 4 корутины `waitlist-workers` применяют | `waitlist.seats.handed`, `waitlist.offer.held`, `waitlist.offer.rejected`, `booking.sales.opened`, `booking.sales.closed`, `booking.booking.expired` | 1 | Брокер нужен только приёмнику: неразбираемое сообщение сразу в `.dlq`, неудачная вставка в inbox через `.wait.1s/5s/25s`. Ошибки обработки живут в inbox: пауза 0.5, 1, 2, 4 с, после 5-й неудачи строка DEAD, и остальные сообщения этого мероприятия ждут (карантин, раздел «Inbox Waitlist: второй DLQ») |
| `ticketing.inbound` | `ticketing` (`ticketing-consumer`) | `booking.booking.confirmed`, `ticketing.annul.requested` | 10 | `.wait.1s/5s/25s`, затем `.dlq` |
| `notifications.inbound` | `notifications` (`notifications-consumer`) | `waitlist.offer.created`, `waitlist.offer.expired`, `ticketing.ticket.issued` | 10 | `.wait.1s/5s/25s`, затем `.dlq` |
| `ticketing.audit` | никто | `#` | - | нет: очереди задержки и DLQ не нужны, длина до 10 000 |

## Поток 1. Мероприятия (Events → Booking)

| Пункт | Ответ |
|---|---|
| Сообщения | EventPublished (`events.event.published`) |
| Владелец | Events. Сообщение появляется, когда организатор публикует мероприятие: `POST /events/{id}/publish`, переход DRAFT → PUBLISHED |
| Ключ | `aggregate_id` = event_id |
| Версия схемы и сущности | `schema_version` 1. `aggregate_version` = `events.version` после публикации, то есть 2. Booking версию не читает: на мероприятие приходит одно такое сообщение |
| Способ публикации | `events.outbox` в транзакции публикации, relay `events-relay-1/2`, лидер по `events.distlock`. Повторный вызов publish отвечает 200 тем же телом и нового сообщения не создаёт |
| Подписчики | `booking.inbound`: Booking создаёт `booking.sale_events` и все места зала в состоянии BLOCKED (вне квоты) |
| Нужен ли порядок | Нет. Сообщение по мероприятию одно, а изменить опубликованное мероприятие нельзя. Пока EventPublished не дошёл, Booking не примет ни квоту, ни открытие продаж: его API ответит 404 |
| Семантика доставки | At least once |
| Идемпотентность | `MarkProcessed` в `booking.inbox` той же транзакцией, что и вставка. Вторая линия защиты: `INSERT INTO booking.sale_events ... ON CONFLICT DO NOTHING`, а места создаются только вместе с новой строкой мероприятия |
| Что делать с ошибками | Сразу в `booking.inbound.dlq` (`PermanentError`): битый payload, event_id не UUID, в зале нет секций, пустое или повторное имя секции, rows или seats_per_row меньше 1, цена не больше 0, больше 10 000 мест, некорректная дата (ошибка данных Postgres).<br>Недоступная база: повторы через 1, 5 и 25 с, затем DLQ с `RetriesExhausted`.<br>Бизнес-отказов у этого сообщения нет |
| Куда смотреть дежурному | `booking.inbound.dlq`, сообщения с `x-original-routing-key = events.event.published`.<br>Неотправленные публикации: `SELECT count(*), min(created_at) FROM events.outbox WHERE sent_at IS NULL`.<br>Дошло ли до Booking: `SELECT sales_state, quota, capacity FROM booking.sale_events WHERE event_id = '<id>'`, пустой ответ значит «не дошло».<br>Логи: `docker compose logs events-relay-1 events-relay-2 booking` |

## Поток 2. Квота и продажи (Booking → Events, Waitlist)

| Пункт | Ответ |
|---|---|
| Сообщения | TicketQuotaSet (`booking.quota.set`), TicketSalesOpened (`booking.sales.opened`), TicketSalesClosed (`booking.sales.closed`) |
| Владелец | Booking. TicketQuotaSet отправляется при каждом успешном `PUT /events/{id}/quota` (ответ 200), даже если квота не изменилась: так Events узнаёт и о квоте 0. Отказы 400, 404 и 409 сообщения не дают. TicketSalesOpened отправляется только при переходе NOT_OPENED или CLOSED → OPEN, TicketSalesClosed только при переходе OPEN → CLOSED. Повторный вызов open или close отвечает 200 без сообщения |
| Ключ | `aggregate_id` = event_id |
| Версия схемы и сущности | `schema_version` 1. `aggregate_version` = `booking.sale_events.version` после увеличения, счётчик общий для квоты и продаж. Events хранит две версии, `quota_version` и `sales_version`, и применяет сообщение, только если оно новее последнего применённого сообщения того же вида. Waitlist версию не читает |
| Способ публикации | `booking.outbox` в той же транзакции, что и изменение, под блокировкой строки `sale_events`. Relay `booking-relay-1/2`, лидер по `booking.distlock` |
| Подписчики | `events.inbound`: Events обновляет проекцию для каталога (`quota`, `capacity`, `sales_state`).<br>`waitlist.inbound` (только TicketSalesOpened и TicketSalesClosed): открытие создаёт в Waitlist очередь для каждой секции или снимает с неё `closed`; закрытие закрывает все очереди секций мероприятия и отпускает их пул мест сообщением SeatsReleaseAllowed |
| Нужен ли порядок | Да. Каталог Events не должен откатываться к старому состоянию, а Waitlist не должен открыть уже закрытую очередь секции.<br>Events: порядок защищает сравнение версий, отдельно по квоте и по продажам. prefetch 1 только убирает ожидание блокировки строки мероприятия между сообщениями.<br>Waitlist: полный inbox, то есть таблица `waitlist.inbox`, где лежит само сообщение со статусом, а не только отметка о `message_id`. Приёмник с prefetch 1 вставляет сообщения в порядке доставки, worker берёт сообщение мероприятия, только когда все более ранние сообщения того же event_id в состоянии DONE. Слабое место: если вставка в inbox упала (недоступна база), сообщение уходит на повтор и встаёт в inbox после следующих, а версию Waitlist не сравнивает |
| Семантика доставки | At least once |
| Идемпотентность | Events: `MarkProcessed` в `events.inbox` плюс сравнение версий; повтор с той же версией условие «больше» не проходит.<br>Waitlist: `waitlist.inbox.message_id` UNIQUE, вставка `ON CONFLICT DO NOTHING`. Обработчики сами повторяемы: очереди секций создаются `ON CONFLICT DO UPDATE SET closed = false`, закрытие ставит `closed = true` повторно без вреда |
| Что делать с ошибками | Events, сразу в `events.inbound.dlq`: неизвестный type, нет event_id (у TicketQuotaSet ещё quota или capacity), message_id или event_id не UUID, `aggregate_version` не больше 0, квота меньше 0 или больше вместимости, вместимость не больше 0, мероприятия нет в `events.events`. Сообщение старее уже применённого ошибкой не считается: оно только отмечается обработанным.<br>Waitlist: сообщение с неизвестным type, message_id не UUID, без event_id или с event_id не UUID сразу уходит в `waitlist.inbound.dlq`; секция без имени в TicketSalesOpened переводит строку inbox в DEAD.<br>Недоступная база: повторы (брокер 1, 5, 25 с; inbox 0.5, 1, 2, 4 с), затем DLQ или DEAD |
| Куда смотреть дежурному | `events.inbound.dlq`, `waitlist.inbound.dlq`.<br>Расхождение каталога с Booking: `SELECT sales_state, quota, version FROM booking.sale_events WHERE event_id = '<id>'` против `SELECT sales_state, quota, quota_version, sales_version FROM events.events WHERE event_id = '<id>'`.<br>Застрявшее в Waitlist: `SELECT id, type, status, attempts, last_error FROM waitlist.inbox WHERE aggregate_key = '<id>' AND status <> 'DONE' ORDER BY id`.<br>Логи: `docker compose logs booking-relay-1 booking-relay-2 events waitlist` |

## Поток 3. Команды на оплату (Booking → Payments)

| Пункт | Ответ |
|---|---|
| Сообщения | PaymentRequested (`payments.charge.requested`), RefundRequested (`payments.refund.requested`) |
| Владелец | Контракт принадлежит Payments, отправляет Booking.<br>PaymentRequested: `POST /bookings/{id}/pay` с Idempotency-Key для брони в PENDING_PAYMENT, срок которой не истёк. Каждый новый ключ даёт новый `payment_id`.<br>RefundRequested появляется в двух случаях: после TicketsAnnulled (возврат принятого платежа, в payload есть `cancellation_id`) и при PaymentReceived, который бронь принять не может (опоздавший или лишний платёж получает собственный возврат) |
| Ключ | `aggregate_id` = booking_id. Ключ действия: `payment_id` в payload, из него строится ключ идемпотентности у провайдера |
| Версия схемы и сущности | `schema_version` 1. `aggregate_version` = текущая `bookings.version`, команда её не увеличивает. Payments версию не читает |
| Способ публикации | `booking.outbox` в транзакции HTTP-запроса или обработки входящего сообщения. Relay `booking-relay-1/2`, лидер по `booking.distlock` |
| Подписчики | `payments.commands`: два экземпляра `payments-1` и `payments-2` читают одну очередь |
| Нужен ли порядок | Нет. Команды независимы: у каждого списания свой `payment_id`, а возврат несёт `payment_id` возвращаемого списания. У провайдера их различает префикс ключа (`charge:` и `refund:`). Возврат платежа Booking создаёт только после того, как получил по нему PaymentReceived, то есть когда Payments уже закончил списание. Два экземпляра Payments работают параллельно. Если обоим досталась копия одной команды (дубль), её выполняет тот, кто первым записал аренду в `payments.inbox` (`locked_until`: команда закреплена за экземпляром на 3 с) |
| Семантика доставки | At least once до Payments. У провайдера эффект однократный благодаря Idempotency-Key |
| Идемпотентность | Таблица `payments.inbox` (`message_id`, статус IN_PROGRESS или DONE, `locked_until`).<br>Захват: вставка IN_PROGRESS с арендой 3 с; при конфликте перехват возможен, только если строка IN_PROGRESS и аренда истекла. DONE значит дубль: ack без действий. Чужая живая аренда даёт `BusyError`, сообщение ждёт в `.wait.1s`, попытка не тратится. В той же транзакции для списания создаётся строка `payments.payments` (PENDING, `ON CONFLICT DO NOTHING`) и PaymentStarted.<br>Провайдер получает `Idempotency-Key: charge:<payment_id>` или `refund:<payment_id>`. Ключ строится из бизнес-действия, поэтому одинаков при повторах, перехвате аренды и возврате из DLQ. Таймаут вызова 2 с, меньше аренды.<br>Завершение: `UPDATE payments.inbox SET status = 'DONE' WHERE ... AND status = 'IN_PROGRESS'`; если строку уже довёл до конца другой экземпляр, второй результат не пишется |
| Что делать с ошибками | Сразу в `payments.commands.dlq` (`PermanentError`): нет `payment_id`, `booking_id` или `amount`; идентификаторы не UUID; неизвестный type; сумма не больше 0; ответ провайдера 4xx, кроме 402 и 429 (например, 422 «ключ с другой суммой»); провайдер отказал в возврате (402 на refund).<br>Отказ в возврате значит, что деньги списаны, а вернуть их нельзя. Дежурный выясняет причину у провайдера. Возврат сообщения из DLQ уйдёт с тем же ключом `refund:<payment_id>` и поможет, только если провайдер примет повтор. Если это возврат после аннулирования билетов, то, пока денег не вернули, бронь остаётся в REFUNDING, а отмена в REFUND_REQUESTED, и другого способа их завершить сейчас нет (раздел «Чего пока нет»).<br>Повторы 1, 5, 25 с, затем DLQ: 429 и 5xx провайдера, таймаут, сетевая ошибка, недоступная база. Если упал вызов провайдера, Payments сразу снимает аренду (`locked_until = now`), чтобы повтор её не ждал.<br>Бизнес-исход: 402 на списание означает отказ банка. Это не ошибка, Payments отвечает PaymentFailed |
| Куда смотреть дежурному | `payments.commands.dlq`: в `x-error` виден статус провайдера.<br>Прерванные команды: `SELECT * FROM payments.inbox WHERE status = 'IN_PROGRESS' AND locked_until < now()`.<br>Списания без результата: `SELECT * FROM payments.payments WHERE status = 'PENDING'`.<br>Неотправленные команды: `SELECT count(*), min(created_at) FROM booking.outbox WHERE sent_at IS NULL AND routing_key LIKE 'payments.%'`.<br>Логи: `docker compose logs payments-1 payments-2 booking-relay-1 booking-relay-2` |

## Поток 4. Результаты оплаты (Payments → Booking, аудит)

| Пункт | Ответ |
|---|---|
| Сообщения | PaymentStarted (`payments.payment.started`), PaymentReceived (`payments.payment.received`), PaymentFailed (`payments.payment.failed`), RefundIssued (`payments.refund.issued`) |
| Владелец | Payments |
| Ключ | `aggregate_id` = booking_id. `payment_id` в payload связывает результат с командой |
| Версия схемы и сущности | `schema_version` 1. `aggregate_version` закреплена: PaymentStarted 1, PaymentReceived и PaymentFailed 2, RefundIssued 3. Колонки версии у платежа нет. Booking версию не читает |
| Способ публикации | `payments.outbox`. PaymentStarted пишется в транзакции захвата команды и только вместе с новой строкой `payments.payments`. Результаты пишутся в транзакции завершения вместе с переводом inbox в DONE, статусом платежа или строкой `payments.refunds`. Relay `payments-relay-1/2`, лидер по `payments.distlock` |
| Подписчики | `booking.inbound`: PaymentReceived, PaymentFailed, RefundIssued. У PaymentStarted рабочих подписчиков нет, только аудит |
| Нужен ли порядок | Нет. Booking решает по текущему состоянию под блокировками мероприятия и брони.<br>PaymentReceived подтверждает бронь, только если она в PENDING_PAYMENT и не истекла. Иначе, если это не принятый бронью платёж, Booking отправляет RefundRequested на него.<br>PaymentFailed ничего не меняет: бронь остаётся PENDING_PAYMENT, можно платить снова.<br>RefundIssued завершает возврат, только если `payment_id` совпадает с принятым, бронь в REFUNDING и есть отмена в REFUND_REQUESTED. Иначе это возврат лишнего платежа, и Booking только отмечает сообщение |
| Семантика доставки | At least once |
| Идемпотентность | Payments создаёт результат один раз: завершение проходит, только если строка inbox перешла из IN_PROGRESS в DONE.<br>Booking: `MarkProcessed` в `booking.inbox` той же транзакцией, что и изменение брони. Плюс проверки состояния: повторный PaymentReceived принятого платежа ничего не делает, потому что `payment_id` совпадает |
| Что делать с ошибками | Сразу в `booking.inbound.dlq`: брони нет, сумма в PaymentReceived не совпадает с суммой брони, booking_id или payment_id не UUID, битый payload. PaymentReceived в этой DLQ значит, что деньги списаны, а бронь не подтверждена и возврат не запрошен, поэтому такие сообщения дежурный разбирает первыми. Возврат без исправления причины упадёт так же: тело то же.<br>Недоступная база: повторы 1, 5, 25 с, затем DLQ.<br>Опоздавший платёж ошибкой не считается: на него уходит возврат |
| Куда смотреть дежурному | `booking.inbound.dlq`, сообщения с `x-original-routing-key = payments.*`.<br>Оплачено, но не принято бронью и не возвращено: `SELECT p.payment_id, p.booking_id FROM payments.payments p JOIN booking.bookings b USING (booking_id) WHERE p.status = 'SUCCEEDED' AND b.payment_id IS DISTINCT FROM p.payment_id AND NOT EXISTS (SELECT 1 FROM payments.refunds r WHERE r.payment_id = p.payment_id)`. Строка видна и пока PaymentReceived или возврат опоздавшего платежа ещё в пути.<br>Отставание `payments.outbox`, лидер в `payments.distlock`.<br>Логи: `docker compose logs payments-relay-1 payments-relay-2 booking` |

## Поток 5. События брони (Booking → Ticketing, Waitlist, аудит)

| Пункт | Ответ |
|---|---|
| Сообщения | BookingCreated (`booking.booking.created`), SeatsHeld (`booking.seats.held`), BookingConfirmed (`booking.booking.confirmed`), BookingCancelled (`booking.booking.cancelled`), BookingExpired (`booking.booking.expired`), BookingRefunded (`booking.booking.refunded`) |
| Владелец | Booking.<br>BookingCreated и SeatsHeld: `POST /bookings`. SeatsHeld также при удержании мест по предложению Waitlist.<br>BookingConfirmed: обработка PaymentReceived.<br>BookingCancelled: `POST /bookings/{id}/cancel`.<br>BookingExpired: фоновая задача раз в `EXPIRY_INTERVAL_MS` (по умолчанию 5 с) переводит в EXPIRED брони OFFERED и PENDING_PAYMENT с истёкшим сроком.<br>BookingRefunded: обработка RefundIssued |
| Ключ | `aggregate_id` = booking_id. Payload у всех шести: снимок брони `{booking_id, event_id, user_id, state, amount, currency, expires_at, seat_ids, source_offer_id}` |
| Версия схемы и сущности | `schema_version` 1. `aggregate_version` = `bookings.version`: 1 у BookingCreated и SeatsHeld, версия после перехода у остальных. Получатели версию не сравнивают |
| Способ публикации | `booking.outbox` в транзакции перехода. BookingCancelled, BookingExpired и BookingRefunded пишутся той же транзакцией, что и передача мест в Waitlist (SeatsHandedToWaitlist, поток 6). Relay `booking-relay-1/2` |
| Подписчики | BookingConfirmed → `ticketing.inbound`: выпуск билетов.<br>BookingExpired → `waitlist.inbound`: закрытие предложения Waitlist, если бронь создана по нему (`source_offer_id` не null); бронь прямой покупки Waitlist пропускает.<br>BookingCreated, SeatsHeld, BookingCancelled, BookingRefunded: только аудит |
| Нужен ли порядок | Ticketing: нет. Важно одно: билеты не должны появиться после аннулирования, и это решает блокировка, а не порядок сообщений. Выпуск и аннулирование идут под блокировкой ворот брони (`booking_gates ... FOR UPDATE`): если TicketsAnnulRequested пришёл раньше, ворота уже ANNULLED, и запоздавший BookingConfirmed ничего не выпустит.<br>Waitlist: да. BookingExpired идёт через inbox в порядке остальных сообщений мероприятия (`aggregate_key` = event_id из снимка). Обработчик BookingExpired разбирает и случай, когда OfferHoldConfirmed опоздал (например, его вставка в inbox ушла на повтор) и предложение ещё в HOLD_REQUESTED |
| Семантика доставки | At least once |
| Идемпотентность | Ticketing: `MarkProcessed` в `ticketing.inbox` плюс `UNIQUE (booking_id, seat_id)` у билетов с `ON CONFLICT DO NOTHING`. TicketIssued пишется, только если создан хотя бы один билет.<br>Waitlist: `waitlist.inbox.message_id` UNIQUE. Переходы предложения OFFERED → EXPIRED и ACCEPTED → LAPSED проверяют текущий статус и срабатывают один раз |
| Что делать с ошибками | Ticketing, сразу в `ticketing.inbound.dlq`: message_id, booking_id, event_id или seat_id не UUID, пустой user_id, бронь без мест, неизвестный type.<br>Waitlist: без event_id или с event_id не UUID сообщение уходит в `waitlist.inbound.dlq`; если предложения с этим `source_offer_id` нет или booking_id не UUID, строка inbox становится DEAD.<br>Недоступная база: повторы, затем DLQ или DEAD.<br>Если фоновая задача не смогла перевести бронь в EXPIRED, она пишет в лог `failed to expire booking <id>` (WARNING) и повторит на следующем проходе, через `EXPIRY_INTERVAL_MS` |
| Куда смотреть дежурному | `ticketing.inbound.dlq`, `waitlist.inbound.dlq`, DEAD в `waitlist.inbox`.<br>Подтверждённые брони без билетов: `SELECT b.booking_id FROM booking.bookings b WHERE b.state = 'CONFIRMED' AND NOT EXISTS (SELECT 1 FROM ticketing.tickets t WHERE t.booking_id = b.booking_id)`.<br>Брони, которые давно должны были истечь: `SELECT booking_id, state, expires_at FROM booking.bookings WHERE state IN ('OFFERED', 'PENDING_PAYMENT') AND expires_at < now() - interval '1 minute'`.<br>Логи: `docker compose logs booking booking-relay-1 booking-relay-2 ticketing waitlist` |

## Поток 6. Передача мест в Waitlist (Booking ⇄ Waitlist)

| Пункт | Ответ |
|---|---|
| Сообщения | SeatsHandedToWaitlist (`waitlist.seats.handed`, команда), HoldOfferRequested (`booking.offer.hold`, команда), OfferHoldConfirmed (`waitlist.offer.held`, ответ), OfferHoldRejected (`waitlist.offer.rejected`, ответ), SeatsReleaseAllowed (`booking.handoff.release`, ответ на передачу мест) |
| Владелец | Контракт принадлежит получателю.<br>Waitlist: SeatsHandedToWaitlist, OfferHoldConfirmed, OfferHoldRejected (отправляет Booking).<br>Booking: HoldOfferRequested, SeatsReleaseAllowed (отправляет Waitlist).<br>Цикл: освободившиеся места брони (отмена, истечение, возврат) Booking переводит в WAITLIST_PENDING и передаёт в Waitlist, по одной передаче со своим `handoff_id` на секцию. Waitlist кладёт места в пул и просит удержать их для первой заявки в очереди секции. Booking удерживает (бронь OFFERED) или отказывает. Места, которые никому не нужны, Waitlist отпускает обратно в продажу |
| Ключ | `aggregate_id` = event_id у всех пяти.<br>SeatsHandedToWaitlist: `{handoff_id, event_id, section, seat_ids}`, один `handoff_id` на передачу секции.<br>HoldOfferRequested (`seats`), OfferHoldRejected (`valid_seats`) и SeatsReleaseAllowed (`seats`) несут места парами `{seat_id, handoff_id}`.<br>OfferHoldConfirmed: `{offer_id, booking_id, event_id, expires_at}`, мест в нём нет.<br>Ответ на удержание связан с запросом через `offer_id` |
| Версия схемы и сущности | `schema_version` 1. SeatsHandedToWaitlist, OfferHoldConfirmed, OfferHoldRejected несут текущую `sale_events.version` без увеличения, HoldOfferRequested и SeatsReleaseAllowed несут 1. Версии никто не сравнивает. Версию места заменяет `handoff_id`: Booking выполняет решение по месту, только если место всё ещё WAITLIST_PENDING с тем же `handoff_id` |
| Способ публикации | Booking: `booking.outbox` в транзакции отмены, истечения или возврата (передача мест) и в транзакции обработки HoldOfferRequested (ответ).<br>Waitlist: `waitlist.outbox` в транзакции обработчика inbox (`waitlist-workers`; распределение пула под блокировкой очереди секции) и в транзакции `POST /waitlist/entries` (новая заявка тоже запускает распределение).<br>Relay `booking-relay-1/2` и `waitlist-relay-1/2` |
| Подписчики | `waitlist.inbound` → `waitlist.inbox` → workers: SeatsHandedToWaitlist, OfferHoldConfirmed, OfferHoldRejected.<br>`booking.inbound`: HoldOfferRequested, SeatsReleaseAllowed |
| Нужен ли порядок | В Waitlist нужен. Очередь секции строго FIFO, а ответы на удержание, новые передачи и закрытие продаж по мероприятию должны применяться в порядке поступления. Защита: полный inbox с порядком по event_id и блокировка строки очереди секции `waitlist.queues ... FOR UPDATE`; порядок блокировок queues → entries → offers → pool.<br>В Booking не нужен. Каждое место проверяется по `handoff_id` под блокировкой мероприятия. Устаревший HoldOfferRequested получает OfferHoldRejected, устаревшее разрешение SeatsReleaseAllowed место просто пропускает. Сообщения обрабатываются параллельно (prefetch 10), блокировка мероприятия выстраивает их по одному |
| Семантика доставки | At least once |
| Идемпотентность | Booking: `MarkProcessed` в `booking.inbox`. HoldOfferRequested: если бронь с этим `source_offer_id` уже есть, ничего не делается; `bookings.source_offer_id` UNIQUE не даст создать вторую. SeatsReleaseAllowed переводит место в FREE, только если оно ещё WAITLIST_PENDING с тем же `handoff_id`, повтор найдёт FREE и пропустит.<br>Waitlist: `waitlist.inbox.message_id` UNIQUE; места в пул добавляются `ON CONFLICT (event_id, seat_id) DO UPDATE SET handoff_id`; OfferHoldConfirmed и OfferHoldRejected применяются только к предложению в HOLD_REQUESTED |
| Что делать с ошибками | Booking, сразу в `booking.inbound.dlq`: мероприятия нет, идентификатор не UUID, место повторяется, `seat_ids` не совпадает с `seats`, нет пользователя или мест.<br>Бизнес-исходы, не ошибки: место уже ушло в другую передачу или бронь, тогда Booking отвечает `OfferHoldRejected {reason: "stale handoff", valid_seats}` и места не трогает (годные Waitlist вернёт в пул, устаревшие выбросит). Очереди для секции нет (продажи не открывались), тогда Waitlist сразу отвечает SeatsReleaseAllowed, и места возвращаются в продажу.<br>Waitlist: сообщение без event_id или с event_id не UUID сразу уходит в `waitlist.inbound.dlq`; строка inbox в DEAD: предложение или его очередь не найдены, идентификатор не UUID, нет секции.<br>Недоступная база: в Booking повторы 1, 5, 25 с, затем `booking.inbound.dlq`; в Waitlist паузы 0.5, 1, 2, 4 с, после 5-й неудачи DEAD |
| Куда смотреть дежурному | Карантин: `SELECT id, type, aggregate_key, attempts, last_error FROM waitlist.inbox WHERE status = 'DEAD'`, в логе `waitlist` строка `is DEAD, the event is quarantined`.<br>Места, ждущие решения Waitlist: `SELECT event_id, section, count(*) FROM booking.event_seats WHERE state = 'WAITLIST_PENDING' GROUP BY 1, 2` и пул `SELECT * FROM waitlist.pool WHERE event_id = '<id>'`. Места могут законно ждать, если первой заявке нужно больше мест, чем есть в пуле.<br>Удержания без ответа: `SELECT offer_id, event_id, created_at FROM waitlist.offers WHERE status = 'HOLD_REQUESTED' ORDER BY created_at`.<br>`booking.inbound.dlq` с `x-original-routing-key` `booking.offer.hold` или `booking.handoff.release`; `waitlist.inbound.dlq` с `waitlist.seats.handed`, `waitlist.offer.held` или `waitlist.offer.rejected`.<br>Логи: `docker compose logs waitlist waitlist-relay-1 waitlist-relay-2 booking` |

## Поток 7. События Waitlist (Waitlist → Booking, Notifications, аудит)

| Пункт | Ответ |
|---|---|
| Сообщения | WaitlistJoined (`waitlist.entry.joined`), WaitlistOfferCreated (`waitlist.offer.created`), WaitlistOfferAccepted (`waitlist.offer.accepted`), WaitlistOfferExpired (`waitlist.offer.expired`) |
| Владелец | Waitlist.<br>WaitlistJoined: `POST /waitlist/entries`.<br>WaitlistOfferCreated: Booking подтвердил удержание (OfferHoldConfirmed), предложение переходит HOLD_REQUESTED → OFFERED. Если подтверждение опоздало и раньше пришёл BookingExpired, сообщение создаёт обработчик BookingExpired.<br>WaitlistOfferAccepted: `POST /waitlist/offers/{id}/accept`.<br>WaitlistOfferExpired: BookingExpired для предложения в OFFERED (или в HOLD_REQUESTED, если подтверждение опоздало) |
| Ключ | `aggregate_id` = event_id. `offer_id`, `entry_id`, `booking_id` и `user_id` лежат в payload |
| Версия схемы и сущности | `schema_version` 1, `aggregate_version` 1 у всех четырёх |
| Способ публикации | `waitlist.outbox` в транзакции HTTP-запроса (Joined, Accepted) или обработчика inbox (Created, Expired). Relay `waitlist-relay-1/2`, лидер по `waitlist.distlock` |
| Подписчики | WaitlistOfferAccepted → `booking.inbound`: бронь OFFERED переходит в PENDING_PAYMENT, у пользователя `PAY_AFTER_ACCEPT_SECONDS` (по умолчанию 600 с) на оплату.<br>WaitlistOfferCreated и WaitlistOfferExpired → `notifications.inbound`: уведомления `offer` и `offer_expired`.<br>WaitlistJoined: только аудит |
| Нужен ли порядок | Нет.<br>Booking применяет принятие, только если бронь в OFFERED, её `source_offer_id` равен `offer_id`, пользователь тот же, срок не истёк, продажи открыты и мероприятие не началось. Иначе ничего не меняет, и бронь истекает штатно. Waitlist потом получит BookingExpired и переведёт принятое предложение в LAPSED.<br>Notifications: каждое сообщение даёт отдельное уведомление. Если `offer_expired` придёт раньше `offer`, пользователь всё равно получит оба |
| Семантика доставки | At least once |
| Идемпотентность | Booking: `MarkProcessed` плюс переход только из OFFERED.<br>Notifications: `MarkProcessed` в `notifications.inbox` и `INSERT INTO notifications.sent ... ON CONFLICT (message_id) DO NOTHING` в одной транзакции (`sent.message_id` UNIQUE). Строка в логе пишется только после COMMIT.<br>На стороне Waitlist повторное принятие отвечает 202 тем же телом и нового сообщения не создаёт |
| Что делать с ошибками | Booking, сразу в `booking.inbound.dlq`: брони нет, offer_id или booking_id не UUID.<br>Notifications, сразу в `notifications.inbound.dlq`: неизвестный type, message_id не UUID, payload не объект, нет или пустой user_id.<br>Недоступная база: повторы 1, 5, 25 с, затем DLQ |
| Куда смотреть дежурному | Принятые предложения с непереведённой бронью: `SELECT offer_id, booking_id FROM waitlist.offers WHERE status = 'ACCEPTED'` и сверка с `SELECT state, expires_at FROM booking.bookings WHERE booking_id = '<id>'`.<br>Уведомления: `SELECT kind, count(*) FROM notifications.sent GROUP BY kind`, в логе `notifications` строки `notify <user>: <kind>`.<br>`notifications.inbound.dlq`, `booking.inbound.dlq`, отставание `waitlist.outbox`.<br>Логи: `docker compose logs waitlist-relay-1 waitlist-relay-2 booking notifications` |

## Поток 8. Аннулирование билетов при возврате (Booking ⇄ Ticketing)

| Пункт | Ответ |
|---|---|
| Сообщения | TicketsAnnulRequested (`ticketing.annul.requested`, команда), TicketsAnnulled (`booking.annul.done`, ответ), TicketsAnnulRejected (`booking.annul.rejected`, ответ) |
| Владелец | TicketsAnnulRequested: контракт Ticketing, отправляет Booking по `POST /bookings/{id}/refund`. Бронь CONFIRMED переходит в REFUNDING, создаётся отмена в ANNUL_REQUESTED.<br>Ответы: контракт Booking, отправляет Ticketing.<br>Деньги возвращаются только после TicketsAnnulled: билеты сначала аннулируются, чтобы по ним не прошли после возврата |
| Ключ | `aggregate_id` = booking_id. `cancellation_id` в payload связывает ответ с запросом |
| Версия схемы и сущности | `schema_version` 1. TicketsAnnulRequested несёт `bookings.version` после перехода в REFUNDING, ответы несут 1. Версии никто не сравнивает |
| Способ публикации | `booking.outbox` в транзакции запроса на возврат (HTTP с Idempotency-Key). `ticketing.outbox` в транзакции обработки команды. Relay `booking-relay-1/2` и `ticketing-relay-1/2` |
| Подписчики | `ticketing.inbound`: команда. `booking.inbound`: оба ответа |
| Нужен ли порядок | Нет. Возврат идёт по шагам (сага: цепочка локальных транзакций в разных сервисах): Booking просит аннулировать билеты, Ticketing отвечает, и только после ответа Booking просит Payments вернуть деньги. Ответ не может обогнать свою команду. Гонки внутри Ticketing решает блокировка ворот брони `booking_gates ... FOR UPDATE`, а не порядок сообщений. Если аннулирование раньше, ворота становятся ANNULLED: запоздавший BookingConfirmed билетов не выпустит, проход получит отказ `cancelled`. Если раньше проход, `checked_in = true`, и аннулирование отклоняется.<br>Booking применяет ответ, только пока отмена в ANNUL_REQUESTED (строка под `FOR UPDATE`) |
| Семантика доставки | At least once |
| Идемпотентность | Ticketing: `MarkProcessed` в `ticketing.inbox`. Повтор команды после ANNULLED даёт тот же TicketsAnnulled, обновления идут с условием `state <> 'ANNULLED'` и `state <> 'CANCELLED'`.<br>Booking: `MarkProcessed`; ответ переводит отмену из ANNUL_REQUESTED один раз, повторный ответ ничего не меняет. Частичный уникальный индекс `cancellations (booking_id) WHERE state <> 'REJECTED'` не даёт завести второй активный возврат |
| Что делать с ошибками | Ticketing, сразу в `ticketing.inbound.dlq`: cancellation_id, booking_id или event_id не UUID.<br>Booking, сразу в `booking.inbound.dlq`: cancellation_id или booking_id не UUID, брони нет, отмены нет, у возвращаемой брони нет `payment_id`.<br>Бизнес-исход: посетитель уже прошёл. Ticketing отвечает `TicketsAnnulRejected {reason: "checked in"}`, Booking переводит отмену в REJECTED, а бронь из REFUNDING обратно в CONFIRMED.<br>Недоступная база: повторы 1, 5, 25 с, затем DLQ |
| Куда смотреть дежурному | Зависшие возвраты: `SELECT cancellation_id, booking_id, state, updated_at FROM booking.cancellations WHERE state IN ('ANNUL_REQUESTED', 'REFUND_REQUESTED') ORDER BY updated_at`.<br>Ворота брони: `SELECT * FROM ticketing.booking_gates WHERE booking_id = '<id>'`.<br>`ticketing.inbound.dlq`, `booking.inbound.dlq` с `x-original-routing-key = booking.annul.*`, отставание `ticketing.outbox`.<br>Логи: `docker compose logs ticketing ticketing-relay-1 ticketing-relay-2 booking` |

## Поток 9. Билеты и проход (Ticketing → Notifications, аудит)

| Пункт | Ответ |
|---|---|
| Сообщения | TicketIssued (`ticketing.ticket.issued`), AttendeeCheckedIn (`ticketing.checkin.accepted`), CheckInRejected (`ticketing.checkin.rejected`) |
| Владелец | Ticketing. TicketIssued появляется при обработке BookingConfirmed. AttendeeCheckedIn и CheckInRejected появляются при сканировании QR-кода на входе (`POST /checkins`) |
| Ключ | TicketIssued: `aggregate_id` = booking_id, в payload все билеты брони. AttendeeCheckedIn и CheckInRejected: `aggregate_id` = ticket_id |
| Версия схемы и сущности | `schema_version` 1. TicketIssued несёт 1: все новые билеты в версии 1. AttendeeCheckedIn несёт `tickets.version` после перехода в USED, CheckInRejected текущую версию билета. Версии никто не сравнивает |
| Способ публикации | `ticketing.outbox` той же транзакцией, что и билеты или проход. Relay `ticketing-relay-1/2`, лидер по `ticketing.distlock`. Неизвестный токен получает 404 без сообщения |
| Подписчики | TicketIssued → `notifications.inbound`, уведомление `tickets`.<br>AttendeeCheckedIn, CheckInRejected: только аудит |
| Нужен ли порядок | Нет. Это факты, которые друг друга не отменяют, а уведомление о билетах ни от чего не зависит. Гонку прохода с возвратом решает блокировка ворот брони (поток 8), а не порядок сообщений |
| Семантика доставки | At least once |
| Идемпотентность | TicketIssued пишется, только если вставка создала хотя бы один билет; повторный BookingConfirmed сообщения не даёт.<br>Notifications: `MarkProcessed` плюс `sent.message_id` UNIQUE.<br>Проход: одна транзакция под блокировкой ворот, `checkins.ticket_id` UNIQUE. Idempotency-Key для прохода не нужен: повторный скан получает 409 `already used` и CheckInRejected, это новый факт, а не дубль |
| Что делать с ошибками | Notifications, сразу в `notifications.inbound.dlq`: неизвестный type, message_id не UUID, payload не объект, нет или пустой user_id. Недоступная база: повторы 1, 5, 25 с, затем DLQ.<br>Отказы на входе (`cancelled`, `already used`, `wrong event`) не ошибки: ответ 409 и сообщение CheckInRejected |
| Куда смотреть дежурному | Выпущенные билеты без уведомления: `SELECT o.message_id, o.aggregate_id FROM ticketing.outbox o WHERE o.routing_key = 'ticketing.ticket.issued' AND o.sent_at IS NOT NULL AND NOT EXISTS (SELECT 1 FROM notifications.sent s WHERE s.message_id = o.message_id)`.<br>Подтверждённые брони без билетов: запрос из потока 5.<br>Проходы брони: `SELECT * FROM ticketing.checkins WHERE booking_id = '<id>'`.<br>`notifications.inbound.dlq`, отставание `ticketing.outbox`.<br>Логи: `docker compose logs ticketing ticketing-relay-1 ticketing-relay-2 notifications` |

## DLQ

### Устройство

Для каждой из шести рабочих очередей `Topology` объявляет четыре дополнительные: три очереди задержки и DLQ.

| Очередь | Аргументы | Назначение |
|---|---|---|
| `<очередь>` | `x-dead-letter-exchange: ""`, `x-dead-letter-routing-key: <очередь>.dlq` | Рабочая. Аргументы служат страховкой на уровне брокера: сообщение, отклонённое без requeue, попадёт в DLQ, а не пропадёт. Наш код так не отклоняет: при исключении в обработчике userver возвращает сообщение в очередь |
| `<очередь>.wait.1s`, `.wait.5s`, `.wait.25s` | `x-message-ttl` 1 000, 5 000 и 25 000 мс; `x-dead-letter-exchange: ""`, `x-dead-letter-routing-key: <очередь>` | Пауза перед повтором. Потребителей нет: когда TTL истекает, брокер возвращает сообщение в рабочую очередь. На каждую паузу своя очередь, потому что RabbitMQ проверяет TTL только у сообщения в голове очереди |
| `<очередь>.dlq` | без TTL и без ограничения длины | Сообщения, которые обработать не удалось. Лежат, пока их не разберут |

Итого DLQ шесть: `payments.commands.dlq`, `booking.inbound.dlq`, `events.inbound.dlq`, `waitlist.inbound.dlq`, `ticketing.inbound.dlq`, `notifications.inbound.dlq`. У `ticketing.audit` ни очередей задержки, ни DLQ нет.

Куда `ReliableConsumer` отправляет сообщение:

1. Обработчик завершился без исключения: ack.
2. `PermanentError`: копия сразу в `<очередь>.dlq` с `x-error-class: PermanentError`, без повторов.
3. `BusyError` (только Payments, команду сейчас держит другой экземпляр): копия в `.wait.1s`, попытка не засчитывается.
4. Любое другое исключение: копия сначала в `.wait.1s`, потом в `.wait.5s` и `.wait.25s`. Четвёртая неудача отправляет сообщение в `<очередь>.dlq` с `x-error-class: RetriesExhausted`. Всего четыре попытки и три паузы.

Копия уходит через default exchange с publisher confirm, и только после подтверждения оригинал получает ack. Если публикация копии не удалась, исключение выходит из обработчика, userver возвращает оригинал в рабочую очередь, и сообщение не теряется.

### Классификация ошибок

| Класс | Примеры из кода | Что происходит |
|---|---|---|
| Постоянная (`PermanentError`) | битый JSON, `schema_version` не 1, неизвестный type, нет обязательного поля, идентификатор не UUID, сущности нет там, где она обязана быть, не сошлась сумма, ошибка данных Postgres, 4xx провайдера, кроме 402 на списание и 429, отказ провайдера в возврате (402 на refund) | сразу DLQ, повтор вернёт то же самое |
| Временная | недоступная база, сеть, 429 и 5xx провайдера, таймаут | повторы через 1, 5 и 25 с, затем DLQ с `RetriesExhausted` |
| Занято (`BusyError`) | Payments: живая аренда чужого экземпляра | пауза 1 с, попытки не тратятся |
| Бизнес-исход | опоздавший платёж, отказ банка (402), устаревшая передача мест, проход раньше возврата, принятие после истечения, устаревшая версия в Events | не ошибка: ack и, где нужно, ответное сообщение (RefundRequested, PaymentFailed, OfferHoldRejected, TicketsAnnulRejected) |

### Заголовки

Тело в DLQ совпадает с оригиналом байт в байт, вместе с тем же `message_id`. Диагностика лежит в заголовках, их ставит `ReliableConsumer`:

| Заголовок | Что внутри |
|---|---|
| `x-error-class` | `PermanentError` или `RetriesExhausted` |
| `x-error` | текст исключения |
| `x-attempts` | номер попытки, на которой сообщение ушло в DLQ: 1, если постоянная ошибка случилась с первой попытки; 2 - 4, если до неё были временные; 4 после исчерпания повторов |
| `x-first-attempt-at` | время первой попытки, миллисекунды Unix. Ставится один раз и переживает очереди задержки |
| `x-dead-at` | время отправки в DLQ, миллисекунды Unix |
| `x-original-routing-key` | исходный routing key. Ставится при первой попытке: после очереди задержки сообщение возвращается с routing key, равным имени рабочей очереди |
| `x-service` | сервис-получатель, префикс имени очереди: `payments`, `booking`, `events`, `waitlist`, `ticketing`, `notifications` |

Если сообщение уже повторялось, у него есть ещё служебный счётчик повторов `x-attempt` и заголовок `x-death`, который RabbitMQ добавляет при выходе из очереди задержки по TTL.

### Inbox Waitlist: второй DLQ

Waitlist отказался от повторов через брокер для обработки сообщений, потому что повторы ломают порядок, а очередь секции строго FIFO. Брокерные очереди задержки и DLQ у `waitlist.inbound` обслуживают только приёмник. В `waitlist.inbound.dlq` сразу уходит сообщение, которое нельзя даже положить в inbox: битый JSON, не та версия схемы, неизвестный type, message_id не UUID, нет event_id или он не UUID. Если не удалась сама вставка (недоступна база), сообщение идёт на обычные повторы 1, 5, 25 с.

После вставки приёмник отвечает ack, и дальше судьба сообщения записана в таблице `waitlist.inbox`:

- `NEW`: ждёт обработки, не раньше `next_attempt_at`;
- `DONE`: обработано;
- `DEAD`: постоянная ошибка (`PermanentError`, ошибка данных Postgres) или пятая неудачная попытка.

При временной ошибке worker откатывается к точке сохранения сразу после захвата строки и в той же транзакции записывает `attempts + 1`, `last_error` и следующую попытку через 0.5 · 2^(attempts − 1) с: 0.5, 1, 2, 4 с. Обычно строка остаётся заблокированной, пока попытка не записана, поэтому другой worker не повторит её без паузы. Исключение: сломалась сама транзакция (обрыв соединения, сбой COMMIT). Тогда worker откатывает её и пишет попытку отдельной транзакцией, и в этот короткий промежуток строку может взять другой worker.

Worker берёт сообщение, только если все более ранние сообщения того же мероприятия уже DONE. Поэтому строка в DEAD держит все последующие сообщения своего мероприятия: мероприятие уходит в карантин, остальные мероприятия обрабатываются дальше. В лог `waitlist` пишется ERROR `waitlist inbox message <id> (<type>) is DEAD, the event is quarantined`.

Снять карантин после исправления причины:

```sql
UPDATE waitlist.inbox
   SET status = 'NEW', attempts = 0, next_attempt_at = clock_timestamp()
 WHERE id = <id>;
```

`next_attempt_at` сбрасывать не обязательно, без этого сообщение подождёт остаток последней паузы (до 8 с). Если сообщение применять не нужно, его закрывают без обработки, и это тоже снимает карантин: `UPDATE waitlist.inbox SET status = 'DONE', last_error = 'discarded: <причина>' WHERE id = <id>`.

### Владелец и процесс разбора

DLQ принадлежит команде получателя: `payments.commands.dlq` разбирает Payments, `booking.inbound.dlq` Booking, `events.inbound.dlq` Events, `waitlist.inbound.dlq` и строки DEAD в `waitlist.inbox` Waitlist, `ticketing.inbound.dlq` Ticketing, `notifications.inbound.dlq` Notifications. В норме все DLQ пустые и строк DEAD нет. Любое сообщение там - повод завести задачу.

1. **Заметить.** Любое сообщение в любой `.dlq` или строка `status = 'DEAD'` в `waitlist.inbox`.
2. **Сгруппировать.** RabbitMQ UI http://127.0.0.1:25673 → Queues → `<очередь>.dlq` → Get messages с режимом «Nack message requeue true» (сообщения остаются в очереди). Группировать по `x-error-class`, `x-error` и `x-original-routing-key`. Для Waitlist: `SELECT type, last_error, count(*) FROM waitlist.inbox WHERE status = 'DEAD' GROUP BY 1, 2`.
3. **Исправить причину:** данные, код получателя, доступность провайдера или базы.
4. **Вернуть выборочно.** Только исправленную группу и с тем же телом (значит, с тем же `message_id`). Сначала одно сообщение: по логу получателя и по данным проверить, что оно применилось, потом остальные. В UI: Queues → рабочая очередь → Publish message. Публиковать через default exchange с routing key, равным имени рабочей очереди, а не в `ticketing.events`: иначе сообщение снова попадёт во все очереди, привязанные к его ключу (например, `booking.sales.opened` уйдёт и в Events, и в Waitlist), и в аудит. Заголовок `x-attempt` при возврате убрать, иначе сообщение с `RetriesExhausted` после первой же временной ошибки снова уйдёт в DLQ. Дубли безопасны: их отсекут inbox получателя и ключ идемпотентности у провайдера. Строки DEAD в inbox Waitlist возвращаются не через брокер, а `UPDATE` из предыдущего раздела.
5. **Выбросить с причиной.** RabbitMQ не удаляет сообщение из середины очереди, поэтому сообщения забирают с головы DLQ (Get messages, режим «Automatic ack»), сохраняют тело и заголовки, нужные возвращают по шагу 4, а ненужные записывают в задачу вместе с причиной. Строку inbox Waitlist закрывают как DONE.

### Чего пока нет

- Автоматического алерта на непустую DLQ и на строки DEAD: дежурный смотрит сам.
- Утилиты redrive: возврат из DLQ делается руками через RabbitMQ UI или HTTP API.
- Ограничения на размер и срок хранения DLQ: сообщения лежат там, пока их не разберут.
- Способа завершить возврат, от которого отказался провайдер (402 на refund, поток 3): бронь остаётся в REFUNDING, отмена в REFUND_REQUESTED, а перевести их дальше может только RefundIssued.

Проверка механизма есть в хаос-тесте `tests/chaos.py`: битое сообщение и неизвестный type, отправленные в `payments.commands` и `waitlist.inbound`, уходят в DLQ с одной попыткой и `x-error-class = PermanentError`, а после прогона все `.dlq` пусты и в `waitlist.inbox` нет строк не в DONE.
