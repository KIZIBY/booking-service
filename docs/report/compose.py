"""Собирает три отчёта (темы 8, 9, 10) из docs/event_catalog.md и README.md.

python3 compose.py <repo> <out_dir>
Пишет в out_dir файлы topic8.md, topic9.md, topic10.md. Имена docx задаёт build.sh.
"""
import re
import sys
from pathlib import Path

repo, out_dir = Path(sys.argv[1]), Path(sys.argv[2])
catalog = (repo / "docs/event_catalog.md").read_text()
readme = (repo / "README.md").read_text()


def blocks(text):
    """Абзацы, списки, таблицы и код как отдельные блоки (разделитель: пустая строка вне кода)."""
    out, cur, in_code = [], [], False
    for line in text.split("\n"):
        if line.startswith("```"):
            in_code = not in_code
        if not line.strip() and not in_code:
            if cur:
                out.append("\n".join(cur))
                cur = []
            continue
        cur.append(line)
    if cur:
        out.append("\n".join(cur))
    return out


def between(text, start, end=None):
    i = text.index(start) + len(start)
    j = text.index(end, i) if end else len(text)
    return text[i:j].strip("\n")


def readme_block(prefix, follow=0, strip_lead=False):
    """Блок README, начинающийся с prefix, и follow следующих за ним блоков."""
    bs = blocks(readme)
    k = next(n for n, b in enumerate(bs) if b.startswith(prefix))
    picked = bs[k:k + 1 + follow]
    if strip_lead:
        picked[0] = re.sub(r"^\*\*[^*]+\*\*\s*", "", picked[0])
    return "\n\n".join(picked)


def readme_run(first, last):
    """Подряд идущие блоки README от блока, начинающегося с first, до блока с last включительно."""
    bs = blocks(readme)
    a = next(n for n, b in enumerate(bs) if b.startswith(first))
    b = next(n for n, x in enumerate(bs) if x.startswith(last) and n >= a)
    return "\n\n".join(bs[a:b + 1])


def without_code(text):
    return "\n\n".join(b for b in blocks(text) if not b.startswith("```"))


def merge_flow_column(text):
    """В сводной таблице колонка «Поток» уходит в скобки к сообщению: на A4 не хватает ширины."""
    out = []
    for line in text.split("\n"):
        cells = line.strip().strip("|").split("|") if line.startswith("| ") else None
        if cells and len(cells) == 7 and cells[0].strip() == "Поток":
            out.append("| Сообщение (поток) |" + "|".join(cells[2:]) + "|")
        elif cells and len(cells) == 7 and cells[0].strip().isdigit():
            out.append(f"| {cells[1].strip()} ({cells[0].strip()}) |" + "|".join(cells[2:]) + "|")
        elif line.startswith("|---") and line.count("|") == 8:
            out.append("|---|---|---|---|---|---|")
        else:
            out.append(line)
    return "\n".join(out)


STACK = ("Система бронирования билетов состоит из шести сервисов на C++ и userver 3.3: Events, Booking, "
         "Payments, Waitlist, Ticketing и заглушка уведомлений Notifications. PostgreSQL 16 (отдельная схема "
         "на сервис), RabbitMQ 3.13 и Redis 7 запускаются в Docker Compose. Платёжного провайдера заменяет "
         "имитатор: у него своя схема, он помнит Idempotency-Key и по настройке отвечает ошибкой, в том числе "
         "уже после списания. Пути к файлам ниже указаны от каталога booking.")

# ---------- тема 8 ----------
cat_intro = blocks(catalog)[1]
cat_rules = between(catalog, "## Общие правила\n", "## Сводная таблица")
cat_summary = merge_flow_column(between(catalog, "## Сводная таблица\n", "## Очереди"))
cat_queues = between(catalog, "## Очереди\n", "## Поток 1.")
cat_flows = re.sub(r"^## ", "### ", "## Поток 1." + between(catalog, "## Поток 1.", "## DLQ"), flags=re.M)
cat_dlq = between(catalog, "## DLQ\n")

topic8 = f"""# Тема 8. Каталог событий системы бронирования билетов

Документ закрывает задание темы 8: для каждого потока сообщений проекта заполнены владелец, ключ, версия схемы и версия сущности, способ публикации, подписчики, нужен ли порядок, семантика доставки, идемпотентность, что делать с ошибками и куда смотреть дежурному. Отдельный раздел описывает DLQ.

{STACK}

## Где что находится

| Пункт задания | Раздел документа | Где в коде |
|---|---|---|
| Таблица на каждый поток: владелец, ключ, версии, публикация, подписчики, порядок, доставка, идемпотентность, ошибки, дежурный | 5, карточка на каждый из 9 потоков | `docs/event_catalog.md`; контракты сообщений в `docs/spec.md`, раздел 2 |
| Общие правила: конверт сообщения, версия схемы и версия сущности, транспорт | 2 | `src/common/messaging.cpp`: `PutOutbox`, `ParseMessage`, `Topology` |
| Список всех 31 сообщения | 3 | вызовы `PutOutbox` в `src/<сервис>/` |
| Очереди и привязки routing key | 4 | `src/common/messaging.cpp`: `Queues()`; очереди потребителей в `configs/<сервис>.yaml` |
| DLQ | 6 | `src/common/messaging.cpp`: `Topology` (очереди `.wait.*` и `.dlq`), `ReliableConsumer::Process`; карантин inbox Waitlist в `src/waitlist/inbox.cpp` |

## Общие правила

{cat_intro}

{cat_rules}

## Сводная таблица сообщений

{cat_summary}

## Очереди

{cat_queues}

## Потоки сообщений

{cat_flows}

## Dead letter queue

{cat_dlq}
"""

# ---------- тема 9 ----------
chaos = without_code(between(readme, "### Хаос-тест\n", "## Тема 10"))
limits = between(readme, "## Чего нет\n")
dlq = readme_block("**DLQ.**", strip_lead=True)
dlq = re.sub(r"Процесс разбора описан в \[каталоге\]\([^)]*\)\.",
             "Процесс разбора описан в документе по теме 8, раздел «Dead letter queue».", dlq)

topic9 = f"""# Тема 9. Надёжная доставка сообщений в системе бронирования билетов

Документ закрывает задание темы 9: outbox у отправителя, relay в двух экземплярах, из которых публикует один, идемпотентный получатель с обоснованием выбора между processed и inbox, внешний эффект с ключом, DLQ для постоянных ошибок и хаос-тест, который падает, если убрать защиту.

{STACK}

## Где что находится

| Пункт задания | Раздел документа | Где в коде |
|---|---|---|
| Outbox у отправителя: та же транзакция, что и данные | 2 | `src/common/messaging.cpp`: `PutOutbox`; таблицы создаёт `create_outbox` в `sql/00_common.sql`; вызовы в `src/booking/`, `src/payments/`, `src/events/`, `src/waitlist/`, `src/ticketing/` |
| Relay в двух экземплярах, публикует один | 3 | `src/relay/main.cpp`: `Relay::DoWork`, `PublishBatch`; `configs/relay-<сервис>.yaml`; в `docker-compose.yml` сервисы `<сервис>-relay-1` и `<сервис>-relay-2` |
| Идемпотентный получатель, выбор processed или inbox | 4 | `src/common/messaging.cpp`: `MarkProcessed`, таблица из `create_processed_inbox`; Payments: `Claim` в `src/payments/main.cpp`; полный inbox Waitlist: `src/waitlist/inbox.cpp` (`InboxReceiver`, `InboxWorkers`), `sql/40_waitlist.sql` |
| Внешний эффект с ключом | 5 | `src/payments/main.cpp`: `CallProvider`; имитатор провайдера `gateway/gateway.py` |
| DLQ для постоянных ошибок с диагностическими заголовками | 6 | `src/common/messaging.cpp`: `Topology`, `ReliableConsumer::Process` |
| Защита от гонки возврата и прохода | 7 | `src/ticketing/main.cpp`: `LockGate`, `OnAnnulRequested`, `CheckIn`; таблица `booking_gates` в `sql/50_ticketing.sql` |
| Хаос-тест: нагрузка, убийства, перезапуски, инварианты | 8 | `tests/chaos.py`, `tests/common.py`; точки падения `ChaosPoint` в `src/common/messaging.cpp` и в сервисах |

## Outbox у отправителя

{readme_block("**Outbox.**", strip_lead=True)}

## Relay в двух экземплярах

{readme_block("**Relay в двух экземплярах.**", strip_lead=True)}

## Идемпотентные получатели

{readme_block("**Идемпотентные получатели.**", follow=1, strip_lead=True)}

## Внешний эффект с ключом

{readme_block("**Внешний эффект с ключом.**", strip_lead=True)}

## DLQ для постоянных ошибок

{dlq}

## Гонки и сроки

{readme_block("**Возврат против прохода.**")}

{readme_block("**Сроки и асинхронность.**")}

## Хаос-тест

{chaos}

## Ограничения учебной версии

{limits}

## Как проверить

Стенд поднимается из каталога booking. Готовые образы userver выпускаются только для x86, поэтому базовый образ собирается из исходников один раз. Хаос-тест каждый раз пересоздаёт стенд сам:

```
docker build -f docker/userver.Dockerfile -t booking-userver:3.3 docker
python3 tests/chaos.py
python3 tests/chaos.py --break idempotency
python3 tests/chaos.py --break relay
python3 tests/chaos.py --break gates
```
"""

# ---------- тема 10 ----------
conditions = readme_block("Условия:", follow=1).split("\n", 1)[1].strip()
results = readme_block("Полные данные по каждому прогону", follow=1)
conclusions = readme_run("**Пропускная способность.**", "**Итог.**")

topic10 = f"""# Тема 10. Кэш Redis для карты мест и benchmark до и после

Документ закрывает задание темы 10: Redis встроен в сервис Booking на самом нагруженном запросе, карте мест, и проведён benchmark до и после с описанными условиями.

{STACK}

## Где что находится

| Пункт задания | Раздел документа | Где в коде |
|---|---|---|
| Самый нагруженный эндпоинт | 2 | `GET /events/{{id}}/seats`, обработчик `handler-seats` в `configs/booking.yaml` |
| Redis в сервисе | 3 | `src/booking/booking.cpp`: `Booking::SeatMap`, `LoadSeatMap`, `Invalidate`; настройки `redis-cache` и `cache_ttl` в `configs/booking.yaml`; Redis и его лимит памяти в `docker-compose.yml` |
| Benchmark до и после | 4 - 6 | `bench/run.py` (засев, прогоны, медианы), `bench/seatmap.js` (сценарий k6); результаты `bench/results.json` и `bench/results.md` |

## Какой эндпоинт и почему

{readme_block("**Какой эндпоинт.**", strip_lead=True)}

## Как устроен кэш

{readme_block("**Как устроен кэш.**", follow=2, strip_lead=True)}

## Условия benchmark

{conditions}

## Результаты

{results}

## Выводы

{conclusions}

## Как повторить

Режим «до» включается переменной `CACHE=off`, скрипт сам перезапускает Booking в обоих режимах:

```
docker build -f docker/userver.Dockerfile -t booking-userver:3.3 docker
python3 bench/run.py
python3 bench/run.py --append --rates 800,1600,3200
```
"""

for name, text in (("topic8.md", topic8), ("topic9.md", topic9), ("topic10.md", topic10)):
    (out_dir / name).write_text(text)
    print(name, len(text.splitlines()), "lines")
