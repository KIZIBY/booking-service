#!/usr/bin/env python3
"""Хаос-тест всей системы: Events, Booking, Payments, Waitlist, Ticketing, Notifications.

    python3 tests/chaos.py                      все защиты включены, тест проходит
    python3 tests/chaos.py --break idempotency  Payments без Idempotency-Key: двойные списания
    python3 tests/chaos.py --break relay        relay отмечает строку до публикации: потери
    python3 tests/chaos.py --break gates        Ticketing без блокировки ворот: проход и возврат вместе

Сценарий на каждое мероприятие (2 секции по 20 мест):
  1. 40 покупателей раскупают зал: 24 платят (двойной клик), 8 отменяют бронь, 8 бросают её.
  2. 24 человека встают в очередь ожидания. Освободившиеся места уходят им по FIFO;
     треть игнорирует предложение, оно истекает и переходит следующему.
  3. Возвраты и проход: одновременно, проход до возврата, только возврат, только проход.
Всё это время процессы падают в худших точках, а примерно раз в 2 с случайный контейнер
получает SIGKILL. Потом тест ждёт затишья и проверяет инварианты по базам всех сервисов
и по базе платёжного провайдера.
"""
import argparse
import json
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from common import (APP_CONTAINERS, WORK_QUEUES, call, compose, create_event, rabbit, seat_id,
                    sql, sql_int, start_stack, wait_quiet, wait_until)

SECTIONS = [("A", 2, 10, 150000), ("B", 2, 10, 150000)]
ROLES = ["payer", "payer", "payer", "canceller", "abandoner"]  # по индексу места % 5
WAITERS_PER_SECTION = 12

lock = threading.Lock()
log_lines = []


def log(text):
    with lock:
        print(text, flush=True)


def seats_of(event_id):
    """Все места мероприятия по порядку: (section, row, seat, seat_id)."""
    out = []
    for name, rows, per_row, _ in SECTIONS:
        for row in range(1, rows + 1):
            for seat in range(1, per_row + 1):
                out.append((name, row, seat, seat_id(event_id, name, row, seat)))
    return out


def get_booking(user, booking_id):
    status, data = call("booking", "GET", f"/bookings/{booking_id}", user=user)
    assert status == 200, (status, data)
    return data


def pay_twice(user, booking_id, key):
    for _ in range(2):  # двойной клик по «Оплатить» с одним ключом
        status, data = call("booking", "POST", f"/bookings/{booking_id}/pay", user=user, key=key)
        assert status == 202, (status, data)


# ---------- участники ----------

def buyer(event_id, index, seat, result):
    section, row, number, sid = seat
    user = f"buyer-{event_id[:8]}-{index}"
    status, booking = call("booking", "POST", "/bookings", {"event_id": event_id, "seat_ids": [sid]},
                           user=user, key=f"book-{event_id}-{index}")
    assert status == 201, (status, booking)
    role = ROLES[index % 5]
    result.append({"event_id": event_id, "user": user, "booking_id": booking["booking_id"], "role": role})
    if role == "payer":
        pay_twice(user, booking["booking_id"], f"pay-{event_id}-{index}")


def canceller(item):
    time.sleep(random.uniform(3, 15))
    status, data = call("booking", "POST", f"/bookings/{item['booking_id']}/cancel", user=item["user"])
    # 409 после повтора означает, что отмена уже прошла в первой попытке.
    assert status in (200, 409), (status, data)


def waiter(event_id, section, index, deadline, result):
    user = f"waiter-{event_id[:8]}-{section}-{index}"
    behaviour = "ignore" if index % 3 == 2 else "accept"
    record = {"event_id": event_id, "section": section, "user": user, "behaviour": behaviour,
              "booking_id": None, "outcome": "waiting"}
    result.append(record)
    status, entry = call("waitlist", "POST", "/waitlist/entries",
                         {"event_id": event_id, "section": section, "seats": 1},
                         user=user, key=f"join-{event_id}-{section}-{index}")
    assert status == 201, (status, entry)
    while time.time() < deadline:
        time.sleep(1)
        status, offers = call("waitlist", "GET", "/waitlist/offers", user=user)
        if status != 200:
            continue
        offers = offers if isinstance(offers, list) else offers.get("items", [])
        live = [o for o in offers if o.get("status") == "OFFERED"]
        if any(o.get("status") == "EXPIRED" for o in offers) and not live:
            record["outcome"] = "expired"
            return
        if not live:
            continue
        offer = live[0]
        if behaviour == "ignore":
            continue  # ждём, пока предложение истечёт
        status, accepted = call("waitlist", "POST", f"/waitlist/offers/{offer['offer_id']}/accept", user=user)
        if status != 202:
            record["outcome"] = f"accept {status}"
            return
        booking_id = accepted["booking_id"]
        record["booking_id"] = booking_id
        # Booking переводит бронь в PENDING_PAYMENT асинхронно.
        try:
            wait_until(lambda: get_booking(user, booking_id)["state"] != "OFFERED", 90,
                       "offer accepted in booking")
        except RuntimeError:
            record["outcome"] = "not accepted in time"
            return
        if get_booking(user, booking_id)["state"] != "PENDING_PAYMENT":
            record["outcome"] = "lapsed"
            return
        pay_twice(user, booking_id, f"pay-{booking_id}")
        record["outcome"] = "paid"
        return


def tickets_of(user, booking_id):
    tickets = []

    def ready():
        nonlocal tickets
        status, data = call("ticketing", "GET", f"/tickets?booking_id={booking_id}", user=user)
        tickets = data if isinstance(data, list) else (data or {}).get("items", [])
        return status == 200 and len(tickets) > 0
    wait_until(ready, 120, f"tickets for {booking_id}")
    return tickets


def checkin(token, event_id):
    status, data = call("ticketing", "POST", "/checkins", {"token": token, "event_id": event_id})
    return status, (data or {}).get("result"), (data or {}).get("reason")


def refund(item):
    status, data = call("booking", "POST", f"/bookings/{item['booking_id']}/refund", user=item["user"],
                        key=f"refund-{item['booking_id']}")
    return status


def race(first, second, delay):
    """Запускает first, через delay секунд second; возвращает оба ответа."""
    answers = {}
    thread = threading.Thread(target=lambda: answers.__setitem__("first", first()))
    thread.start()
    time.sleep(delay)
    answers["second"] = second()
    thread.join()
    return answers["first"], answers["second"]


def gate_scenario(kind, item, results):
    user, booking_id, event_id = item["user"], item["booking_id"], item["event_id"]
    outcome = {"kind": kind, "booking_id": booking_id}
    try:
        token = tickets_of(user, booking_id)[0]["token"]
    except RuntimeError:
        # Билеты не выпущены: BookingConfirmed потерян. Это поймают инварианты.
        outcome.update(checkin=(None, "no tickets", None), refund=None)
        results.append(outcome)
        return
    # Возврат идёт через outbox, relay и брокер, проход — прямым HTTP. Поэтому
    # гонки двух видов: проход первым (возврат через 0–0.3 с) и возврат первым
    # (проход через 0.5–2 с). С защитой у первых побеждает проход, у вторых чаще
    # возврат; без блокировки ворот первые дают и проход, и возврат.
    if kind == "race-checkin-first":
        outcome["checkin"], outcome["refund"] = race(lambda: checkin(token, event_id), lambda: refund(item),
                                                     random.uniform(0, 0.3))
    elif kind == "race-refund-first":
        outcome["refund"], outcome["checkin"] = race(lambda: refund(item), lambda: checkin(token, event_id),
                                                     random.uniform(0.5, 2.0))
    elif kind == "checkin-then-refund":
        outcome["checkin"] = checkin(token, event_id)
        outcome["refund"] = refund(item)
    elif kind == "refund":
        outcome["refund"] = refund(item)
    elif kind == "checkin":
        outcome["checkin"] = checkin(token, event_id)
        outcome["second scan"] = checkin(token, event_id)
    results.append(outcome)


def monkey(stop, kills):
    while not stop.wait(1.0):
        victim = random.choice(APP_CONTAINERS)
        compose("kill", "-s", "SIGKILL", victim, capture=True, check=False)
        time.sleep(0.3)
        compose("start", victim, capture=True, check=False)
        kills.append(victim)


# ---------- проверки ----------

def check_all(buyers, waiters, gates, events):
    ids = lambda items: "'{" + ",".join(i["booking_id"] for i in items if i.get("booking_id")) + "}'::uuid[]"
    live = "('OFFERED','PENDING_PAYMENT','CONFIRMED','REFUNDING')"
    checks = [
        ("места и брони согласованы: HELD у живой брони, SOLD у оплаченной",
         "SELECT count(*) FROM booking.event_seats s LEFT JOIN booking.bookings b USING (booking_id) "
         "WHERE (s.state = 'HELD' AND b.state NOT IN ('OFFERED','PENDING_PAYMENT')) "
         "   OR (s.state = 'SOLD' AND b.state NOT IN ('CONFIRMED','REFUNDING'))", 0),
        ("каждая живая бронь держит все свои места",
         "SELECT count(*) FROM booking.bookings b JOIN booking.booking_items i USING (booking_id) "
         "LEFT JOIN booking.event_seats s ON s.event_id = b.event_id AND s.seat_id = i.seat_id "
         f"WHERE b.state IN {live} AND s.booking_id IS DISTINCT FROM b.booking_id", 0),
        ("завершённые брони не держат мест",
         "SELECT count(*) FROM booking.event_seats s JOIN booking.bookings b USING (booking_id) "
         "WHERE b.state IN ('CANCELLED','EXPIRED','REFUNDED')", 0),
        ("ни одно место не принадлежит двум живым броням",
         "SELECT count(*) FROM (SELECT b.event_id, i.seat_id FROM booking.booking_items i "
         f"JOIN booking.bookings b USING (booking_id) WHERE b.state IN {live} "
         "GROUP BY 1, 2 HAVING count(*) > 1) d", 0),
        ("после затишья нет мест в ожидании очереди",
         "SELECT count(*) FROM booking.event_seats WHERE state = 'WAITLIST_PENDING'", 0),
        ("пул очереди пуст", "SELECT count(*) FROM waitlist.pool", 0),
        ("нет зависших предложений и удержаний",
         "SELECT (SELECT count(*) FROM waitlist.offers WHERE status IN ('HOLD_REQUESTED','OFFERED')) + "
         "(SELECT count(*) FROM booking.bookings WHERE state IN ('OFFERED','REFUNDING'))", 0),
        ("очередь FIFO: никто не обогнал ждущего",
         "SELECT count(*) FROM waitlist.entries w JOIN waitlist.entries o "
         "ON o.event_id = w.event_id AND o.section = w.section "
         "WHERE w.state = 'WAITING' AND (w.joined_at, w.entry_id) < (o.joined_at, o.entry_id) "
         "AND EXISTS (SELECT 1 FROM waitlist.offers f WHERE f.entry_id = o.entry_id)", 0),
        ("у провайдера нет двойных списаний одного платежа",
         "SELECT count(*) FROM (SELECT payment_id FROM gateway.operations WHERE kind = 'charge' "
         "GROUP BY 1 HAVING count(*) > 1) d", 0),
        ("у провайдера не больше одного списания на бронь",
         "SELECT count(*) FROM (SELECT booking_id FROM gateway.operations WHERE kind = 'charge' "
         "GROUP BY 1 HAVING count(*) > 1) d", 0),
        ("у провайдера нет двойных возвратов",
         "SELECT count(*) FROM (SELECT payment_id FROM gateway.operations WHERE kind = 'refund' "
         "GROUP BY 1 HAVING count(*) > 1) d", 0),
        ("у каждой оплаченной брони ровно одно списание её платежа",
         "SELECT count(*) FROM booking.bookings b WHERE b.state IN ('CONFIRMED','REFUNDING','REFUNDED') "
         "AND (SELECT count(*) FROM gateway.operations g WHERE g.kind = 'charge' AND g.payment_id = b.payment_id) <> 1", 0),
        ("деньги без живой брони возвращены ровно один раз",
         "SELECT count(*) FROM gateway.operations c WHERE c.kind = 'charge' "
         "AND NOT EXISTS (SELECT 1 FROM booking.bookings b WHERE b.payment_id = c.payment_id "
         "                AND b.state IN ('CONFIRMED','REFUNDING')) "
         "AND (SELECT count(*) FROM gateway.operations r WHERE r.kind = 'refund' AND r.payment_id = c.payment_id) <> 1", 0),
        ("живым броням деньги не возвращали",
         "SELECT count(*) FROM gateway.operations r JOIN booking.bookings b ON b.payment_id = r.payment_id "
         "WHERE r.kind = 'refund' AND b.state IN ('CONFIRMED','REFUNDING')", 0),
        ("у подтверждённой брони по одному действующему билету на место",
         "SELECT count(*) FROM booking.bookings b JOIN booking.booking_items i USING (booking_id) "
         "WHERE b.state = 'CONFIRMED' AND (SELECT count(*) FROM ticketing.tickets t WHERE t.booking_id = b.booking_id "
         "AND t.seat_id = i.seat_id AND t.state IN ('VALID','USED')) <> 1", 0),
        ("у возвращённой брони все билеты аннулированы",
         "SELECT count(*) FROM ticketing.tickets t JOIN booking.bookings b USING (booking_id) "
         "WHERE b.state = 'REFUNDED' AND t.state <> 'CANCELLED'", 0),
        ("билеты есть только у оплаченных броней",
         "SELECT count(*) FROM ticketing.tickets t JOIN booking.bookings b USING (booking_id) "
         "WHERE b.state NOT IN ('CONFIRMED','REFUNDING','REFUNDED')", 0),
        ("нет прохода по возвращённой брони",
         "SELECT count(*) FROM ticketing.checkins c JOIN booking.bookings b USING (booking_id) "
         "WHERE b.state = 'REFUNDED'", 0),
        ("гонка возврата и прохода: ровно один победитель",
         f"SELECT count(*) FROM booking.bookings b WHERE b.booking_id = ANY({ids([g for g in gates if g['kind'].startswith('race') or g['kind'] == 'checkin-then-refund'])}) "
         "AND NOT ((b.state = 'REFUNDED' AND NOT EXISTS (SELECT 1 FROM ticketing.checkins c WHERE c.booking_id = b.booking_id)) "
         "      OR (b.state = 'CONFIRMED' AND EXISTS (SELECT 1 FROM ticketing.checkins c WHERE c.booking_id = b.booking_id)))", 0),
        ("уведомление на каждое показанное предложение",
         "SELECT (SELECT count(*) FROM waitlist.offers WHERE status IN ('OFFERED','ACCEPTED','EXPIRED','LAPSED')) - "
         "(SELECT count(*) FROM notifications.sent WHERE kind = 'offer')", 0),
        ("уведомление на каждый выпуск билетов",
         "SELECT (SELECT count(DISTINCT booking_id) FROM ticketing.tickets) - "
         "(SELECT count(*) FROM notifications.sent WHERE kind = 'tickets')", 0),
        ("каталог Events совпадает с продажами в Booking",
         "SELECT count(*) FROM events.events e JOIN booking.sale_events s USING (event_id) "
         "WHERE e.sales_state <> s.sales_state OR e.quota IS DISTINCT FROM s.quota", 0),
        ("outbox всех сервисов отправлен",
         "SELECT " + " + ".join(f"(SELECT count(*) FROM {s}.outbox WHERE sent_at IS NULL)"
                                for s in ("booking", "payments", "events", "waitlist", "ticketing")), 0),
        ("inbox Waitlist разобран, карантина нет",
         "SELECT count(*) FROM waitlist.inbox WHERE status <> 'DONE'", 0),
    ]
    failed = 0
    for name, query, expected in checks:
        try:
            actual = sql_int(query)
        except Exception as error:  # noqa: BLE001 - ошибка запроса тоже провал проверки
            actual = f"ошибка: {error}"
        ok = actual == expected
        failed += not ok
        print(f"{'OK  ' if ok else 'FAIL'} {name}: {actual} (ожидали {expected})")

    payer_ids = ids([b for b in buyers if b["role"] == "payer"])
    states = sql(f"SELECT state || ' ' || count(*) FROM booking.bookings WHERE booking_id = ANY({payer_ids}) GROUP BY state ORDER BY 1")
    stuck = sql_int(f"SELECT count(*) FROM booking.bookings WHERE booking_id = ANY({payer_ids}) "
                    "AND state NOT IN ('CONFIRMED','REFUNDED','EXPIRED')")
    failed += stuck != 0
    print(f"{'OK  ' if stuck == 0 else 'FAIL'} брони плательщиков завершены: {states.replace(chr(10), ', ')}")

    for queue in WORK_QUEUES:
        count = rabbit("GET", f"/queues/%2F/{queue}.dlq").get("messages", 0)
        failed += count != 0
        print(f"{'OK  ' if count == 0 else 'FAIL'} {queue}.dlq пуста: {count}")
    return failed


def permanent_errors_to_dlq():
    """Битое сообщение и неизвестный тип должны уйти в DLQ сразу, с одной попыткой."""
    unknown = {"message_id": "11111111-1111-4111-8111-111111111111", "type": "Nonsense", "schema_version": 1,
               "aggregate_id": "11111111-1111-4111-8111-111111111111", "aggregate_version": 1,
               "payload": {"event_id": "11111111-1111-4111-8111-111111111111"}}
    cases = [("payments.charge.requested", "payments.commands"), ("waitlist.seats.handed", "waitlist.inbound")]
    failed = 0
    for routing_key, queue in cases:
        for body in ("not json", json.dumps(unknown)):
            rabbit("POST", "/exchanges/%2F/ticketing.events/publish", {
                "routing_key": routing_key, "payload": body, "payload_encoding": "string",
                "properties": {"delivery_mode": 2}})
        dead = []
        for _ in range(30):
            time.sleep(1)
            dead += rabbit("POST", f"/queues/%2F/{queue}.dlq/get",
                           {"count": 10, "ackmode": "ack_requeue_false", "encoding": "auto"})
            if len(dead) >= 2:
                break
        headers = [m["properties"].get("headers", {}) for m in dead]
        good = len(dead) == 2 and all(h.get("x-error-class") == "PermanentError" and h.get("x-attempts") == 1
                                      for h in headers)
        failed += not good
        print(f"{'OK  ' if good else 'FAIL'} постоянные ошибки {queue} сразу в DLQ: {len(dead)} из 2")
        for h in headers:
            print("     ", {k: v for k, v in h.items() if k.startswith("x-")})
    return failed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--break", dest="broken", choices=["idempotency", "relay", "gates"])
    parser.add_argument("--chaos", type=float, default=0.02)
    parser.add_argument("--events", type=int, default=3)
    args = parser.parse_args()

    env = {"CHAOS_PROBABILITY": str(args.chaos), "FAIL_RATE": "0.1",
           "HOLD_TTL_SECONDS": "60", "OFFER_TTL_SECONDS": "30", "PAY_AFTER_ACCEPT_SECONDS": "120",
           "EXPIRY_INTERVAL_MS": "1000"}
    if args.broken == "idempotency":
        env["IDEMPOTENCY_KEY"] = "off"
    if args.broken == "relay":
        env["RELAY_MARK_AFTER_PUBLISH"] = "off"
    if args.broken == "gates":
        env["GATE_LOCK"] = "off"

    log("starting the stack")
    start_stack(env)
    events = [create_event(f"chaos-{i}", SECTIONS) for i in range(args.events)]
    log(f"{len(events)} events on sale")

    stop, kills = threading.Event(), []
    chaos_thread = threading.Thread(target=monkey, args=(stop, kills))
    chaos_thread.start()
    buyers, waiters, gates = [], [], []
    try:
        log("phase 1: selling out")
        with ThreadPoolExecutor(16) as pool:
            jobs = [pool.submit(buyer, e, i, seat, buyers)
                    for e in events for i, seat in enumerate(seats_of(e))]
            [j.result() for j in jobs]

        log("phase 2: cancellations, expiries and the waitlist")
        deadline = time.time() + 200
        with ThreadPoolExecutor(200) as pool:
            jobs = [pool.submit(waiter, e, name, j, deadline, waiters)
                    for e in events for name, *_ in SECTIONS for j in range(WAITERS_PER_SECTION)]
            time.sleep(3)  # заявки встают раньше, чем освобождаются места
            jobs += [pool.submit(canceller, b) for b in buyers if b["role"] == "canceller"]
            [j.result() for j in jobs]
        outcomes = {}
        for w in waiters:
            outcomes[w["outcome"]] = outcomes.get(w["outcome"], 0) + 1
        log(f"waiters: {outcomes}")

        log("phase 3: refunds against check-ins")
        plan = (["race-checkin-first"] * 2 + ["race-refund-first"] * 2 + ["checkin-then-refund"] * 2
                + ["refund"] * 2 + ["checkin"] * 2)
        confirmed = []
        for e in events:
            payers = [b for b in buyers if b["event_id"] == e and b["role"] == "payer"]
            payers = [b for b in payers if get_booking(b["user"], b["booking_id"])["state"] == "CONFIRMED"]
            confirmed += list(zip(plan, payers))
        with ThreadPoolExecutor(32) as pool:
            [j.result() for j in [pool.submit(gate_scenario, kind, item, gates) for kind, item in confirmed]]
        summary = {}
        for g in gates:
            if g["kind"].startswith("race") or g["kind"] == "checkin-then-refund":
                key = f"{g['kind']}: checkin {g['checkin'][1]}, refund {g['refund']}"
                summary[key] = summary.get(key, 0) + 1
        log(f"gate scenarios: {summary}")
        wait_quiet(120)
        log("refunds decided: " + sql("SELECT state || ' ' || coalesce(reason, '') || ': ' || count(*) "
                                      "FROM booking.cancellations GROUP BY state, reason").replace("\n", ", "))
    finally:
        stop.set()
        chaos_thread.join()

    log("load finished, waiting for the system to settle")
    settled = wait_quiet(300, extra=lambda: sql_int(
        "SELECT (SELECT count(*) FROM waitlist.offers WHERE status IN ('HOLD_REQUESTED','OFFERED')) + "
        "(SELECT count(*) FROM booking.bookings WHERE state IN ('OFFERED','REFUNDING')) + "
        "(SELECT count(*) FROM booking.event_seats WHERE state = 'WAITLIST_PENDING')") == 0)
    log(f"settled: {settled}; kills by monkey: {len(kills)}\n")

    failed = check_all(buyers, waiters, gates, events)
    failed += permanent_errors_to_dlq()
    print("\nPASSED" if not failed else f"\nFAILED: {failed} checks")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
