"""Общие помощники для хаос-теста и benchmark: стенд, HTTP, SQL, RabbitMQ, засев данных.

Нужны только Python 3.9+ и Docker. Тест читает базы всех сервисов напрямую:
это проверка инвариантов снаружи, сервисы так не делают.
"""
import base64
import hashlib
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PORTS = {"booking": 28080, "events": 28081, "waitlist": 28082, "ticketing": 28083, "notifications": 28084}
RABBIT = "http://127.0.0.1:25673/api"
OUTBOX_SCHEMAS = ["booking", "payments", "events", "waitlist", "ticketing"]
WORK_QUEUES = ["payments.commands", "booking.inbound", "events.inbound", "waitlist.inbound",
               "ticketing.inbound", "notifications.inbound"]
APP_CONTAINERS = [
    "booking", "booking-relay-1", "booking-relay-2",
    "payments-1", "payments-2", "payments-relay-1", "payments-relay-2",
    "events", "events-relay-1", "events-relay-2",
    "waitlist", "waitlist-relay-1", "waitlist-relay-2",
    "ticketing", "ticketing-relay-1", "ticketing-relay-2",
    "notifications",
]


def compose(*args, env=None, capture=False, check=True):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, check=check, text=True,
                          env={**os.environ, **(env or {})},
                          stdout=subprocess.PIPE if capture else None,
                          stderr=subprocess.DEVNULL if capture else None).stdout


def sql(query):
    """Одно значение или несколько строк через перевод строки."""
    return compose("exec", "-T", "postgres", "psql", "-U", "ticketing", "-d", "ticketing",
                   "-v", "ON_ERROR_STOP=1", "-tAc", query, capture=True).strip()


def sql_int(query):
    return int(sql(query) or 0)


def http(method, url, body=None, headers=None, timeout=10):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, method=method,
                                     headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            return error.code, json.loads(raw) if raw else None
        except ValueError:
            return error.code, {"raw": raw.decode(errors="replace")}


def call(service, method, path, body=None, user=None, key=None, deadline=120):
    """Запрос с повторами, пока сервис перезапускается. Повтор идёт с тем же ключом."""
    headers = {}
    if user:
        headers["X-User-Id"] = user
    if key:
        headers["Idempotency-Key"] = key
    url = f"http://127.0.0.1:{PORTS[service]}{path}"
    end = time.time() + deadline
    last = None
    while time.time() < end:
        try:
            status, data = http(method, url, body, headers)
            if status < 500:
                return status, data
            last = (status, data)
        except (OSError, ValueError) as error:
            last = error
        time.sleep(0.3)
    raise RuntimeError(f"{service} {method} {path}: no answer ({last})")


def rabbit(method, path, body=None):
    auth = "Basic " + base64.b64encode(b"ticketing:ticketing").decode()
    status, data = http(method, RABBIT + path, body, {"Authorization": auth})
    if status >= 300:
        raise RuntimeError(f"RabbitMQ API {status}: {data}")
    return data


def seat_id(event_id, section, row, seat):
    """Та же формула, что в Booking: md5(event_id:section:row:seat) как UUID."""
    return str(uuid.UUID(hashlib.md5(f"{event_id}:{section}:{row}:{seat}".encode()).hexdigest()))


def wait_until(predicate, timeout, what, interval=1.0):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if predicate():
                return
        except (RuntimeError, OSError, ValueError, subprocess.CalledProcessError):
            pass
        time.sleep(interval)
    raise RuntimeError(f"timeout: {what}")


def start_stack(env):
    """Пересоздаёт стенд с пустыми базами и ждёт, пока все HTTP-сервисы ответят."""
    compose("down", "-v", "--remove-orphans", capture=True)
    compose("up", "-d", "--build", "--quiet-pull", env=env)
    probes = {
        "booking": "/stats", "events": "/events", "waitlist": "/waitlist/offers",
        "ticketing": f"/tickets?booking_id={uuid.uuid4()}", "notifications": "/notifications",
    }
    for service, path in probes.items():
        wait_until(lambda: http("GET", f"http://127.0.0.1:{PORTS[service]}{path}",
                                headers={"X-User-Id": "probe"})[0] < 500,
                   180, f"{service} is up")
    # Очереди объявляются при старте процессов; ждём, пока появятся все.
    wait_until(lambda: {q["name"] for q in rabbit("GET", "/queues")} >= set(WORK_QUEUES),
               60, "queues declared")


def create_event(title, sections, organizer="organizer", days=30, quota=None):
    """Мероприятие через Events, публикация, квота и открытие продаж через Booking.

    sections: список (name, rows, seats_per_row, price). Возвращает event_id.
    """
    from datetime import datetime, timedelta, timezone
    starts_at = (datetime.now(timezone.utc) + timedelta(days=days)).isoformat()
    body = {"title": title, "venue": "Hall", "starts_at": starts_at,
            "hall": {"sections": [{"name": n, "rows": r, "seats_per_row": s, "price": p}
                                  for n, r, s, p in sections]}}
    status, event = call("events", "POST", "/events", body, user=organizer, key=f"create-{title}")
    assert status == 201, (status, event)
    event_id = event["event_id"]
    status, data = call("events", "POST", f"/events/{event_id}/publish", user=organizer)
    assert status == 200, (status, data)
    # Booking создаёт места по EventPublished асинхронно.
    wait_until(lambda: call("booking", "GET", f"/events/{event_id}/sales")[0] == 200,
               120, f"booking knows {title}", interval=0.5)
    capacity = sum(r * s for _, r, s, _ in sections)
    status, data = call("booking", "PUT", f"/events/{event_id}/quota",
                        {"quota": capacity if quota is None else quota}, user=organizer)
    assert status == 200, (status, data)
    status, data = call("booking", "POST", f"/events/{event_id}/sales/open", user=organizer)
    assert status == 200, (status, data)
    return event_id


def backlog():
    """(неотправленные строки outbox, необработанные строки inbox Waitlist, сообщения в рабочих очередях)."""
    unsent = sql_int("SELECT " + " + ".join(f"(SELECT count(*) FROM {s}.outbox WHERE sent_at IS NULL)"
                                            for s in OUTBOX_SCHEMAS))
    inbox = sql_int("SELECT count(*) FROM waitlist.inbox WHERE status = 'NEW'")
    queued = sum(q.get("messages", 0) for q in rabbit("GET", "/queues")
                 if q["name"].split(".wait.")[0] in WORK_QUEUES and not q["name"].endswith(".dlq"))
    return unsent, inbox, queued


def wait_quiet(timeout=240, extra=None):
    """Ждёт, пока всё доставлено и обработано, 3 проверки подряд.

    extra: дополнительное условие тишины (например, нет живых предложений очереди).
    """
    quiet, end = 0, time.time() + timeout
    while time.time() < end and quiet < 3:
        time.sleep(2)
        try:
            calm = backlog() == (0, 0, 0) and (extra is None or extra())
            quiet = quiet + 1 if calm else 0
        except (RuntimeError, OSError, subprocess.CalledProcessError):
            quiet = 0
    return quiet >= 3
