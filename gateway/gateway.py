"""Имитатор платёжного провайдера: поддерживает Idempotency-Key.

FAIL_RATE: доля ответов 503, половина из них уже после списания
(клиент не знает, прошла ли операция). DELAY_MS: задержка ответа.
"""
import asyncio
import os
import random

import asyncpg
from aiohttp import web

FAIL_RATE = float(os.getenv("FAIL_RATE", "0"))
DELAY_MS = int(os.getenv("DELAY_MS", "20"))


async def operation(request: web.Request) -> web.Response:
    body = await request.json()
    key = request.headers.get("Idempotency-Key")
    await asyncio.sleep(DELAY_MS / 1000)
    failure = random.random()
    if failure < FAIL_RATE / 2:
        return web.json_response({"error": "unavailable"}, status=503)
    # Суммы, кратные 100 плюс 13 копеек, провайдер отклоняет: так тестируется отказ.
    if body["amount"] % 100 == 13:
        return web.json_response({"result": "declined"}, status=402)
    async with request.app["pool"].acquire() as conn:
        inserted = await conn.fetchval(
            "INSERT INTO gateway.operations (key, kind, payment_id, booking_id, amount) "
            "VALUES ($1, $2, $3, $4, $5) ON CONFLICT (key) DO NOTHING RETURNING id",
            key, body["kind"], body["payment_id"], body["booking_id"], body["amount"])
        if inserted is None:
            saved = await conn.fetchval("SELECT amount FROM gateway.operations WHERE key = $1", key)
            if saved != body["amount"]:
                return web.json_response({"error": "key reused with another amount"}, status=422)
    if failure < FAIL_RATE:
        return web.json_response({"error": "response lost"}, status=503)
    return web.json_response({"result": "ok", "replayed": inserted is None})


async def pool(app: web.Application):
    app["pool"] = await asyncpg.create_pool(os.environ["DB_DSN"])
    yield
    await app["pool"].close()


app = web.Application()
app.cleanup_ctx.append(pool)
app.router.add_post("/operations", operation)
web.run_app(app, port=8000, access_log=None)
