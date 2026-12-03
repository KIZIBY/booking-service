FROM python:3.12-slim
RUN pip install --no-cache-dir aiohttp==3.11.* asyncpg==0.30.*
COPY gateway.py /app/gateway.py
CMD ["python", "/app/gateway.py"]
