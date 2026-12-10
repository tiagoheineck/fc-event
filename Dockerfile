FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY wallet.py balances.py common.py ./
ENV PYTHONUNBUFFERED=1
