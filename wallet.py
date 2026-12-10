import json
import logging
import os
import threading
import time
from uuid import uuid4

import psycopg
from flask import Flask, jsonify, request
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

from common import MAX_AMOUNT, SEED_ACCOUNTS, TOPIC, account_id, amount, connect

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("wallet")
app = Flask(__name__)


def migrate():
    with connect() as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS accounts (
                id UUID PRIMARY KEY,
                balance NUMERIC(20,2) NOT NULL CHECK (balance >= 0)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS transactions (
                id UUID PRIMARY KEY,
                account_id_from UUID NOT NULL REFERENCES accounts(id),
                account_id_to UUID NOT NULL REFERENCES accounts(id),
                amount NUMERIC(20,2) NOT NULL CHECK (amount > 0),
                created_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS outbox (
                id UUID PRIMARY KEY REFERENCES transactions(id),
                payload JSONB NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                published_at TIMESTAMPTZ
            )
        """)
        for id_, balance in SEED_ACCOUNTS:
            db.execute("INSERT INTO accounts (id, balance) VALUES (%s, %s) ON CONFLICT DO NOTHING", (id_, balance))


@app.post("/transactions")
def create_transaction():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify(error="JSON object required"), 400
    try:
        source = account_id(data.get("account_id_from"))
        destination = account_id(data.get("account_id_to"))
        value = amount(data.get("amount"))
    except ValueError as exc:
        return jsonify(error=str(exc)), 400
    if source == destination:
        return jsonify(error="accounts must be different"), 400

    transaction_id = str(uuid4())
    event = {
        "id": transaction_id,
        "type": "transaction.created",
        "payload": {
            "transaction_id": transaction_id,
            "account_id_from": source,
            "account_id_to": destination,
            "amount": str(value),
        },
    }
    with connect() as db:
        rows = db.execute(
            "SELECT id, balance FROM accounts WHERE id IN (%s, %s) ORDER BY id FOR UPDATE",
            (source, destination),
        ).fetchall()
        accounts = {str(id_): balance for id_, balance in rows}
        if len(accounts) != 2:
            return jsonify(error="account not found"), 404
        if accounts[source] < value:
            return jsonify(error="insufficient funds"), 422
        if accounts[destination] + value > MAX_AMOUNT:
            return jsonify(error="destination balance exceeds limit"), 422
        db.execute("UPDATE accounts SET balance = balance - %s WHERE id = %s", (value, source))
        db.execute("UPDATE accounts SET balance = balance + %s WHERE id = %s", (value, destination))
        db.execute(
            "INSERT INTO transactions (id, account_id_from, account_id_to, amount) VALUES (%s, %s, %s, %s)",
            (transaction_id, source, destination, value),
        )
        db.execute("INSERT INTO outbox (id, payload) VALUES (%s, %s::jsonb)", (transaction_id, json.dumps(event)))
    return jsonify(event["payload"]), 201


def publish_forever():
    producer = None
    while True:
        try:
            if producer is None:
                producer = KafkaProducer(
                    bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                    acks="all",
                    retries=5,
                    max_block_ms=10000,
                )
            with connect() as db:
                row = db.execute(
                    "SELECT id, payload FROM outbox WHERE published_at IS NULL ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED"
                ).fetchone()
                if row:
                    id_, payload = row
                    producer.send(TOPIC, key=str(id_).encode(), value=json.dumps(payload).encode()).get(timeout=15)
                    db.execute("UPDATE outbox SET published_at = now() WHERE id = %s", (id_,))
            if not row:
                time.sleep(0.5)
        except (KafkaError, NoBrokersAvailable, psycopg.Error, OSError):
            log.exception("Unable to publish outbox event; retrying")
            if producer is not None:
                producer.close(timeout=1)
                producer = None
            time.sleep(3)


if __name__ == "__main__":
    migrate()
    threading.Thread(target=lambda: app.run(host="0.0.0.0", port=3000, use_reloader=False), daemon=True).start()
    publish_forever()
