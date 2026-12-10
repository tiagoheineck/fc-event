import json
import logging
import os
import threading
import time

import psycopg
from flask import Flask, jsonify
from kafka import KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable

from common import SEED_ACCOUNTS, TOPIC, account_id, amount, connect

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("balances")
app = Flask(__name__)


def migrate():
    with connect() as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS balances (
                account_id UUID PRIMARY KEY,
                balance NUMERIC(20,2) NOT NULL
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id UUID PRIMARY KEY,
                processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)
        for id_, balance in SEED_ACCOUNTS:
            db.execute("INSERT INTO balances (account_id, balance) VALUES (%s, %s) ON CONFLICT DO NOTHING", (id_, balance))


def apply_event(event):
    if not isinstance(event, dict) or event.get("type") != "transaction.created":
        raise ValueError("invalid event type")
    event_id = account_id(event.get("id"))
    payload = event.get("payload")
    if not isinstance(payload, dict) or account_id(payload.get("transaction_id")) != event_id:
        raise ValueError("invalid event payload")
    source = account_id(payload.get("account_id_from"))
    destination = account_id(payload.get("account_id_to"))
    value = amount(payload.get("amount"))
    if source == destination:
        raise ValueError("accounts must be different")

    with connect() as db:
        inserted = db.execute(
            "INSERT INTO processed_events (event_id) VALUES (%s) ON CONFLICT DO NOTHING RETURNING event_id",
            (event_id,),
        ).fetchone()
        if not inserted:
            return
        for id_, delta in ((source, -value), (destination, value)):
            result = db.execute("UPDATE balances SET balance = balance + %s WHERE account_id = %s", (delta, id_))
            if result.rowcount != 1:
                raise ValueError(f"balance account not found: {id_}")


@app.get("/balances/<id_>")
def get_balance(id_):
    try:
        id_ = account_id(id_)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400
    with connect() as db:
        row = db.execute("SELECT balance FROM balances WHERE account_id = %s", (id_,)).fetchone()
    if row is None:
        return jsonify(error="account not found"), 404
    return jsonify(account_id=id_, balance=str(row[0]))


def consume_forever():
    while True:
        consumer = None
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                group_id="balances",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
            )
            for record in consumer:
                apply_event(json.loads(record.value))
                consumer.commit()
        except (KafkaError, NoBrokersAvailable, psycopg.Error, OSError):
            log.exception("Unable to consume event; retrying")
            time.sleep(3)
        finally:
            if consumer is not None:
                consumer.close(autocommit=False)


if __name__ == "__main__":
    migrate()
    threading.Thread(target=lambda: app.run(host="0.0.0.0", port=3003, use_reloader=False), daemon=True).start()
    consume_forever()
