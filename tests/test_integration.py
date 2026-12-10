"""Run against a fresh Compose stack: python3 -m unittest discover -s tests."""

import json
import subprocess
import time
import unittest
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ALICE = "11111111-1111-4111-8111-111111111111"
BOB = "22222222-2222-4222-8222-222222222222"


def api(method, url, data=None):
    body = None if data is None else json.dumps(data).encode()
    request = Request(url, data=body, method=method, headers={"Content-Type": "application/json"})
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.load(response)
    except HTTPError as exc:
        return exc.code, json.load(exc)


def compose(*args, input_=None):
    return subprocess.run(
        ["docker", "compose", *args], input=input_, text=True, capture_output=True, check=True
    ).stdout


def wait_for(predicate, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except (URLError, ConnectionError):
            pass
        time.sleep(1)
    raise AssertionError("timed out waiting for expected state")


class EventFlowTest(unittest.TestCase):
    def test_end_to_end_and_duplicate(self):
        balances = "http://localhost:3003/balances/"
        wallet = "http://localhost:3000/transactions"
        self.assertEqual(api("GET", balances + ALICE)[1]["balance"], "1000.00")
        self.assertEqual(api("GET", balances + BOB)[1]["balance"], "500.00")
        self.assertEqual(api("GET", balances + "invalid")[0], 400)
        self.assertEqual(api("GET", balances + "33333333-3333-4333-8333-333333333333")[0], 404)

        payload = {"account_id_from": ALICE, "account_id_to": BOB, "amount": "25.50"}
        self.assertEqual(api("POST", wallet, {**payload, "amount": "25.501"})[0], 400)
        self.assertEqual(api("POST", wallet, {**payload, "amount": "1000.01"})[0], 422)
        status, transaction = api("POST", wallet, payload)
        self.assertEqual(status, 201)
        wait_for(lambda: api("GET", balances + ALICE)[1]["balance"] == "974.50")
        self.assertEqual(api("GET", balances + BOB)[1]["balance"], "525.50")

        event = compose(
            "exec", "-T", "wallet-db", "psql", "-U", "wallet", "-d", "wallet", "-Atc",
            f"SELECT payload FROM outbox WHERE id = '{transaction['transaction_id']}'",
        )
        compose(
            "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server", "localhost:9092", "--topic", "wallet.transactions",
            input_=event,
        )

        def duplicate_consumed():
            groups = compose(
                "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                "--bootstrap-server", "localhost:9092", "--describe", "--group", "balances",
            )
            for line in groups.splitlines():
                columns = line.split()
                if len(columns) >= 6 and columns[1] == "wallet.transactions":
                    return columns[3].isdigit() and int(columns[3]) >= 2 and columns[3] == columns[4]
            return False

        wait_for(duplicate_consumed)
        self.assertEqual(api("GET", balances + ALICE)[1]["balance"], "974.50")
        self.assertEqual(api("GET", balances + BOB)[1]["balance"], "525.50")
        compose("restart", "balances")
        wait_for(lambda: api("GET", balances + ALICE)[1]["balance"] == "974.50")
        self.assertEqual(api("GET", balances + BOB)[1]["balance"], "525.50")

        compose("stop", "kafka")
        try:
            status, _ = api("POST", wallet, {**payload, "amount": "10.00"})
            self.assertEqual(status, 201)
            pending = compose(
                "exec", "-T", "wallet-db", "psql", "-U", "wallet", "-d", "wallet", "-Atc",
                "SELECT count(*) FROM outbox WHERE published_at IS NULL",
            )
            self.assertEqual(pending.strip(), "1")
        finally:
            compose("start", "kafka")
        wait_for(lambda: api("GET", balances + ALICE)[1]["balance"] == "964.50", timeout=120)
        self.assertEqual(api("GET", balances + BOB)[1]["balance"], "535.50")


if __name__ == "__main__":
    unittest.main()
