import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock, patch

from google.auth.credentials import AnonymousCredentials
from google.auth.exceptions import DefaultCredentialsError

from cloud import CLIENT_POOL_SIZE, ClientPair, CloudAPIs, CloudClientPool, CloudFailure
from main import Config, main

CONFIG = Config(
    project="example-project",
    subscription="projects/example-project/subscriptions/test",
    endpoint="https://am.example.invalid/v1/write/otel-llm",
    token="synthetic-example-token",
    agent_id="agent_test",
    agent_name="test",
    bucket="example-receipts",
)


class CloudClientPoolTests(unittest.TestCase):
    def test_main_reuses_one_pool_for_the_request_handler(self):
        client_pairs = []

        def process(_entry, config, *, cloud):
            with cloud(config) as api:
                client_pairs.append((api.google, api.otlp))

        with (
            patch("main.Config.from_env", return_value=CONFIG),
            patch("main.os.environ", {}),
            patch("main.handler_for") as handler,
            patch("main.ThreadingHTTPServer") as server,
            patch("main.forward", side_effect=process),
            patch("cloud.google.auth.default", return_value=(AnonymousCredentials(), CONFIG.project)) as adc,
        ):
            def two_deliveries():
                forward_from_handler = handler.call_args.args[1]
                forward_from_handler({}, CONFIG)
                forward_from_handler({}, CONFIG)

            server.return_value.__enter__.return_value.serve_forever.side_effect = two_deliveries
            main()
            adc.assert_called_once()
            self.assertEqual(client_pairs[0], client_pairs[1])

    def test_reuses_separate_google_and_am_tcp_connections(self):
        observed = []

        class Upstream(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _respond(self, body):
                observed.append((
                    self.path, self.client_address[1], self.headers.get("x-goog-user-project"),
                    self.headers.get("X-Token"), self.headers.get("Cookie"),
                ))
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Set-Cookie", "temporary=synthetic")
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                self._respond(b'{"test":true}')

            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                self._respond(b"")

            def log_message(self, format, *args):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), Upstream) as server:
            base = f"http://127.0.0.1:{server.server_port}"
            config = replace(CONFIG, endpoint=base + "/v1/write/otel-llm")
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                credentials = AnonymousCredentials()
                with (
                    patch("cloud.google.auth.default", return_value=(credentials, config.project)) as adc,
                    closing(CloudClientPool(config)) as pool,
                ):
                    adc.assert_not_called()
                    client_pairs = []
                    for _ in range(2):
                        with CloudAPIs(config, pool=pool) as api:
                            client_pairs.append((api.google, api.otlp))
                            self.assertIs(api.google.credentials, credentials)
                            body, _ = api._request(api.google, "trace_get", "GET", base + "/google")
                            self.assertEqual(body, b'{"test":true}')
                            api.export(b"test-packet")
                    adc.assert_called_once()
                    self.assertEqual(client_pairs[0], client_pairs[1])
            finally:
                server.shutdown()
                thread.join(timeout=2)

        self.assertEqual(len(observed), 4)
        first_google, first_am, second_google, second_am = observed
        self.assertEqual(first_google, second_google)
        self.assertEqual(first_am, second_am)
        self.assertNotEqual(first_google[1], first_am[1])
        self.assertEqual(first_google[2:], (config.project, None, None))
        self.assertEqual(first_am[2:], (None, config.token, None))

    def test_exclusive_checkout_with_bounded_wait_at_capacity(self):
        all_checked_out = threading.Barrier(CLIENT_POOL_SIZE + 1)
        release = threading.Event()

        with (
            patch("cloud.google.auth.default", side_effect=lambda **_: (AnonymousCredentials(), CONFIG.project)) as adc,
            closing(CloudClientPool(CONFIG)) as pool,
            ThreadPoolExecutor(max_workers=CLIENT_POOL_SIZE) as workers,
        ):
            def borrow():
                with CloudAPIs(CONFIG, pool=pool) as api:
                    all_checked_out.wait(timeout=5)
                    if not release.wait(timeout=5):
                        raise TimeoutError("test did not release clients")
                    return id(api.google), id(api.otlp)

            futures = [workers.submit(borrow) for _ in range(CLIENT_POOL_SIZE)]
            try:
                all_checked_out.wait(timeout=5)
                with self.assertRaisesRegex(CloudFailure, "^request_budget$"), pool.checkout(time.monotonic() + 1.05):
                    self.fail("client was shared with an active delivery")
                self.assertEqual(adc.call_count, CLIENT_POOL_SIZE)
            finally:
                release.set()
            pairs = [future.result(timeout=5) for future in futures]
            self.assertEqual(len({google for google, _ in pairs}), CLIENT_POOL_SIZE)
            self.assertEqual(len({otlp for _, otlp in pairs}), CLIENT_POOL_SIZE)
            with CloudAPIs(CONFIG, pool=pool) as api:
                self.assertIn((id(api.google), id(api.otlp)), pairs)
            self.assertEqual(adc.call_count, CLIENT_POOL_SIZE)

    def test_initialization_and_delivery_failures_release_the_slot(self):
        credentials = AnonymousCredentials()
        failed = [DefaultCredentialsError("test unavailable credentials")] * CLIENT_POOL_SIZE
        with (
            patch("cloud.google.auth.default", side_effect=(*failed, (credentials, CONFIG.project))) as adc,
            closing(CloudClientPool(CONFIG)) as pool,
        ):
            for _ in failed:
                with self.assertRaisesRegex(CloudFailure, "^google_auth$"), pool.checkout(time.monotonic() + 1.1):
                    self.fail("authentication failure was ignored")
            checked_out = []
            with self.assertRaisesRegex(CloudFailure, "^otel_export$"), pool.checkout(time.monotonic() + 1.1) as before:
                checked_out.append(before)
                raise CloudFailure("otel_export", 503)
            with pool.checkout(time.monotonic() + 1.1) as after:
                self.assertIs(after, checked_out[0])
            self.assertEqual(adc.call_count, CLIENT_POOL_SIZE + 1)

    def test_partial_initialization_closes_google_session(self):
        google_session = Mock()
        google_session.headers = {}
        credentials = AnonymousCredentials()
        with (
            patch("cloud.google.auth.default", return_value=(credentials, CONFIG.project)),
            closing(CloudClientPool(CONFIG)) as pool,
        ):
            with (
                patch("cloud.AuthorizedSession", return_value=google_session),
                patch("cloud.requests.Session", side_effect=RuntimeError("test OTLP init failure")),
            ):
                for _ in range(CLIENT_POOL_SIZE):
                    with (
                        self.assertRaisesRegex(RuntimeError, "^test OTLP init failure$"),
                        pool.checkout(time.monotonic() + 1.1),
                    ):
                        self.fail("incomplete clients were checked out")
            self.assertEqual(google_session.close.call_count, CLIENT_POOL_SIZE)
            with pool.checkout(time.monotonic() + 1.1) as clients:
                self.assertIs(clients.google.credentials, credentials)

    def test_shutdown_closes_idle_and_returning_clients(self):
        active_google, active_am, idle_google, idle_am = (Mock() for _ in range(4))
        pairs = (ClientPair(active_google, active_am), ClientPair(idle_google, idle_am))
        with patch("cloud._open_clients", side_effect=pairs), closing(CloudClientPool(CONFIG)) as pool:
            with self.assertRaisesRegex(ValueError, "configuration mismatch"):
                CloudAPIs(replace(CONFIG, token="different-synthetic-token"), pool=pool)
            with pool.checkout(time.monotonic() + 1.1):
                with pool.checkout(time.monotonic() + 1.1):
                    pass
                pool.close()
                idle_google.close.assert_called_once()
                idle_am.close.assert_called_once()
                active_google.close.assert_not_called()
                active_am.close.assert_not_called()
                with self.assertRaisesRegex(CloudFailure, "^request_budget$"), pool.checkout(time.monotonic() + 1.1):
                    self.fail("closed pool checked out a client")
            active_google.close.assert_called_once()
            active_am.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
