"""Bounded calls to Cloud Trace, Cloud Logging, GCS, and the AM OTLP receiver."""

import json
import re
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from threading import Condition
from urllib.parse import quote

import google.auth
import requests
from google.auth.exceptions import GoogleAuthError
from google.auth.transport.requests import AuthorizedSession
from google.protobuf.message import DecodeError
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceResponse,
)

from telemetry import INFERENCE_LOG, SECOND_NS, count_value, timestamp_ns, utc_second

MAX_GOOGLE_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_OTLP_RESPONSE_BYTES = 64 * 1024
JSON_MEDIA = "application/json"
CLAIM_MEDIA = "application/x-gemini-am-pending"
DONE_MEDIA = "application/x-gemini-am-completed"
META_FIELDS = "generation,timeCreated,contentType"
LEASE_NS = 120 * SECOND_NS
CLIENT_POOL_SIZE = 4
MIN_REQUEST_SECONDS = 1


class CloudFailure(Exception):
    def __init__(self, phase, status=None):
        self.phase = phase
        self.status = status
        super().__init__(phase)


@dataclass(frozen=True)
class Receipt:
    generation: str
    completed: bool
    created: int


@dataclass(frozen=True)
class ClientPair:
    google: AuthorizedSession
    otlp: requests.Session

    def close(self):
        try:
            self.google.close()
        finally:
            self.otlp.close()


def _open_clients(project):
    try:
        credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    except (GoogleAuthError, requests.RequestException) as exc:
        raise CloudFailure("google_auth") from exc
    with ExitStack() as cleanup:
        google_session = AuthorizedSession(credentials, refresh_timeout=4)
        cleanup.callback(google_session.close)
        google_session.headers["x-goog-user-project"] = project
        otlp_session = requests.Session()
        cleanup.pop_all()
    return ClientPair(google_session, otlp_session)


class CloudClientPool:
    """Instance-local clients that are owned by one delivery at a time."""

    def __init__(self, config):
        self._config = config
        self._available: list[ClientPair | None] = [None] * CLIENT_POOL_SIZE
        self._condition = Condition()
        self._closed = False

    @property
    def config(self):
        return self._config

    @contextmanager
    def checkout(self, deadline):
        with self._condition:
            wait = deadline - time.monotonic() - MIN_REQUEST_SECONDS
            ready = wait >= 0 and self._condition.wait_for(
                lambda: self._closed or bool(self._available), timeout=wait,
            )
            if not ready or self._closed or deadline - time.monotonic() < MIN_REQUEST_SECONDS:
                raise CloudFailure("request_budget")
            clients = self._available.pop()
        try:
            if clients is None:
                clients = _open_clients(self.config.project)
            yield clients
        finally:
            self._release(clients)

    def _release(self, clients):
        reusable = None
        try:
            if clients is not None:
                # Keep connections and credentials, with a fresh cookie jar per delivery.
                clients.google.cookies.clear()
                clients.otlp.cookies.clear()
                reusable = clients
        finally:
            with self._condition:
                closed = self._closed
                if not closed:
                    self._available.append(reusable)
                    self._condition.notify()
            if clients is not None and (closed or reusable is None):
                clients.close()

    def close(self):
        with self._condition:
            self._closed = True
            idle, self._available = self._available, []
            self._condition.notify_all()
        with ExitStack() as cleanup:
            for clients in idle:
                if clients is not None:
                    cleanup.callback(clients.close)


def _decode_object(body, phase):
    try:
        doc = json.loads(body)
    except (ValueError, RecursionError) as exc:
        raise CloudFailure(phase) from exc
    if not isinstance(doc, dict):
        raise CloudFailure(phase)
    return doc


def _read_receipt(doc):
    generation = doc.get("generation")
    created = timestamp_ns(doc.get("timeCreated"))
    state = doc.get("contentType")
    if not isinstance(generation, str) or not re.fullmatch("[1-9][0-9]{0,19}", generation):
        raise CloudFailure("receipt_invalid")
    if created is None or state not in (CLAIM_MEDIA, DONE_MEDIA):
        raise CloudFailure("receipt_invalid")
    return Receipt(generation, state == DONE_MEDIA, created)


class CloudAPIs:
    def __init__(self, config, *, pool: CloudClientPool | None = None):
        if pool is not None and pool.config is not config:
            raise ValueError("Cloud client pool configuration mismatch")
        self.config = config
        self.deadline = time.monotonic() + 42
        self._pool = pool

    def __enter__(self):
        with ExitStack() as resources:
            if self._pool is None:
                clients = _open_clients(self.config.project)
                resources.callback(clients.close)
            else:
                clients = resources.enter_context(self._pool.checkout(self.deadline))
            self.google = clients.google
            self.otlp = clients.otlp
            self._resources = resources.pop_all()
        return self

    def __exit__(self, *_):
        self._resources.close()

    def _request(
        self, session, phase, method, url, *, allowed=(200,), ignored=(),
        max_bytes=MAX_GOOGLE_RESPONSE_BYTES, **options,
    ):
        remaining = self.deadline - time.monotonic()
        if remaining < MIN_REQUEST_SECONDS:
            raise CloudFailure("request_budget")
        timeout = (min(2, remaining / 3), min(6, remaining * 2 / 3))
        try:
            with session.request(
                method, url, timeout=timeout, stream=True, allow_redirects=False, **options,
            ) as response:
                if response.status_code in ignored:
                    return None, ""
                if response.status_code not in allowed:
                    raise CloudFailure(phase, response.status_code)
                buf = bytearray()
                for chunk in response.iter_content(65536):
                    if time.monotonic() > self.deadline or len(buf) + len(chunk) > max_bytes:
                        raise CloudFailure(phase, response.status_code)
                    buf.extend(chunk)
                return bytes(buf), response.headers.get("Content-Type", "")
        except (GoogleAuthError, requests.RequestException) as exc:
            raise CloudFailure(phase) from exc

    def trace(self, trace_id):
        endpoint = f"https://cloudtrace.googleapis.com/v1/projects/{self.config.project}/traces/{trace_id}"
        data, _ = self._request(self.google, "trace_get", "GET", endpoint, ignored=(404,))
        return None if data is None else _decode_object(data, "trace_decode")

    def inferences(self, trace_id, root):
        project = self.config.project
        name = f"projects/{project}/logs/{quote(INFERENCE_LOG, safe='')}"
        fqn = f"projects/{project}/traces/{trace_id}"
        start = utc_second(max(0, root.start - 3 * SECOND_NS))
        end = utc_second(root.end + 4 * SECOND_NS)
        query = {
            "resourceNames": [f"projects/{project}"],
            "filter": (
                f'logName="{name}" AND (trace="{trace_id}" OR trace="{fqn}") '
                f'AND timestamp>="{start}" AND timestamp<="{end}"'
            ),
            "orderBy": "timestamp desc",
            "pageSize": 100,
        }
        entries = []
        for _ in range(4):
            data, _ = self._request(
                self.google, "logging_read", "POST", "https://logging.googleapis.com/v2/entries:list",
                json=query,
                params={"fields": "entries(logName,trace,spanId,insertId,timestamp,jsonPayload),nextPageToken"},
            )
            page = _decode_object(data, "logging_decode")
            rows = page.get("entries", [])
            if not isinstance(rows, list):
                raise CloudFailure("logging_decode")
            entries.extend(rows)
            next_page = page.get("nextPageToken")
            if not isinstance(next_page, str) or not next_page:
                return entries, True
            query["pageToken"] = next_page
        return entries, False

    def lookup(self, trace_id):
        name = quote(f"traces/{trace_id}", safe="")
        endpoint = f"https://storage.googleapis.com/storage/v1/b/{self.config.bucket}/o/{name}"
        data, _ = self._request(
            self.google, "storage_lookup", "GET", endpoint, params={"fields": META_FIELDS}, ignored=(404,),
        )
        return None if data is None else _read_receipt(_decode_object(data, "storage_decode"))

    def _put(self, trace_id, media_type, expected_generation):
        endpoint = f"https://storage.googleapis.com/upload/storage/v1/b/{self.config.bucket}/o"
        data, _ = self._request(
            self.google, "storage_write", "POST", endpoint, data=b"",
            headers={"Content-Type": media_type}, ignored=(412,),
            params={
                "name": f"traces/{trace_id}", "uploadType": "media",
                "ifGenerationMatch": expected_generation, "fields": META_FIELDS,
            },
        )
        return None if data is None else _read_receipt(_decode_object(data, "storage_decode"))

    def claim(self, trace_id, receipt, now):
        if receipt and (receipt.completed or now - receipt.created < LEASE_NS):
            return None
        return self._put(trace_id, CLAIM_MEDIA, receipt.generation if receipt else "0")

    def mark_complete(self, trace_id, claim):
        receipt = self._put(trace_id, DONE_MEDIA, claim.generation)
        if receipt is None or not receipt.completed:
            raise CloudFailure("storage_commit")

    def export(self, packet):
        data, media_type = self._request(
            self.otlp, "otel_export", "POST", self.config.endpoint, data=packet,
            max_bytes=MAX_OTLP_RESPONSE_BYTES,
            headers={
                "Content-Type": "application/x-protobuf",
                "X-Token": self.config.token,
                "to-headless": "true",
            },
        )
        if not data:
            return
        if JSON_MEDIA in media_type:
            envelope = _decode_object(data, "otel_response")
            if not envelope:
                return
            partial_key = "partialSuccess" if "partialSuccess" in envelope else "partial_success"
            partial = envelope.get(partial_key)
            if isinstance(partial, dict):
                rejected = partial.get("rejectedSpans", partial.get("rejected_spans", 0))
                if count_value(rejected) != 0:
                    raise CloudFailure("otel_rejected")
                return
            raise CloudFailure("otel_response")
        try:
            response = ExportTraceServiceResponse.FromString(data)
        except DecodeError as exc:
            raise CloudFailure("otel_response") from exc
        if response.partial_success.rejected_spans != 0:
            raise CloudFailure("otel_rejected")
