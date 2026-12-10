"""Cloud Run entry point for Gemini Enterprise AM trace forwarding."""

import base64
import binascii
import json
import os
import re
import time
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass, field
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from cloud import LEASE_NS, CloudAPIs, CloudClientPool, CloudFailure
from telemetry import (
    ACTIVITY_LOG,
    SECOND_NS,
    correlate_inference,
    encode_trace,
    log_type,
    obj,
    read_native_trace,
    timestamp_ns,
    trace_id_for,
)

MAX_PUSH_BYTES = 2 * 1024 * 1024
MAX_PACKET_BYTES = 8 * 1024 * 1024
SETTLE_NS = 20 * SECOND_NS
ENRICH_WAIT_NS = 180 * SECOND_NS
TRACE_WAIT_NS = 900 * SECOND_NS
MAX_EVENT_AGE_NS = 24 * 60 * 60 * SECOND_NS


@dataclass(frozen=True)
class Config:
    project: str
    subscription: str
    endpoint: str
    token: str = field(repr=False)
    agent_id: str
    agent_name: str
    bucket: str

    @classmethod
    def from_env(cls, env):
        def must(name, pattern):
            value = env.get(name, "")
            if not re.fullmatch(pattern, value):
                raise ValueError(f"Invalid configuration for {name}")
            return value

        project = must("GCP_PROJECT", r"[a-z][a-z0-9-]{4,28}[a-z0-9]")
        subscription = must(
            "EXPECTED_SUBSCRIPTION", rf"projects/{re.escape(project)}/subscriptions/[A-Za-z][A-Za-z0-9_.~+%\-]{{2,254}}",
        )
        endpoint = must("OTLP_TRACE_ENDPOINT", r"[^\s]{1,400}")
        uri = urlsplit(endpoint)
        if (
            uri.scheme != "https" or uri.hostname is None or uri.username is not None or uri.password is not None
            or uri.path != "/v1/write/otel-llm" or uri.query or uri.fragment
        ):
            raise ValueError("OTLP_TRACE_ENDPOINT must be an HTTPS AM trace URL")
        return cls(
            project, subscription, endpoint, must("OTLP_X_TOKEN", r"[!-~]{1,1024}"),
            must("AGENT_ID", r"[A-Za-z0-9_.-]{1,128}"), must("AGENT_NAME", r"[^\x00-\x1F\x7F]{1,200}"),
            must("DEDUP_BUCKET", r"[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]"),
        )


@dataclass(frozen=True)
class Delivery:
    outcome: str
    status: int = 204
    trace_id: str | None = None
    models: int | None = None
    matched: int | None = None
    upstream_status: int | None = None

    def log(self):
        record = {
            "event": "gemini_am_delivery",
            "outcome": self.outcome,
            "trace_id": self.trace_id,
            "model_spans": self.models,
            "matched_inference_logs": self.matched,
            "upstream_status": self.upstream_status,
        }
        print(json.dumps({key: value for key, value in record.items() if value is not None}), flush=True)


def decode_push(body, config):
    if len(body) > MAX_PUSH_BYTES:
        return None
    try:
        envelope = obj(json.loads(body))
        data = obj(envelope.get("message")).get("data")
        if envelope.get("subscription") != config.subscription or not isinstance(data, str):
            return None
        return obj(json.loads(base64.b64decode(data, validate=True))) or None
    except (ValueError, binascii.Error, RecursionError):
        return None


def forward(entry, config, *, cloud: Callable[[Config], CloudAPIs] = CloudAPIs, now_ns=time.time_ns):
    payload = obj(entry.get("jsonPayload"))
    if (
        log_type(entry, config.project) != ACTIVITY_LOG
        or obj(payload.get("logMetadata")).get("methodName") != "StreamAssist"
    ):
        return Delivery("unrelated")
    trace_id = trace_id_for(entry, config.project)
    if not trace_id:
        return Delivery("activity_has_no_trace")
    received = timestamp_ns(entry.get("receiveTimestamp")) or timestamp_ns(entry.get("timestamp"))
    now = now_ns()
    if received is None or received > now + 300 * SECOND_NS or now - received > MAX_EVENT_AGE_NS:
        return Delivery("activity_timestamp_outside_window", trace_id=trace_id)
    age = now - received
    if age < SETTLE_NS:
        return Delivery("trace_settling", 503, trace_id)

    try:
        with cloud(config) as api:
            receipt = api.lookup(trace_id)
            if receipt is not None and receipt.completed:
                return Delivery("already_delivered", trace_id=trace_id)
            if receipt is not None and now - receipt.created < LEASE_NS:
                return Delivery("another_delivery_in_progress", 503, trace_id)

            trace = api.trace(trace_id)
            native = read_native_trace(trace, entry, config.project, trace_id) if trace is not None else None
            if native is None:
                if age < TRACE_WAIT_NS:
                    return Delivery("native_trace_pending", 503, trace_id)
                return Delivery("native_trace_unavailable", trace_id=trace_id)

            logs, read_all = api.inferences(trace_id, native.root)
            matched, observed = correlate_inference(native.models, logs, config.project, trace_id)
            models = len(native.models)
            ready = bool(models) and read_all and len(matched) == observed == models
            if not ready and age < ENRICH_WAIT_NS:
                return Delivery("inference_logs_pending", 503, trace_id, models, len(matched))

            packet = encode_trace(config, trace_id, native, entry, matched, ready)
            if len(packet) > MAX_PACKET_BYTES:
                packet = encode_trace(config, trace_id, native, entry, matched, ready, capture_content=False)
            if len(packet) > MAX_PACKET_BYTES:
                return Delivery("trace_too_large", trace_id=trace_id, models=models, matched=len(matched))

            claim = api.claim(trace_id, receipt, now_ns())
            if claim is None:
                return Delivery("delivery_claim_conflict", 503, trace_id)
            api.export(packet)
            api.mark_complete(trace_id, claim)
            return Delivery("delivered" if ready else "delivered_partial", 204, trace_id, models, len(matched))
    except CloudFailure as exc:
        return Delivery(exc.phase, 503, trace_id=trace_id, upstream_status=exc.status)


def handler_for(config, process=forward):
    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            super().setup()
            self.connection.settimeout(8)

        def _reply(self, status):
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            self._reply(204 if self.path == "/healthz" else 404)

        def do_POST(self):
            if self.path != "/pubsub":
                self._reply(404)
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                length = 0
            try:
                entry = decode_push(self.rfile.read(length), config) if 0 < length <= MAX_PUSH_BYTES else None
                result = process(entry, config) if entry else Delivery("invalid_pubsub_envelope")
            except TimeoutError:
                result = Delivery("pubsub_body_timeout", 503)
            except Exception:  # noqa: BLE001 - log a fixed outcome at the request boundary.
                result = Delivery("unexpected_handler_error", 503)
            if result.outcome != "unrelated":
                result.log()
            self._reply(result.status)

        def log_message(self, format, *args):
            pass

    return Handler


def main():
    try:
        config = Config.from_env(os.environ)
        port = int(os.environ.get("PORT", "8080"))
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    pool = CloudClientPool(config)
    process = partial(forward, cloud=partial(CloudAPIs, pool=pool))
    with closing(pool), ThreadingHTTPServer(("0.0.0.0", port), handler_for(config, process)) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
