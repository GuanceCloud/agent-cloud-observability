import base64
import json
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from typing import cast
from unittest.mock import Mock
from urllib.parse import quote

from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
    ExportTraceServiceResponse,
)
from opentelemetry.proto.trace.v1.trace_pb2 import Status

from cloud import CLAIM_MEDIA, DONE_MEDIA, CloudAPIs, CloudFailure, Receipt
from main import Config, decode_push, forward, handler_for
from telemetry import (
    ACTIVITY_LOG,
    INFERENCE_LOG,
    SECOND_NS,
    read_native_trace,
    timestamp_ns,
)

PROJECT = "example-project"
TRACE_ID = "a1" * 16
ROOT_ID = 105624618234
MODEL_IDS = (14764209130651950423, 5536190589888961795)
SESSION = "session-synthetic"
USER_ID = "example-user-id"
EMAIL = "gemini-user@example.invalid"
START = "2026-12-09T09:00:00.000000001Z"
MID = "2026-12-09T09:00:02.000000002Z"
END = "2026-12-09T09:00:04.000000003Z"
ROOT_END = "2026-12-09T09:00:05.000000004Z"
RECEIVED = "2026-12-09T09:00:06.000000005Z"
MODEL = "gemini-test-model"
ENV = {
    "GCP_PROJECT": PROJECT,
    "EXPECTED_SUBSCRIPTION": f"projects/{PROJECT}/subscriptions/am-bridge",
    "OTLP_TRACE_ENDPOINT": "https://telemetry.example.invalid/v1/write/otel-llm",
    "OTLP_X_TOKEN": "synthetic-secret",
    "AGENT_ID": "agent_synthetic",
    "AGENT_NAME": "Gemini Enterprise 测试",
    "DEDUP_BUCKET": "gemini-am-dedup-test",
}
CONFIG = Config.from_env(ENV)


def log_name(stream):
    return f"projects/{PROJECT}/logs/{quote(stream, safe='')}"


def activity():
    return {
        "logName": log_name(ACTIVITY_LOG),
        "trace": TRACE_ID,
        "spanId": f"{ROOT_ID:016x}",
        "timestamp": ROOT_END,
        "receiveTimestamp": RECEIVED,
        "jsonPayload": {
            "logMetadata": {"methodName": "StreamAssist"},
            "request": {"query": {"parts": [{"text": "测试问题"}]}, "authSecret": "excluded"},
            "serviceTextReply": "测试回答",
            "userIamPrincipal": EMAIL,
        },
    }


def native(*, rpc_status: str | float | None = "OK"):
    def span(span_id, name, start, end, parent=None, **labels):
        result = {"spanId": str(span_id), "name": name, "startTime": start, "endTime": end, "labels": labels}
        if parent is not None:
            result["parentSpanId"] = str(parent)
        return result

    root_labels = {"rpc.status_code": rpc_status} if rpc_status is not None else {}
    return {
        "projectId": PROJECT,
        "traceId": TRACE_ID,
        "spans": [
            span(ROOT_ID, "AssistantService/StreamAssist", START, ROOT_END, **root_labels),
            span(44, "invoke_agent core_assistant", START, END, ROOT_ID, **{
                "gen_ai.operation.name": "invoke_agent",
                "gen_ai.agent.name": "core_assistant",
                "gen_ai.conversation.id": SESSION,
                "gemini_enterprise.assist_token": "excluded",
            }),
            span(MODEL_IDS[0], "generate_content", START, MID, 44, **{
                "gen_ai.operation.name": "generate_content",
                "gen_ai.request.model": MODEL,
                "gen_ai.usage.input_tokens": "10",
                "gen_ai.usage.output_tokens": "2",
            }),
            span(MODEL_IDS[1], "generate_content", MID, END, 44, **{
                "gen_ai.operation.name": "generate_content",
                "gen_ai.request.model": MODEL,
                "gen_ai.usage.input_tokens": "5",
                "gen_ai.usage.output_tokens": "3",
            }),
            span(23, "unknown", MID, END, ROOT_ID),
            span(24, "unrelated model", MID, END, **{"gen_ai.operation.name": "generate_content"}),
        ],
    }


def inference(index, *, cached=None, full_reference=False):
    payload = {
        "gen_ai.request.model": MODEL,
        "gen_ai.usage.input_tokens": (10, 5)[index],
        "gen_ai.usage.output_tokens": (2, 3)[index],
        "gen_ai.response.finish_reasons": ["STOP"],
        "gen_ai.input.messages": [{"role": "user", "parts": [{"type": "text", "content": f"in{index}"}]}],
        "gen_ai.output.messages": [{"role": "assistant", "parts": [{"type": "text", "content": f"out{index}"}]}],
        "user.id": USER_ID,
        "gemini_enterprise.assist_token": "excluded",
    }
    if cached is not None:
        payload["gen_ai.usage.cache_read.input_tokens"] = cached
    return {
        "logName": log_name(INFERENCE_LOG),
        "trace": f"projects/{PROJECT}/traces/{TRACE_ID}" if full_reference else TRACE_ID,
        "spanId": f"{MODEL_IDS[index]:016x}",
        "timestamp": (MID, END)[index],
        "insertId": f"test-inference-{index}",
        "jsonPayload": payload,
    }


def wrapped(entry, subscription=CONFIG.subscription):
    return json.dumps({
        "subscription": subscription,
        "message": {"data": base64.b64encode(json.dumps(entry).encode()).decode()},
    }).encode()


def before_delivery(seconds=25):
    received = timestamp_ns(RECEIVED)
    assert received is not None
    return received + seconds * SECOND_NS


def attrs(sequence):
    result = {}
    for pair in sequence:
        kind = pair.value.WhichOneof("value")
        value = getattr(pair.value, kind)
        if kind == "array_value":
            value = [item.string_value for item in value.values]
        result[pair.key] = value
    return result


class FakeAPI:
    def __init__(self):
        self.data: dict | None = native()
        self.logs = [inference(0, cached=0), inference(1, full_reference=True)]
        self.calls = []
        self.receipt: Receipt | None = None
        self.packet: bytes | None = None
        self.export_error: CloudFailure | None = None
        self.conflict = False
        self.commit_error = False

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def lookup(self, trace_id):
        self.calls.append(("lookup", trace_id))
        return self.receipt

    def trace(self, trace_id):
        self.calls.append(("trace", trace_id))
        return self.data

    def inferences(self, trace_id, root):
        self.calls.append(("inferences", trace_id, root.span_id))
        return self.logs, True

    def claim(self, trace_id, receipt, now):
        self.calls.append(("claim", trace_id))
        if self.conflict:
            return None
        self.receipt = Receipt("1" if receipt is None else "2", False, now)
        return self.receipt

    def export(self, packet):
        self.calls.append(("export", len(packet)))
        if self.export_error:
            raise self.export_error
        self.packet = packet

    def mark_complete(self, trace_id, claim):
        self.calls.append(("complete", trace_id, claim.generation))
        if self.commit_error:
            raise CloudFailure("storage_commit")
        self.receipt = Receipt("3", True, claim.created)


class ForwardTests(unittest.TestCase):
    def setUp(self):
        self.api = FakeAPI()
        self.cloud = cast(type[CloudAPIs], lambda _: self.api)

    def deliver(self, *, seconds=25, entry=None):
        return forward(entry or activity(), CONFIG, cloud=self.cloud, now_ns=lambda: before_delivery(seconds))

    def packet(self):
        packet = self.api.packet
        assert packet is not None
        return ExportTraceServiceRequest.FromString(packet)

    def test_exact_span_ids_and_fields_reach_otlp(self):
        failure = inference(0)
        failure["spanId"] = "0" * 15 + "f"
        failure["trace"] = "a2" * 16
        self.api.logs = [failure, *reversed(self.api.logs), self.api.logs[0]]
        result = self.deliver()
        self.assertEqual((result.outcome, result.status, result.models, result.matched), ("delivered", 204, 2, 2))
        resource = self.packet().resource_spans[0]
        self.assertEqual(attrs(resource.resource.attributes)["agent_id"], CONFIG.agent_id)
        self.assertEqual(attrs(resource.resource.attributes)["agent_runtime"], "agentscope")
        root, first, second = resource.scope_spans[0].spans
        self.assertEqual(root.trace_id.hex(), TRACE_ID)
        self.assertEqual(int.from_bytes(root.span_id, "big"), ROOT_ID)
        self.assertEqual(root.start_time_unix_nano, timestamp_ns(START))
        self.assertEqual(root.end_time_unix_nano, timestamp_ns(ROOT_END))
        self.assertEqual(root.status.code, Status.STATUS_CODE_OK)
        self.assertEqual(first.parent_span_id, root.span_id)
        self.assertEqual(second.parent_span_id, root.span_id)
        self.assertEqual(int.from_bytes(first.span_id, "big"), MODEL_IDS[0])
        self.assertEqual(int.from_bytes(second.span_id, "big"), MODEL_IDS[1])
        self.assertEqual((first.start_time_unix_nano, first.end_time_unix_nano), (timestamp_ns(START), timestamp_ns(MID)))
        root_attrs = attrs(root.attributes)
        first_attrs = attrs(first.attributes)
        second_attrs = attrs(second.attributes)
        self.assertEqual(root_attrs["rpc.status_code"], 0)
        self.assertEqual(root_attrs["status"], "ok")
        self.assertEqual(root_attrs["gen_ai.usage.input_tokens"], 15)
        self.assertEqual(root_attrs["gen_ai.usage.output_tokens"], 5)
        self.assertEqual(root_attrs["gen_ai.usage.cache_read.input_tokens"], 0)
        self.assertEqual(root_attrs["userIamPrincipal"], EMAIL)
        self.assertEqual(root_attrs["gcp_user_id"], USER_ID)
        self.assertEqual(root_attrs["gen_ai.provider.name"], "gcp.gen_ai")
        self.assertIn("测试问题", root_attrs["gen_ai.input.messages"])
        self.assertIn("测试回答", root_attrs["gen_ai.output.messages"])
        self.assertTrue(root_attrs["gcp.enrichment.complete"])
        self.assertEqual(first_attrs["gen_ai.request.model"], MODEL)
        self.assertEqual(first_attrs["gen_ai.usage.cache_read.input_tokens"], 0)
        self.assertEqual(first_attrs["gen_ai.response.finish_reasons"], ["STOP"])
        self.assertIn("in0", first_attrs["gen_ai.input.messages"])
        self.assertIn("out1", second_attrs["gen_ai.output.messages"])
        self.assertNotIn("gen_ai.usage.cache_read.input_tokens", second_attrs)
        packet = self.api.packet
        assert packet is not None
        self.assertNotIn(b"excluded", packet)
        self.assertNotIn(CONFIG.token.encode(), packet)
        self.assertEqual([c[0] for c in self.api.calls], ["lookup", "trace", "inferences", "claim", "export", "complete"])

    def test_coalesces_only_adjacent_plain_model_output_parts(self):
        def plain(content):
            return {"type": "text", "content": content}

        tool_call = {"type": "tool_call", "id": "search-1", "name": "search", "arguments": {"query": "test"}}
        tool_response = {"type": "tool_call_response", "id": "search-1", "response": {"text": "tool data"}}
        annotated = {**plain("带标记"), "annotations": [{"label": "test annotation"}]}
        model_input = [{"role": "user", "parts": [plain("保留"), plain("输入分片")]}]
        model_output = [
            {"role": "assistant", "parts": [
                plain("## 摘要\n会议于12月"), plain("1日举行。"), plain("\n\n第二段 "), plain("有空格"),
                tool_call, plain("取"), plain("回"), tool_response, plain("继续"), annotated, plain("原样"),
            ]},
            {"role": "assistant", "parts": [plain("下一条"), plain("消息")]},
        ]
        payload = self.api.logs[1]["jsonPayload"]
        payload.update({"gen_ai.input.messages": model_input, "gen_ai.output.messages": model_output})
        original_payload = json.dumps(payload)

        self.assertEqual(self.deliver().outcome, "delivered")
        root, first, second = self.packet().resource_spans[0].scope_spans[0].spans
        self.assertEqual(json.loads(attrs(root.attributes)["gen_ai.output.messages"]), [
            {"role": "assistant", "parts": [plain("测试回答")]},
        ])
        self.assertEqual(json.loads(attrs(first.attributes)["gen_ai.output.messages"]), [
            {"role": "assistant", "parts": [plain("out0")]},
        ])
        model_attrs = attrs(second.attributes)
        self.assertEqual(json.loads(model_attrs["gen_ai.input.messages"]), model_input)
        self.assertEqual(json.loads(model_attrs["gen_ai.output.messages"]), [
            {"role": "assistant", "parts": [
                plain("## 摘要\n会议于12月1日举行。\n\n第二段 有空格"),
                tool_call, plain("取回"), tool_response, plain("继续"), annotated, plain("原样"),
            ]},
            {"role": "assistant", "parts": [plain("下一条消息")]},
        ])
        self.assertEqual(json.dumps(payload), original_payload)

    def test_canonical_grpc_status_names_and_numeric_formats(self):
        for source, code, otlp_status, status in (
            ("DEADLINE_EXCEEDED", 4, Status.STATUS_CODE_ERROR, "error"),
            ("0", 0, Status.STATUS_CODE_OK, "ok"),
            (3, 3, Status.STATUS_CODE_ERROR, "error"),
            (14.0, 14, Status.STATUS_CODE_ERROR, "error"),
            ("unrecognized", None, Status.STATUS_CODE_UNSET, None),
            ("17", None, Status.STATUS_CODE_UNSET, None),
            (None, None, Status.STATUS_CODE_UNSET, None),
        ):
            with self.subTest(source=source):
                self.api = FakeAPI()
                self.api.data = native(rpc_status=source)
                self.assertEqual(self.deliver().outcome, "delivered")
                root = self.packet().resource_spans[0].scope_spans[0].spans[0]
                self.assertEqual(root.status.code, otlp_status)
                root_attrs = attrs(root.attributes)
                self.assertEqual(root_attrs.get("rpc.status_code"), code)
                self.assertEqual(root_attrs.get("status"), status)
                self.assertEqual(root_attrs.get("error.type"), f"grpc_{code}" if status == "error" else None)

    def test_delayed_or_missing_matches_use_only_native_token_fallback(self):
        self.api.logs[0].pop("spanId")
        self.api.logs[0]["jsonPayload"]["gen_ai.usage.input_tokens"] = 99
        self.assertEqual(self.deliver().outcome, "inference_logs_pending")
        self.assertIsNone(self.api.receipt)
        self.assertEqual(self.deliver(seconds=181).outcome, "delivered_partial")
        first = self.packet().resource_spans[0].scope_spans[0].spans[1]
        self.assertEqual(attrs(first.attributes)["gen_ai.usage.input_tokens"], 10)
        self.assertNotIn("gcp_user_id", attrs(first.attributes))
        self.assertNotIn("gen_ai.input.messages", attrs(first.attributes))

    def test_waits_for_native_trace_and_bounds_missing_trace_retry(self):
        self.api.data = None
        self.assertEqual(self.deliver(seconds=4).outcome, "trace_settling")
        self.assertEqual(self.api.calls, [])
        self.assertEqual(self.deliver().status, 503)
        final = self.deliver(seconds=901)
        self.assertEqual((final.status, final.outcome), (204, "native_trace_unavailable"))
        self.assertIsNone(self.api.receipt)

    def test_activity_span_id_must_match_native_stream_assist_root(self):
        entry = activity()
        entry["spanId"] = f"{MODEL_IDS[0]:016x}"
        result = self.deliver(entry=entry)
        self.assertEqual((result.outcome, result.status), ("native_trace_pending", 503))
        self.assertIsNone(self.api.packet)

        del entry["spanId"]
        self.assertIsNotNone(read_native_trace(native(), entry, PROJECT, TRACE_ID))
        entry["spanId"] = "invalid"
        self.assertIsNotNone(read_native_trace(native(), entry, PROJECT, TRACE_ID))

    def test_retry_and_reclaim_after_ambiguous_otlp_response(self):
        self.api.export_error = CloudFailure("otel_export", 429)
        retry = self.deliver()
        self.assertEqual((retry.status, retry.upstream_status), (503, 429))
        assert self.api.receipt is not None
        self.assertFalse(self.api.receipt.completed)
        self.api.export_error = None
        self.assertEqual(self.deliver(seconds=40).outcome, "another_delivery_in_progress")
        self.assertEqual(self.deliver(seconds=146).outcome, "delivered")
        self.assertEqual(self.deliver(seconds=147).outcome, "already_delivered")
        self.assertEqual(sum(c[0] == "export" for c in self.api.calls), 2)

    def test_contending_claim_and_failed_receipt_commit_nack(self):
        self.api.conflict = True
        self.assertEqual(self.deliver().outcome, "delivery_claim_conflict")
        self.assertIsNone(self.api.packet)
        self.api.conflict = False
        self.api.commit_error = True
        result = self.deliver()
        self.assertEqual((result.status, result.outcome), (503, "storage_commit"))
        self.assertIsNotNone(self.api.packet)
        assert self.api.receipt is not None
        self.assertFalse(self.api.receipt.completed)

    def test_wrong_stream_project_and_trace_are_not_forwarded(self):
        self.assertEqual(self.deliver(entry=inference(0)).outcome, "unrelated")
        entry = activity()
        entry["trace"] = f"projects/different-project/traces/{TRACE_ID}"
        self.assertEqual(self.deliver(entry=entry).outcome, "activity_has_no_trace")
        entry["logName"] = entry["logName"].replace(PROJECT, "different-project")
        self.assertEqual(self.deliver(entry=entry).outcome, "unrelated")
        self.assertEqual(self.api.calls, [])


class HttpTests(unittest.TestCase):
    def test_bad_envelope_ack_and_good_forward(self):
        api = FakeAPI()
        cloud = cast(type[CloudAPIs], lambda _: api)
        handler = handler_for(CONFIG, lambda entry, config: forward(
            entry, config, cloud=cloud, now_ns=lambda: before_delivery(),
        ))
        with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{server.server_port}"
                with urllib.request.urlopen(base + "/healthz", timeout=2) as response:
                    self.assertEqual(response.status, 204)
                for data in (b"invalid JSON", wrapped(activity(), "wrong"), wrapped(activity())):
                    with urllib.request.urlopen(base + "/pubsub", data=data, timeout=2) as response:
                        self.assertEqual(response.status, 204)
                api.receipt = None
                api.export_error = CloudFailure("otel_export", 503)
                with self.assertRaises(urllib.error.HTTPError) as error:
                    urllib.request.urlopen(base + "/pubsub", data=wrapped(activity()), timeout=2)
                self.assertEqual(error.exception.code, 503)
                self.assertEqual(sum(call[0] == "export" for call in api.calls), 2)
            finally:
                server.shutdown()
                thread.join(timeout=2)

    def test_wrong_endpoint_and_subscription_config_are_rejected(self):
        self.assertNotIn(CONFIG.token, repr(CONFIG))
        self.assertIsNone(decode_push(wrapped(activity(), "wrong"), CONFIG))
        for endpoint in ("http://telemetry.example/v1/write/otel-llm", "https://telemetry.example/v1/write/logging"):
            with self.assertRaises(ValueError):
                Config.from_env(dict(ENV, OTLP_TRACE_ENDPOINT=endpoint))


class ApiContractTests(unittest.TestCase):
    def setUp(self):
        self.api = CloudAPIs(CONFIG)
        self.api.google = Mock()
        self.api.otlp = Mock()
        self.request = Mock()
        self.api._request = self.request

    def test_cloud_logging_exact_filter_and_bounded_pagination(self):
        self.request.side_effect = [
            (json.dumps({"entries": [inference(0)], "nextPageToken": "next"}).encode(), ""),
            (json.dumps({"entries": [inference(1)]}).encode(), ""),
        ]
        trace = read_native_trace(native(), activity(), PROJECT, TRACE_ID)
        assert trace is not None
        logs, complete = self.api.inferences(TRACE_ID, trace.root)
        self.assertEqual(len(logs), 2)
        self.assertTrue(complete)
        query = self.request.call_args.kwargs["json"]
        self.assertIn(f'trace="{TRACE_ID}"', query["filter"])
        self.assertIn(f'trace="projects/{PROJECT}/traces/{TRACE_ID}"', query["filter"])
        self.assertIn(f'logName="{log_name(INFERENCE_LOG)}"', query["filter"])
        self.assertEqual(query["resourceNames"], [f"projects/{PROJECT}"])
        self.assertEqual(query["pageToken"], "next")
        self.request.reset_mock(side_effect=True)
        self.request.return_value = (b'{"nextPageToken":"still-more"}', "")
        self.assertFalse(self.api.inferences(TRACE_ID, trace.root)[1])
        self.assertEqual(self.request.call_count, 4)

    def test_gcs_claim_and_completion_use_generation_preconditions(self):
        pending = {"generation": "31", "contentType": CLAIM_MEDIA, "timeCreated": RECEIVED}
        complete = {"generation": "32", "contentType": DONE_MEDIA, "timeCreated": RECEIVED}
        self.request.side_effect = [
            (json.dumps(pending).encode(), ""),
            (json.dumps(complete).encode(), ""),
        ]
        claim = self.api.claim(TRACE_ID, None, before_delivery())
        assert claim is not None
        self.assertEqual(self.request.call_args.kwargs["params"]["ifGenerationMatch"], "0")
        self.assertEqual(claim.generation, "31")
        self.api.mark_complete(TRACE_ID, claim)
        self.assertEqual(self.request.call_args.kwargs["params"]["ifGenerationMatch"], "31")
        self.assertEqual(self.request.call_args.kwargs["headers"]["Content-Type"], DONE_MEDIA)

    def test_empty_and_rejected_otlp_responses(self):
        self.request.return_value = (b"", "")
        self.api.export(b"packet")
        headers = self.request.call_args.kwargs["headers"]
        self.assertEqual(headers["X-Token"], CONFIG.token)
        self.assertEqual(headers["to-headless"], "true")
        response = ExportTraceServiceResponse()
        response.partial_success.rejected_spans = 1
        self.request.return_value = (response.SerializeToString(), "application/x-protobuf")
        with self.assertRaisesRegex(CloudFailure, "otel_rejected"):
            self.api.export(b"packet")
        self.request.return_value = (b'{"partialSuccess":{"rejectedSpans":"2"}}', "application/json")
        with self.assertRaisesRegex(CloudFailure, "otel_rejected"):
            self.api.export(b"packet")
        self.request.return_value = (b'{"partialSuccess":"invalid"}', "application/json")
        with self.assertRaisesRegex(CloudFailure, "otel_response"):
            self.api.export(b"packet")


if __name__ == "__main__":
    unittest.main()
