"""Map Gemini Enterprise native spans and correlated Logging entries to OTLP."""

import calendar
import json
import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import groupby
from urllib.parse import unquote

from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
)
from opentelemetry.proto.trace.v1.trace_pb2 import Span, Status

ACTIVITY_LOG = "discoveryengine.googleapis.com/gemini_enterprise_user_activity"
INFERENCE_LOG = "discoveryengine.googleapis.com/gen_ai.client.inference.operation.details"
TOKEN_FIELDS = (
    "gen_ai.usage.input_tokens",
    "gen_ai.usage.output_tokens",
    "gen_ai.usage.cache_read.input_tokens",
)
MODEL_OPERATIONS = {"generate_content", "stream_generate_content", "chat", "text_completion"}
GRPC_STATUS_CODES = {
    "OK": 0,
    "CANCELLED": 1,
    "UNKNOWN": 2,
    "INVALID_ARGUMENT": 3,
    "DEADLINE_EXCEEDED": 4,
    "NOT_FOUND": 5,
    "ALREADY_EXISTS": 6,
    "PERMISSION_DENIED": 7,
    "RESOURCE_EXHAUSTED": 8,
    "FAILED_PRECONDITION": 9,
    "ABORTED": 10,
    "OUT_OF_RANGE": 11,
    "UNIMPLEMENTED": 12,
    "INTERNAL": 13,
    "UNAVAILABLE": 14,
    "DATA_LOSS": 15,
    "UNAUTHENTICATED": 16,
}
SECOND_NS = 1_000_000_000
MAX_CONTENT_BYTES = 256 * 1024
RFC3339 = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})")
TRACE_ID = re.compile("[0-9a-f]{32}")
LOG_SPAN_ID = re.compile("[0-9a-fA-F]{16}")


def obj(value):
    return value if isinstance(value, dict) else {}


def text_value(value, limit=4096):
    return value if isinstance(value, str) and value.strip() and len(value) <= limit else None


def count_value(value):
    if isinstance(value, str) and len(value) <= 19 and re.fullmatch(r"[0-9]+", value):
        value = int(value)
    if type(value) is float and math.isfinite(value) and value.is_integer():
        value = int(value)
    return value if type(value) is int and 0 <= value < (1 << 63) else None


def log_type(entry, project):
    name = entry.get("logName")
    prefix = f"projects/{project}/logs/"
    if isinstance(name, str) and name.startswith(prefix):
        return unquote(name.removeprefix(prefix))
    return None


def trace_id_for(entry, project):
    raw = entry.get("trace")
    if not isinstance(raw, str):
        return None
    value = raw.removeprefix(f"projects/{project}/traces/")
    if TRACE_ID.fullmatch(value) and value != "0" * 32:
        return value
    return None


def timestamp_ns(value):
    if not isinstance(value, str) or not (match := RFC3339.fullmatch(value)):
        return None
    try:
        instant = datetime.fromisoformat(match[1] + match[3]).astimezone(UTC)
        seconds = calendar.timegm(instant.utctimetuple())
        nanos = seconds * SECOND_NS + int((match[2] or "").ljust(9, "0"))
    except (ValueError, OverflowError):
        return None
    return nanos if 0 < nanos < (1 << 64) else None


def utc_second(nanos):
    return datetime.fromtimestamp(nanos // SECOND_NS, UTC).isoformat().replace("+00:00", "Z")


def decimal_span_id(value):
    if isinstance(value, str) and re.fullmatch("[0-9]{1,20}", value):
        number = int(value)
        return number if 0 < number < (1 << 64) else None
    return None


def logging_span_id(entry):
    value = entry.get("spanId")
    if isinstance(value, str) and LOG_SPAN_ID.fullmatch(value):
        return int(value, 16) or None
    return None


@dataclass(frozen=True)
class NativeSpan:
    span_id: int
    parent_id: int | None
    name: str
    start: int
    end: int
    labels: dict

    @property
    def operation(self):
        return self.labels.get("gen_ai.operation.name")


@dataclass(frozen=True)
class NativeTrace:
    root: NativeSpan
    agent: NativeSpan | None
    models: tuple[NativeSpan, ...]


def _under_root(span, root, by_id):
    parents = set()
    parent_id = span.parent_id
    while parent_id and parent_id not in parents:
        if parent_id == root.span_id:
            return root.start <= span.start < span.end <= root.end
        parents.add(parent_id)
        parent = by_id.get(parent_id)
        parent_id = parent.parent_id if parent else None
    return False


def read_native_trace(trace, activity, project, trace_id):
    if trace.get("traceId") != trace_id or trace.get("projectId") not in (None, project):
        return None
    by_id = {}
    for row in trace.get("spans") or []:
        if not isinstance(row, dict):
            continue
        span_id = decimal_span_id(row.get("spanId"))
        start = timestamp_ns(row.get("startTime"))
        end = timestamp_ns(row.get("endTime"))
        if not span_id or start is None or end is None or start >= end:
            continue
        by_id[span_id] = NativeSpan(
            span_id, decimal_span_id(row.get("parentSpanId")),
            text_value(row.get("name"), 256) or "", start, end, obj(row.get("labels")),
        )
    activity_span_id = logging_span_id(activity)
    roots = [
        span for span in by_id.values()
        if (activity_span_id is None or span.span_id == activity_span_id)
        and (
            span.name.rsplit("/", 1)[-1] == "StreamAssist"
            or span.labels.get("rpc.method") == "StreamAssist"
        )
    ]
    if len(roots) != 1:
        return None
    root = roots[0]
    descendants = sorted(
        (span for span in by_id.values() if _under_root(span, root, by_id)),
        key=lambda span: (span.start, span.span_id),
    )
    agent = next((span for span in descendants if span.operation == "invoke_agent"), None)
    models = tuple(span for span in descendants if isinstance(span.operation, str) and span.operation in MODEL_OPERATIONS)
    return NativeTrace(root, agent, models)


def correlate_inference(models, entries, project, trace_id):
    """Join source inference entries by their exact native span IDs."""
    explicit = {}
    seen = set()
    observed = 0
    by_id = {span.span_id: span for span in models}
    for entry in entries:
        if not isinstance(entry, dict) or log_type(entry, project) != INFERENCE_LOG:
            continue
        if trace_id_for(entry, project) != trace_id or not isinstance(entry.get("jsonPayload"), dict):
            continue
        insert_id = text_value(entry.get("insertId"), 256)
        if insert_id and insert_id in seen:
            continue
        if insert_id:
            seen.add(insert_id)
        observed += 1
        payload = entry["jsonPayload"]
        ref = logging_span_id(entry)
        if ref in by_id:
            explicit.setdefault(ref, []).append(payload)
    matched = {span_id: rows[0] for span_id, rows in explicit.items() if len(rows) == 1}
    return matched, observed


def _message_attrs(attrs, key, value):
    if not isinstance(value, list) or not value:
        return
    packed = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    if len(packed.encode()) <= MAX_CONTENT_BYTES:
        attrs[key] = packed


def _plain_text_part(part):
    return (
        isinstance(part, dict)
        and part.keys() == {"type", "content"}
        and part["type"] == "text"
        and isinstance(part["content"], str)
    )


def _coalesce_output_messages(messages):
    """Keep streamed text contiguous in AM's Markdown preview."""
    if not isinstance(messages, list):
        return messages
    output = []
    for message in messages:
        if not isinstance(message, dict) or not isinstance(parts := message.get("parts"), list):
            output.append(message)
            continue
        merged = []
        for is_text, run in groupby(parts, _plain_text_part):
            if is_text:
                first = next(run)
                content = first["content"] + "".join(part["content"] for part in run)
                merged.append({**first, "content": content})
            else:
                merged.extend(run)
        output.append({**message, "parts": merged})
    return output


def _activity_content(attrs, payload):
    query = obj(obj(payload.get("request")).get("query"))
    parts = []
    if isinstance(query.get("parts"), list):
        parts = [
            part["text"] for part in query["parts"]
            if isinstance(part, dict) and isinstance(part.get("text"), str)
        ]
    if not parts and isinstance(query.get("text"), str):
        parts = [query["text"]]
    if parts:
        _message_attrs(attrs, "gen_ai.input.messages", [{
            "role": "user", "parts": [{"type": "text", "content": part} for part in parts],
        }])
    reply = payload.get("serviceTextReply")
    if isinstance(reply, str):
        _message_attrs(attrs, "gen_ai.output.messages", [{
            "role": "assistant", "parts": [{"type": "text", "content": reply}],
        }])


def _add_attributes(destination, attributes):
    for key, value in attributes.items():
        if value is None:
            continue
        pair = destination.add(key=key)
        if isinstance(value, str):
            pair.value.string_value = value
        elif type(value) is bool:
            pair.value.bool_value = value
        elif type(value) is int:
            pair.value.int_value = value
        else:
            for item in value:
                pair.value.array_value.values.add(string_value=item)


def _model_attrs(span, payload, common, capture_content):
    attrs = {**common, "gen_ai.operation.name": "chat"}
    for key in ("gen_ai.request.model", "gen_ai.response.model"):
        attrs[key] = text_value(payload.get(key)) or text_value(span.labels.get(key))
    for key in TOKEN_FIELDS:
        value = count_value(payload.get(key))
        attrs[key] = count_value(span.labels.get(key)) if value is None else value
    finishes = payload.get("gen_ai.response.finish_reasons", span.labels.get("gen_ai.response.finish_reasons"))
    if isinstance(finishes, str):
        try:
            finishes = json.loads(finishes)
        except ValueError:
            finishes = [finishes]
    if isinstance(finishes, list) and all(text_value(item, 128) is not None for item in finishes):
        attrs["gen_ai.response.finish_reasons"] = finishes
    user_id = text_value(payload.get("user.id"))
    attrs.update({"user.id": user_id, "user_id": user_id, "gcp_user_id": user_id})
    if capture_content:
        _message_attrs(attrs, "gen_ai.input.messages", payload.get("gen_ai.input.messages"))
        _message_attrs(attrs, "gen_ai.output.messages", _coalesce_output_messages(payload.get("gen_ai.output.messages")))
    return attrs


def encode_trace(config, trace_id, native, activity, matched, ready, *, capture_content=True):
    packet = ExportTraceServiceRequest()
    resource = packet.resource_spans.add()
    _add_attributes(resource.resource.attributes, {
        "service.name": "gemini-enterprise-am",
        "agent_id": config.agent_id,
        "agent_name": config.agent_name,
        "agent_runtime": "agentscope",
        "cloud.provider": "gcp",
        "cloud.account.id": config.project,
    })
    scope = resource.scope_spans.add()
    scope.scope.name = "gemini-enterprise-am-bridge"
    payload = activity["jsonPayload"]
    labels = native.agent.labels if native.agent else {}
    conversation = text_value(labels.get("gen_ai.conversation.id"))
    common = {
        "gen_ai.provider.name": "gcp.gen_ai",
        "gen_ai.agent.name": text_value(labels.get("gen_ai.agent.name")),
        "gen_ai.conversation.id": conversation,
        "session_id": conversation,
        "gcp_trace_id": trace_id,
        "userIamPrincipal": text_value(payload.get("userIamPrincipal")),
        "user_name": text_value(payload.get("userIamPrincipal")),
    }
    attrs_root = {**common, "gen_ai.operation.name": "invoke_agent", "gcp.enrichment.complete": ready}
    if capture_content:
        _activity_content(attrs_root, payload)
    else:
        attrs_root["gcp.content.omitted"] = True
    model_attributes = [
        _model_attrs(span, matched.get(span.span_id, {}), common, capture_content)
        for span in native.models
    ]
    for key in TOKEN_FIELDS:
        observed = [attrs[key] for attrs in model_attributes if attrs[key] is not None]
        if observed and sum(observed) < (1 << 63):
            attrs_root[key] = sum(observed)
    for key in ("user.id", "user_id", "gcp_user_id"):
        ids = {attrs[key] for attrs in model_attributes if attrs.get(key) is not None}
        if len(ids) == 1:
            attrs_root[key] = ids.pop()

    trace_bytes = bytes.fromhex(trace_id)
    root_id = native.root.span_id.to_bytes(8, "big")
    root = scope.spans.add(
        trace_id=trace_bytes, span_id=root_id, name="invoke_agent", kind=Span.SPAN_KIND_SERVER,
        start_time_unix_nano=native.root.start, end_time_unix_nano=native.root.end,
    )
    rpc_label = native.root.labels.get("rpc.status_code")
    rpc_status = GRPC_STATUS_CODES.get(rpc_label) if isinstance(rpc_label, str) else None
    if rpc_status is None:
        rpc_status = count_value(rpc_label)
    if rpc_status is not None and rpc_status in GRPC_STATUS_CODES.values():
        root.status.code = Status.STATUS_CODE_OK if rpc_status == 0 else Status.STATUS_CODE_ERROR
        attrs_root.update({"rpc.status_code": rpc_status, "status": "ok" if rpc_status == 0 else "error"})
        if rpc_status:
            attrs_root["error.type"] = f"grpc_{rpc_status}"
    _add_attributes(root.attributes, attrs_root)
    for span, attrs in zip(native.models, model_attributes, strict=True):
        model = scope.spans.add(
            trace_id=trace_bytes, span_id=span.span_id.to_bytes(8, "big"), parent_span_id=root_id,
            name="llm", kind=Span.SPAN_KIND_CLIENT,
            start_time_unix_nano=span.start, end_time_unix_nano=span.end,
        )
        _add_attributes(model.attributes, attrs)
    return packet.SerializeToString()
