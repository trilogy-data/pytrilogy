"""OTLP/JSON trace encoding, by hand so trilogy takes no OpenTelemetry
dependency. Follows the protobuf JSON mapping OTLP specifies: ids are hex
strings, 64-bit integers are decimal strings, enums are their numbers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from trilogy.telemetry.model import (
    AttributeValue,
    Location,
    Resource,
    Span,
    Status,
)

SCOPE_NAME = "trilogy"

SPAN_KIND_INTERNAL = 1
SPAN_KIND_CLIENT = 3

_STATUS_CODES = {Status.UNSET: 0, Status.OK: 1, Status.ERROR: 2}
_STATUS_BY_CODE = {v: k for k, v in _STATUS_CODES.items()}


def encode_value(value: AttributeValue) -> dict[str, Any]:
    if isinstance(value, bool):
        return {"boolValue": value}
    if isinstance(value, int):
        return {"intValue": str(value)}
    if isinstance(value, float):
        return {"doubleValue": value}
    if isinstance(value, str):
        return {"stringValue": value}
    return {"arrayValue": {"values": [{"stringValue": str(v)} for v in value]}}


def decode_value(value: Mapping[str, Any]) -> AttributeValue:
    if "boolValue" in value:
        return bool(value["boolValue"])
    if "intValue" in value:
        return int(value["intValue"])
    if "doubleValue" in value:
        return float(value["doubleValue"])
    if "arrayValue" in value:
        return [str(decode_value(v)) for v in value["arrayValue"].get("values", [])]
    return str(value.get("stringValue", ""))


def encode_attributes(attributes: Mapping[str, AttributeValue]) -> list[dict[str, Any]]:
    return [{"key": k, "value": encode_value(v)} for k, v in attributes.items()]


def decode_attributes(
    encoded: Sequence[Mapping[str, Any]],
) -> dict[str, AttributeValue]:
    return {item["key"]: decode_value(item["value"]) for item in encoded}


def encode_span(span: Span) -> dict[str, Any]:
    remote = span.location == Location.REMOTE.value
    encoded: dict[str, Any] = {
        "traceId": span.trace_id,
        "spanId": span.span_id,
        "name": span.name,
        "kind": SPAN_KIND_CLIENT if remote else SPAN_KIND_INTERNAL,
        "startTimeUnixNano": str(span.start_ns),
        "endTimeUnixNano": str(span.end_ns),
        "attributes": encode_attributes(span.attributes),
    }
    if span.parent_span_id:
        encoded["parentSpanId"] = span.parent_span_id
    if span.status != Status.UNSET:
        status: dict[str, Any] = {"code": _STATUS_CODES[span.status]}
        if span.status_message:
            status["message"] = span.status_message
        encoded["status"] = status
    return encoded


def decode_span(encoded: Mapping[str, Any]) -> Span:
    status = encoded.get("status", {})
    return Span(
        name=encoded["name"],
        trace_id=encoded["traceId"],
        span_id=encoded["spanId"],
        parent_span_id=encoded.get("parentSpanId") or None,
        start_ns=int(encoded["startTimeUnixNano"]),
        end_ns=int(encoded["endTimeUnixNano"]),
        attributes=decode_attributes(encoded.get("attributes", [])),
        status=_STATUS_BY_CODE.get(int(status.get("code", 0)), Status.UNSET),
        status_message=status.get("message"),
    )


def encode_traces(spans: Sequence[Span], resource: Resource) -> dict[str, Any]:
    """An ``ExportTraceServiceRequest``."""
    return {
        "resourceSpans": [
            {
                "resource": {"attributes": encode_attributes(resource.attributes)},
                "scopeSpans": [
                    {
                        "scope": {"name": SCOPE_NAME},
                        "spans": [encode_span(s) for s in spans],
                    }
                ],
            }
        ]
    }


def decode_traces(payload: Mapping[str, Any]) -> list[Span]:
    return [
        decode_span(span)
        for resource_spans in payload.get("resourceSpans", [])
        for scope_spans in resource_spans.get("scopeSpans", [])
        for span in scope_spans.get("spans", [])
    ]


def decode_resource(payload: Mapping[str, Any]) -> Resource:
    for resource_spans in payload.get("resourceSpans", []):
        encoded = resource_spans.get("resource", {}).get("attributes", [])
        return Resource(decode_attributes(encoded))
    return Resource({})
