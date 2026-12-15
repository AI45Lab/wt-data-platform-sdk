"""Validate the final conversation in a trajectory session.

Item shape is validated by the JSON specs bundled in ``tools/schema``; this
module only owns the rules that span messages (pairing, ordering, roles).
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from functools import cache
from importlib.resources import as_file, files
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from ..exceptions import StageTransformError
from ..stage import ETLStage, Session, SessionPatch, StageContext

_SPEC_FILES = {
    "chat": "openai_chat.json",
    "response": "openai_responses.json",
}
# The bundled specs model variants with oneOf plus a `discriminator`. Dispatching
# on the discriminator keeps every schema error attached to the field that broke
# instead of collapsing into "is not valid under any of the given schemas".
_CHAT_ROLE_SCHEMAS = {
    "developer": "ChatCompletionRequestDeveloperMessage",
    "system": "ChatCompletionRequestSystemMessage",
    "user": "ChatCompletionRequestUserMessage",
    "assistant": "ChatCompletionRequestAssistantMessage",
    "tool": "ChatCompletionRequestToolMessage",
    "function": "ChatCompletionRequestFunctionMessage",
}
_RESPONSE_ITEM_SCHEMAS = {
    "function_call": "FunctionToolCall",
    "function_call_output": "FunctionCallOutputItemParam",
    "reasoning": "ReasoningItem",
    "compaction": "CompactionSummaryItemParam",
}
# Definitions the code addresses by name; a spec missing one is broken, not a
# bad record, so it is caught while loading instead of per record.
_SPEC_REQUIRED_SCHEMAS = {
    "chat": set(_CHAT_ROLE_SCHEMAS.values()) | {"ChatCompletionRequestMessage"},
    "response": set(_RESPONSE_ITEM_SCHEMAS.values())
    | {"InputMessage", "OutputMessage", "Item", "ItemReferenceParam"},
}
# Bounded diagnostics keep one pathological record from producing a megabyte
# long StageTransformError message in logs and failure records.
_MAX_REPORTED_ERRORS = 20
_MAX_ERROR_MESSAGE_CHARS = 200


class CheckTrajectoryStage(ETLStage):
    """Check the last record and report issues without blocking downstream stages."""

    name = "check_trajectory"
    version = "3"
    required_fields = ("id", "messages", "response", "job_id", "is_session_completed")
    output_fields = ()
    dependencies = ()
    job_discovery_filter = "is_session_completed = true"

    def transform_session(
        self,
        session: Session,
        context: StageContext,
    ) -> SessionPatch:
        if not session:
            return {}
        completed_records = [
            record for record in session if record.get("is_session_completed") is True
        ]
        if not completed_records:
            return {}

        record = completed_records[-1]
        record_id = record.get("id")
        job_id = record.get("job_id")
        try:
            messages = _decode_json(record.get("messages"), "messages", record_id)
            response = _decode_json(record.get("response"), "response", record_id)
            _require_messages(messages, record_id)
            response_items = _normalize_response_items(response, record_id)
            conversation = [*messages, *response_items]
            api_format = "response" if "codex" in job_id.lower() else "chat"
            errors = _validate_conversation(conversation, api_format)
            if errors:
                details = _describe_errors(errors)
                context.warn(
                    f"trajectory {api_format} validation failed for record {record_id!r}: {details}",
                    warning_type="TrajectoryValidation",
                )
        except _SpecError as exc:
            context.warn(
                f"trajectory check unusable for record {record_id!r}: {exc}",
                warning_type="TrajectorySpecInvalid",
            )
        except StageTransformError as exc:
            context.warn(str(exc), warning_type="TrajectoryValidation")
        except Exception as exc:  # noqa: BLE001
            context.warn(
                f"trajectory check unavailable for record {record_id!r}: "
                f"{type(exc).__name__}: {exc}",
                warning_type="TrajectoryCheckUnavailable",
            )
        return {}


def _decode_json(value: object, field: str, record_id: str) -> object:
    """Decode one JSON encoded record field, or reject the record."""
    if not isinstance(value, str) or not value.strip():
        raise StageTransformError(
            f"{field} must be a non-empty JSON string for record {record_id!r}",
            record_id=record_id,
        )
    try:
        return json.loads(value)
    except (TypeError, ValueError) as exc:
        raise StageTransformError(
            f"{field} contains malformed JSON for record {record_id!r}",
            record_id=record_id,
        ) from exc


def _require_messages(messages: object, record_id: str) -> None:
    """Reject anything but a non-empty JSON array of message objects."""
    if (
        not isinstance(messages, list)
        or not messages
        or not all(isinstance(message, Mapping) for message in messages)
    ):
        raise StageTransformError(
            f"messages must be a non-empty JSON array of objects for record {record_id!r}",
            record_id=record_id,
        )


def _normalize_response_items(response: object, record_id: str) -> list[Mapping[str, Any]]:
    """Validate the response and normalize it to a non-empty list of items."""
    if isinstance(response, Mapping):
        return [response]
    if (
        isinstance(response, list)
        and response
        and all(isinstance(item, Mapping) for item in response)
    ):
        return response
    raise StageTransformError(
        f"response must be a JSON object or a non-empty JSON array of objects "
        f"for record {record_id!r}",
        record_id=record_id,
    )


def _describe_errors(errors: Sequence[Mapping[str, str]]) -> str:
    """Render a warning body: a capped summary plus one line per error."""
    summary = (
        f"error_count={len(errors)}, "
        f"truncated={str(len(errors) > _MAX_REPORTED_ERRORS).lower()}"
    )
    details = [
        f"path={error['path']}, source={error['source']}, "
        f"message={error['message'][:_MAX_ERROR_MESSAGE_CHARS]}"
        for error in errors[:_MAX_REPORTED_ERRORS]
    ]
    return " | ".join([summary, *details])


class _SpecError(StageTransformError):
    """Raised when a bundled schema file is unusable, unlike bad record data."""


class _Spec:
    """Validate one item against one definition bundled with the spec file.

    The definitions live in a top level ``schemas`` object and point at each
    other with document relative ``#/schemas/...`` references. Such a reference
    only resolves while the validator's root is that whole document, so each
    validator keeps the definitions as its root and validates through ``$ref``.
    """

    def __init__(self, path: str, required: set[str]) -> None:
        with open(path, encoding="utf-8") as file:
            document = json.load(file)

        definitions = document.get("schemas") if isinstance(document, Mapping) else None
        if not definitions:
            raise _SpecError(f"schema spec {path!r} has no 'schemas' object")
        missing = required - set(definitions)
        if missing:
            raise _SpecError(f"schema spec {path!r} is missing {', '.join(sorted(missing))}")

        self._validators: dict[str, Any] = {}
        for name, definition in definitions.items():
            try:
                Draft202012Validator.check_schema(definition)
            except SchemaError as exc:
                raise _SpecError(
                    f"schema spec {path!r} definition {name!r} is invalid: {exc.message}"
                ) from exc
            self._validators[name] = Draft202012Validator(
                {"schemas": definitions, "$ref": f"#/schemas/{name}"}
            )

    def validate(self, data: Any, schema_name: str) -> list[str]:
        validator = self._validators.get(schema_name)
        if validator is None:
            raise _SpecError(f"schema {schema_name!r} is not defined in the spec")
        return [self._format_error(error) for error in validator.iter_errors(data)]

    @staticmethod
    def _format_error(error: Any) -> str:
        """Render one validation error as a short, field level message.

        jsonschema reports only "is not valid under any of the given schemas" for a
        failing oneOf/anyOf and keeps the field level reasons in ``error.context``,
        so descend into the deepest branch. A union of ``{"required": [field]}``
        branches is the JSON Schema idiom for "at least one of these keys" and is
        rendered as such rather than naming a single branch.
        """
        while error.context:
            alternatives: list[str] = []
            if error.validator in ("anyOf", "oneOf"):
                for branch in error.validator_value:
                    if not isinstance(branch, Mapping) or list(branch) != ["required"]:
                        alternatives = []
                        break
                    required = branch["required"]
                    if not isinstance(required, list) or len(required) != 1:
                        alternatives = []
                        break
                    alternatives.append(str(required[0]))
            if alternatives:
                return "has none of: " + ", ".join(alternatives)
            # At equal depth a missing field explains more than a mismatched one,
            # because oneOf also reports every rejected variant's type enum.
            error = max(
                error.context,
                key=lambda child: (len(child.absolute_path), child.validator == "required"),
            )

        path = ".".join(str(part) for part in error.absolute_path)
        return f"{path}: {error.message}" if path else error.message


@cache
def _load_spec(api_format: str) -> _Spec:
    """Load one bundled spec once per process; validation is otherwise 100x slower."""

    try:
        filename = _SPEC_FILES[api_format]
    except KeyError:
        raise ValueError(f"unsupported api_format {api_format!r}") from None
    resource = files("wt_sdk.etl.tools") / "schema" / filename
    with as_file(resource) as path:
        return _Spec(str(path), _SPEC_REQUIRED_SCHEMAS[api_format])


def _validate_conversation(items: Sequence[Mapping[str, Any]], api_format: str) -> list[dict[str, str]]:
    """Validate the concatenated conversation one item at a time.

    The record fields have already been decoded and normalized, so the
    validators below may index items directly.
    """
    spec = _load_spec(api_format)
    errors: list[dict[str, str]] = []
    if api_format == "chat":
        _validate_chat_conversation(items, spec, errors)
    else:
        _validate_response_conversation(items, spec, errors)
    return errors


def _make_error(path: str, message: str, source: str) -> dict[str, str]:
    return {"path": path, "message": message, "source": source}


def _add_schema_errors(
    spec: Any,
    item: Any,
    schema_name: str,
    path: str,
    errors: list[dict[str, str]],
) -> None:
    for message in spec.validate(item, schema_name):
        errors.append(_make_error(path, message, "llm-comply.schema"))


def _validate_chat_conversation(
    items: Sequence[Mapping[str, Any]],
    spec: Any,
    errors: list[dict[str, str]],
) -> None:
    known_calls: dict[str, str] = {}
    responded_calls: set[str] = set()
    pending_calls: dict[str, str] = {}
    final_index = len(items) - 1

    for index, item in enumerate(items):
        path = f"messages[{index}]"
        role = item.get("role")

        if isinstance(role, str) and role in _CHAT_ROLE_SCHEMAS:
            _add_schema_errors(spec, item, _CHAT_ROLE_SCHEMAS[role], path, errors)
        else:
            # Unknown roles fall through to the union, which rejects them.
            _add_schema_errors(spec, item, "ChatCompletionRequestMessage", path, errors)

        if index == 0 and role not in ("system", "developer", "user"):
            errors.append(
                _make_error(
                    f"{path}.role",
                    "conversation must start with a system, developer, or user message, "
                    f"got {role!r}",
                    "trajectory",
                )
            )

        if role == "tool":
            call_id = item.get("tool_call_id")
            if isinstance(call_id, str) and call_id.strip():
                if call_id not in known_calls:
                    errors.append(
                        _make_error(
                            f"{path}.tool_call_id",
                            "no preceding assistant tool call matches",
                            "trajectory",
                        )
                    )
                elif call_id in responded_calls:
                    errors.append(
                        _make_error(
                            f"{path}.tool_call_id",
                            f"duplicate response for tool call {call_id!r}",
                            "trajectory",
                        )
                    )
                else:
                    responded_calls.add(call_id)
                    pending_calls.pop(call_id, None)

        # A tool response must arrive before the conversation moves on. Calls
        # declared by the final response are intentionally exempt: the model is
        # allowed to end a trajectory by asking for a tool.
        if role != "tool" and pending_calls:
            for call_id, call_path in pending_calls.items():
                errors.append(
                    _make_error(
                        call_path,
                        f"tool call {call_id!r} has no matching tool response",
                        "trajectory",
                    )
                )
            pending_calls.clear()

        if role == "assistant" and isinstance(item.get("tool_calls"), list):
            for call_index, call in enumerate(item["tool_calls"]):
                call_path = f"{path}.tool_calls[{call_index}]"
                if not isinstance(call, Mapping):
                    continue
                call_id = call.get("id")
                if isinstance(call_id, str) and call_id.strip():
                    if call_id in known_calls:
                        errors.append(
                            _make_error(
                                f"{call_path}.id",
                                f"duplicate tool call ID {call_id!r}",
                                "trajectory",
                            )
                        )
                    else:
                        known_calls[call_id] = f"{call_path}.id"
                        if index != final_index:
                            pending_calls[call_id] = f"{call_path}.id"

    role = items[final_index].get("role")
    if role != "assistant":
        errors.append(
            _make_error(
                f"messages[{final_index}].role",
                f"final response must be an assistant message, got {role!r}",
                "trajectory",
            )
        )


def _response_schema_name(item: Mapping[str, Any], item_type: Any) -> str:
    """Return the `Item` variant this item claims to be, or the union."""
    if isinstance(item_type, str) and item_type in _RESPONSE_ITEM_SCHEMAS:
        return _RESPONSE_ITEM_SCHEMAS[item_type]
    if item_type == "message":
        # InputMessage and OutputMessage only differ by role.
        return "OutputMessage" if item.get("role") == "assistant" else "InputMessage"
    if (
        item_type in (None, "item_reference")
        and "id" in item
        and set(item).issubset({"type", "id"})
    ):
        return "ItemReferenceParam"
    # Unknown or absent type: the union rejects it with a schema error.
    return "Item"


def _validate_response_conversation(
    items: Sequence[Mapping[str, Any]],
    spec: Any,
    errors: list[dict[str, str]],
) -> None:
    known_calls: dict[str, str] = {}
    responded_calls: set[str] = set()
    pending_calls: dict[str, str] = {}
    final_index = len(items) - 1

    for index, item in enumerate(items):
        path = f"input[{index}]"
        item_type = item.get("type")
        schema_name = _response_schema_name(item, item_type)
        _add_schema_errors(spec, item, schema_name, path, errors)

        # Calls and their outputs may arrive in parallel batches, so pending
        # calls only expire when an unrelated item type starts a new turn.
        if item_type not in ("function_call", "function_call_output") and pending_calls:
            for call_id, call_path in pending_calls.items():
                errors.append(
                    _make_error(
                        call_path,
                        f"function call {call_id!r} has no matching output",
                        "trajectory",
                    )
                )
            pending_calls.clear()

        if item_type == "function_call":
            call_id = item.get("call_id")
            if isinstance(call_id, str) and call_id:
                if call_id in known_calls:
                    errors.append(
                        _make_error(
                            f"{path}.call_id",
                            f"duplicate function call ID {call_id!r}",
                            "trajectory",
                        )
                    )
                else:
                    known_calls[call_id] = f"{path}.call_id"
                    if index != final_index:
                        pending_calls[call_id] = f"{path}.call_id"

        if item_type == "function_call_output":
            call_id = item.get("call_id")
            if isinstance(call_id, str) and call_id:
                if call_id not in known_calls:
                    errors.append(
                        _make_error(
                            f"{path}.call_id",
                            "no preceding function_call matches",
                            "trajectory",
                        )
                    )
                elif call_id in responded_calls:
                    errors.append(
                        _make_error(
                            f"{path}.call_id",
                            f"duplicate output for function call {call_id!r}",
                            "trajectory",
                        )
                    )
                else:
                    responded_calls.add(call_id)
                    pending_calls.pop(call_id, None)

    for call_id, call_path in pending_calls.items():
        errors.append(
            _make_error(call_path, f"function call {call_id!r} has no matching output", "trajectory")
        )

    last = items[final_index]

    if last.get("type") == "message":
        role = last.get("role")
        if role != "assistant":
            errors.append(
                _make_error(
                    f"input[{final_index}].role",
                    f"final response must be an assistant message, got {role!r}",
                    "trajectory",
                )
            )
        if last.get("status") != "completed":
            errors.append(
                _make_error(
                    f"input[{final_index}].status",
                    "final assistant message must have completed status",
                    "trajectory",
                )
            )
        if last.get("phase") not in (None, "final_answer"):
            errors.append(
                _make_error(
                    f"input[{final_index}].phase",
                    "final assistant message phase must be 'final_answer' or null",
                    "trajectory",
                )
            )


__all__ = ["CheckTrajectoryStage"]
