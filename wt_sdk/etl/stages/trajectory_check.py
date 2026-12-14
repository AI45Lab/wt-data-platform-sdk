"""Validate the final conversation in a trajectory session."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from functools import lru_cache
from importlib.resources import as_file, files
from typing import Any

from ..exceptions import StageTransformError
from ..stage import ETLStage, Session, SessionPatch, StageContext

_SPEC_FILES = {
    "chat": "openai_chat.json",
    "response": "openresponses.json",
}
_CHAT_SCHEMAS = {
    "system": "ChatCompletionRequestSystemMessage",
    "developer": "ChatCompletionRequestDeveloperMessage",
    "user": "ChatCompletionRequestUserMessage",
    "assistant": "ChatCompletionRequestAssistantMessage",
    "tool": "ChatCompletionRequestToolMessage",
    "function": "ChatCompletionRequestFunctionMessage",
}
_RESPONSE_MESSAGE_SCHEMAS = {
    "user": "UserMessageItemParam",
    "system": "SystemMessageItemParam",
    "developer": "DeveloperMessageItemParam",
    "assistant": "AssistantMessageItemParam",
}
_RESPONSE_TYPE_SCHEMAS = {
    "reasoning": "ReasoningItemParam",
    "compaction": "CompactionSummaryItemParam",
    "item_reference": "ItemReferenceParam",
    "function_call": "FunctionCallItemParam",
    "function_call_output": "FunctionCallOutputItemParam",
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
            record
            for record in session
            if record.get("is_session_completed") is True
        ]
        if not completed_records:
            return {}

        record = completed_records[-1]
        record_id = record.get("id")
        job_id = record.get("job_id")
        try:
            messages = _decode_json(record.get("messages"), "messages", record_id)
            response = _decode_json(record.get("response"), "response", record_id)
            check_messages(messages, record_id)
            response_items = _response_items(response, record_id)
            api_format = "response" if "codex" in job_id.lower() else "chat"
            conversation = [*messages, *response_items]
            errors = _trajectory_errors(conversation, api_format)
            spec_version = _load_spec(api_format).spec_version
            if errors:
                details = _format_errors(errors, spec_version)
                context.warn(
                    f"trajectory {api_format} validation failed for record {record_id!r}: {details}",
                    warning_type="TrajectoryValidation",
                )
        except StageTransformError as exc:
            context.warn(str(exc), warning_type="TrajectoryValidation")
        except Exception as exc:
            context.warn(
                f"trajectory check unavailable for record {record_id!r}: "
                f"{type(exc).__name__}: {exc}",
                warning_type="TrajectoryCheckUnavailable",
            )
        return {}


def _decode_json(value: object, field: str, record_id: str) -> object:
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


def check_messages(messages: object, record_id: str):
    """Return messages items; a list keeps already-split provider output intact."""
    if (
        not isinstance(messages, list)
        or not messages
        or not all(isinstance(message, Mapping) for message in messages)
    ):
        raise StageTransformError(
            f"messages must be a non-empty JSON array of objects for record {record_id!r}",
            record_id=record_id,
        )


def _response_items(response: object, record_id: str) -> list[Any]:
    """Return response items; a list keeps already-split provider output intact."""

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


def _format_errors(errors: Sequence[Mapping[str, str]], spec_version: str) -> str:
    summary = (
        f"spec_version={spec_version}, error_count={len(errors)}, "
        f"truncated={str(len(errors) > _MAX_REPORTED_ERRORS).lower()}"
    )
    details = [
        f"path={error['path']}, source={error['source']}, "
        f"message={error['message'][:_MAX_ERROR_MESSAGE_CHARS]}"
        for error in errors[:_MAX_REPORTED_ERRORS]
    ]
    return " | ".join([summary, *details])


@lru_cache(maxsize=None)
def _load_spec(api_format: str) -> Any:
    """Load one bundled spec once per process; validation is otherwise 100x slower."""

    from llm_comply.schema import SpecLoader

    resource = files("llm_comply") / "specs" / _SPEC_FILES[api_format]
    with as_file(resource) as path:
        return SpecLoader(str(path))


def _trajectory_errors(items: Sequence[Any], api_format: str) -> list[dict[str, str]]:
    if api_format not in _SPEC_FILES:
        raise ValueError(f"unsupported api_format {api_format!r}")
    spec = _load_spec(api_format)
    errors: list[dict[str, str]] = []
    if api_format == "chat":
        _validate_chat(items, spec, errors)
    else:
        _validate_response(items, spec, errors)
    return errors


def _issue(path: str, message: str, source: str) -> dict[str, str]:
    return {"path": path, "message": message, "source": source}


def _add_schema_errors(
    spec: Any,
    item: Any,
    schema_name: str,
    path: str,
    errors: list[dict[str, str]],
) -> None:
    for message in spec.validate(item, schema_name):
        errors.append(_issue(path, message, "llm-comply.schema"))


def _validate_chat(
    items: list[Any],
    spec: Any,
    errors: list[dict[str, str]],
) -> None:
    from llm_comply.test_case import ValidatorContext
    from llm_comply.validators import chat_has_message, chat_has_tool_calls

    known_calls: dict[str, str] = {}
    responded_calls: set[str] = set()
    pending_calls: dict[str, str] = {}
    final_index = len(items) - 1
    ctx = ValidatorContext()

    for index, item in enumerate(items):
        path = f"messages[{index}]"
        role = item.get("role")

        schema_name = _CHAT_SCHEMAS.get(role)
        if schema_name is None:
            errors.append(
                _issue(f"{path}.role", f"unsupported message role {role!r}", "trajectory")
            )
        else:
            _add_schema_errors(spec, item, schema_name, path, errors)

        if role == "assistant":
            response = {"choices": [{"message": item}]}
            if "content" not in item:
                for message in chat_has_message(response, ctx):
                    errors.append(_issue(path, message, "llm-comply.semantic"))
            if isinstance(item.get("tool_calls"), list):
                for message in chat_has_tool_calls(response, ctx):
                    errors.append(_issue(path, message, "llm-comply.semantic"))

        if index == 0 and role not in ("system", "developer", "user"):
            errors.append(
                _issue(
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
                        _issue(
                            f"{path}.tool_call_id",
                            "no preceding assistant tool call matches",
                            "trajectory",
                        )
                    )
                elif call_id in responded_calls:
                    errors.append(
                        _issue(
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
                    _issue(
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
                            _issue(
                                f"{call_path}.id",
                                f"duplicate tool call ID {call_id!r}",
                                "trajectory",
                            )
                        )
                    else:
                        known_calls[call_id] = f"{call_path}.id"
                        if index != final_index:
                            pending_calls[call_id] = f"{call_path}.id"

    if isinstance(items[final_index], Mapping):
        role = items[final_index].get("role")
        if role != "assistant":
            errors.append(
                _issue(
                    f"messages[{final_index}].role",
                    f"final response must be an assistant message, got {role!r}",
                    "trajectory",
                )
            )


def _is_reasoning_text_content(value: object) -> bool:
    return (
        isinstance(value, list)
        and bool(value)
        and all(
            isinstance(part, Mapping) and part.get("type") == "reasoning_text"
            for part in value
        )
    )


def _validate_response(
    items: list[Any],
    spec: Any,
    errors: list[dict[str, str]],
) -> None:
    known_calls: dict[str, str] = {}
    responded_calls: set[str] = set()
    pending_calls: dict[str, str] = {}
    final_index = len(items) - 1

    for index, item in enumerate(items):
        path = f"input[{index}]"
        if not isinstance(item, Mapping):
            errors.append(_issue(path, "expected an input item object", "trajectory"))
            continue

        item_type = item.get("type")
        if item_type == "message":
            schema_name = _RESPONSE_MESSAGE_SCHEMAS.get(item.get("role"))
        elif item_type in _RESPONSE_TYPE_SCHEMAS:
            schema_name = _RESPONSE_TYPE_SCHEMAS[item_type]
        elif (
            item_type in (None, "item_reference")
            and "id" in item
            and set(item).issubset({"type", "id"})
        ):
            schema_name = "ItemReferenceParam"
        else:
            schema_name = None

        if schema_name is None:
            field = "role" if item_type == "message" else "type"
            value = item.get(field)
            errors.append(
                _issue(f"{path}.{field}", f"unsupported input item {field} {value!r}", "trajectory")
            )
        else:
            schema_item = item
            if item_type == "reasoning" and _is_reasoning_text_content(item.get("content")):
                for content_index, content_part in enumerate(item["content"]):
                    _add_schema_errors(
                        spec,
                        content_part,
                        "ReasoningTextContent",
                        f"{path}.content[{content_index}]",
                        errors,
                    )
                schema_item = {**item, "content": None}
            if (
                item_type == "message"
                and item.get("role") == "assistant"
                and "phase" in item
                and item["phase"] is None
            ):
                schema_item = {
                    key: value for key, value in schema_item.items() if key != "phase"
                }
            _add_schema_errors(spec, schema_item, schema_name, path, errors)

        # Calls and their outputs may arrive in parallel batches, so pending
        # calls only expire when an unrelated item type starts a new turn.
        if item_type not in ("function_call", "function_call_output") and pending_calls:
            for call_id, call_path in pending_calls.items():
                errors.append(
                    _issue(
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
                        _issue(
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
                        _issue(
                            f"{path}.call_id",
                            "no preceding function_call matches",
                            "trajectory",
                        )
                    )
                elif call_id in responded_calls:
                    errors.append(
                        _issue(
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
            _issue(call_path, f"function call {call_id!r} has no matching output", "trajectory")
        )

    last = items[final_index]
    if isinstance(last, Mapping) and last.get("type") == "message":
        role = last.get("role")
        if role != "assistant":
            errors.append(
                _issue(
                    f"input[{final_index}].role",
                    f"final response must be an assistant message, got {role!r}",
                    "trajectory",
                )
            )


__all__ = ["CheckTrajectoryStage"]
