"""Validate the input messages and final output in a trajectory session.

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
    "chat": "chat.json",
    "response": "response.json",
}
# Bounded diagnostics keep one pathological record from producing a megabyte
# long StageTransformError message in logs and failure records.
_MAX_REPORTED_ERRORS = 20
_MAX_ERROR_MESSAGE_CHARS = 200


class CheckTrajectoryStage(ETLStage):
    """Check the last record and report issues without blocking downstream stages."""

    name = "check_trajectory"
    version = "2"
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
            api_format = "response" if "codex" in job_id.lower() else "chat"
            _require_response(response, api_format, record_id)
            errors = _validate_conversation(messages, response, api_format)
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


def _require_response(response: object, api_format: str, record_id: str) -> None:
    if api_format == "chat":
        valid = isinstance(response, Mapping)
        expected = "a JSON object"
    else:
        valid = (
            isinstance(response, list)
            and response
            and all(isinstance(item, Mapping) for item in response)
        )
        expected = "a non-empty JSON array of objects"
    if not valid:
        raise StageTransformError(
            f"response must be {expected} for record {record_id!r}",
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
    """Validate complete input and output values against one bundled spec."""

    def __init__(self, path: str) -> None:
        with open(path, encoding="utf-8") as file:
            document = json.load(file)

        if not isinstance(document, Mapping):
            raise _SpecError(f"schema spec {path!r} must be an object")

        self._validators: dict[str, Any] = {}
        for section in ("input", "output"):
            schema = document.get(section)
            if not isinstance(schema, Mapping) or not schema:
                raise _SpecError(f"schema spec {path!r} has no {section!r} object")
            try:
                Draft202012Validator.check_schema(schema)
            except SchemaError as exc:
                raise _SpecError(
                    f"schema spec {path!r} section {section!r} is invalid: {exc.message}"
                ) from exc
            self._validators[section] = Draft202012Validator(
                {**document, "$ref": f"#/{section}"}
            )

    def validate(self, data: Any, section: str) -> list[str]:
        validator = self._validators.get(section)
        if validator is None:
            raise _SpecError(f"schema section {section!r} is not defined in the spec")
        return [self._format_error(error) for error in validator.iter_errors(data)]

    @staticmethod
    def _format_error(error: Any) -> str:
        """Render one validation error as a short, field level message.

        jsonschema reports only "is not valid under any of the given schemas" for a
        failing oneOf/anyOf and keeps the field level reasons in ``error.context``,
        so descend through the most relevant branches. A union of
        ``{"required": [field]}`` branches is the JSON Schema idiom for "at least
        one of these keys" and is rendered as such rather than naming a single branch.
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
            union_path = tuple(error.absolute_path)
            error = min(
                error.context,
                key=lambda child: _Spec._error_branch_relevance(child, union_path),
            )

        path = ".".join(str(part) for part in error.absolute_path)
        return f"{path}: {error.message}" if path else error.message

    @staticmethod
    def _error_branch_relevance(
        error: Any, union_path: tuple[Any, ...]
    ) -> tuple[int, int, int]:
        """Rank the best error in a branch by shape, discriminator, and specificity."""
        while error.context:
            nested_path = tuple(error.absolute_path)
            error = min(
                error.context,
                key=lambda child: _Spec._error_branch_relevance(child, nested_path),
            )

        path = tuple(error.absolute_path)
        container_mismatch = int(error.validator == "type" and path == union_path)
        discriminator_error = int(
            bool(path)
            and path[-1] in ("type", "role")
            and error.validator in ("const", "enum", "type")
        )
        if (
            error.validator == "required"
            and isinstance(error.instance, Mapping)
            and {"type", "role"}.intersection(
                set(error.validator_value).difference(error.instance)
            )
        ):
            discriminator_error = 1
        return container_mismatch, discriminator_error, -len(path)


@cache
def _load_spec(api_format: str) -> _Spec:
    """Load one bundled spec once per process; validation is otherwise 100x slower."""

    try:
        filename = _SPEC_FILES[api_format]
    except KeyError:
        raise ValueError(f"unsupported api_format {api_format!r}") from None
    resource = files("wt_sdk.etl.tools") / "schema" / filename
    with as_file(resource) as path:
        return _Spec(str(path))


def _validate_conversation(
    messages: Sequence[Mapping[str, Any]],
    response: Any,
    api_format: str,
) -> list[dict[str, str]]:
    """Validate input and output separately, then check their shared trajectory rules."""
    spec = _load_spec(api_format)
    errors: list[dict[str, str]] = []
    _add_schema_errors(spec, messages, "input", errors)
    _add_schema_errors(spec, response, "output", errors)
    if api_format == "chat":
        _validate_chat_conversation(messages, response, errors)
    else:
        _validate_response_conversation(messages, response, errors)
    return errors


def _make_error(path: str, message: str, source: str) -> dict[str, str]:
    return {"path": path, "message": message, "source": source}


def _add_schema_errors(
    spec: _Spec,
    data: Any,
    section: str,
    errors: list[dict[str, str]],
) -> None:
    for message in spec.validate(data, section):
        errors.append(_make_error(section, message, "jsonschema"))


def _validate_chat_conversation(
    messages: Sequence[Mapping[str, Any]],
    response: Mapping[str, Any],
    errors: list[dict[str, str]],
) -> None:
    known_calls: dict[str, str] = {}
    responded_calls: set[str] = set()
    pending_calls: dict[str, str] = {}

    for section, items in (("input", messages), ("output", (response,))):
        for index, item in enumerate(items):
            path = f"input[{index}]" if section == "input" else "output"
            is_final = section == "output"
            role = item.get("role")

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
                            if not is_final:
                                pending_calls[call_id] = f"{call_path}.id"



def _validate_response_conversation(
    messages: Sequence[Mapping[str, Any]],
    response: Sequence[Mapping[str, Any]],
    errors: list[dict[str, str]],
) -> None:
    known_calls: dict[str, str] = {}
    responded_calls: set[str] = set()
    pending_calls: dict[str, str] = {}
    final_index = len(response) - 1

    for section, items in (("input", messages), ("output", response)):
        for index, item in enumerate(items):
            path = f"{section}[{index}]"
            is_final = section == "output" and index == final_index
            item_type = item.get("type")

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
                        if not is_final:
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


__all__ = ["CheckTrajectoryStage"]
