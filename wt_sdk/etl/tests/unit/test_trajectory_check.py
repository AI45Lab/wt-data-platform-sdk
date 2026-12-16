"""Offline coverage for input/output trajectory validation."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from wt_sdk.etl import CheckTrajectoryStage, SessionKey, StageContext
from wt_sdk.etl.stages.trajectory_check import _Spec, _SpecError, _validate_conversation


def _context() -> StageContext:
    return StageContext(
        pipeline_name="trajectory_check_test",
        pipeline_version="1",
        session_key=SessionKey("job-1", "session-1"),
    )


def _chat_record(
    record_id: str = "row-1",
    *,
    job_id: str = "dataset#claudecode#model#task",
    messages: object = None,
    response: object = None,
) -> dict[str, object]:
    if messages is None:
        messages = [{"role": "user", "content": "question"}]
    if response is None:
        response = {"role": "assistant", "content": "answer"}
    return {
        "id": record_id,
        "job_id": job_id,
        "is_session_completed": True,
        "messages": messages if isinstance(messages, str) else json.dumps(messages),
        "response": response if isinstance(response, str) else json.dumps(response),
    }


def _response_input_message() -> dict[str, object]:
    return {
        "type": "message",
        "id": "msg-input-1",
        "role": "user",
        "content": [{"type": "input_text", "text": "question"}],
    }


def _response_output_message(**overrides: object) -> dict[str, object]:
    return {
        "id": "msg-output-1",
        "type": "message",
        "role": "assistant",
        "content": [
            {
                "type": "output_text",
                "text": "answer",
                "annotations": [],
                "logprobs": [],
            }
        ],
        "status": "completed",
        **overrides,
    }


def _response_record(
    *,
    messages: object = None,
    response: object = None,
) -> dict[str, object]:
    if messages is None:
        messages = [_response_input_message()]
    if response is None:
        response = [_response_output_message()]
    return _chat_record(
        job_id="dataset#CoDeX#model#task",
        messages=messages,
        response=response,
    )


def _reasoning_item(**overrides: object) -> dict[str, object]:
    return {
        "id": "rs-1",
        "type": "reasoning",
        "summary": [],
        "content": [{"type": "reasoning_text", "text": "Check the result."}],
        "encrypted_content": None,
        "status": "completed",
        **overrides,
    }


def _function_call(call_id: str = "call-1") -> dict[str, object]:
    return {
        "type": "function_call",
        "id": "fc-1",
        "call_id": call_id,
        "name": "lookup",
        "arguments": "{}",
    }


def _chat_assistant_with_tool_call(call_id: object = "call-1") -> dict[str, object]:
    return {
        "role": "assistant",
        "content": "",
        "tool_calls": [
            {
                "id": call_id,
                "type": "function",
                "function": {"name": "lookup", "arguments": "{}"},
            }
        ],
    }


def _validation_warning(record: dict[str, object], expected: str) -> str:
    context = _context()

    assert CheckTrajectoryStage().transform_session((record,), context) == {}
    assert len(context.emitted_warnings) == 1
    warning = context.emitted_warnings[0]
    assert warning.warning_type == "TrajectoryValidation"
    assert warning.job_id == "job-1"
    assert warning.session_id == "session-1"
    assert expected in warning.message
    return warning.message


def _assert_valid_session(*records: dict[str, object]) -> None:
    context = _context()

    assert CheckTrajectoryStage().transform_session(records, context) == {}
    assert context.emitted_warnings == ()


def test_valid_chat_conversation_returns_no_patch_or_warning():
    stage = CheckTrajectoryStage()

    assert stage.version == "2"
    assert stage.output_fields == ()
    _assert_valid_session(_chat_record())


def test_codex_job_uses_openai_response_validation():
    _assert_valid_session(_response_record())


def test_only_last_completed_session_record_is_checked():
    earlier = _chat_record("earlier", response={"role": "unsupported", "content": "bad"})
    last = _chat_record("last")
    incomplete = _chat_record("incomplete", response={"role": "unsupported", "content": "bad"})
    incomplete["is_session_completed"] = False

    _assert_valid_session(earlier, last, incomplete)


@pytest.mark.parametrize("completed", [False, None, 1])
def test_session_without_completed_records_is_skipped(completed: object):
    record = _chat_record(response={"role": "unsupported", "content": "bad"})
    record["is_session_completed"] = completed

    _assert_valid_session(record)


def test_invalid_last_record_warns_with_its_id_and_error_details():
    earlier = _chat_record("earlier")
    last = _chat_record("last", response={"role": "unsupported", "content": "bad"})
    context = _context()

    assert CheckTrajectoryStage().transform_session((earlier, last), context) == {}

    assert len(context.emitted_warnings) == 1
    message = context.emitted_warnings[0].message
    assert "record 'last'" in message
    assert "role:" in message
    assert "assistant" in message
    assert "path=output," in message


def test_chat_schema_errors_emit_warning():
    record = _chat_record(response={"role": "assistant", "content": 42})

    message = _validation_warning(record, "trajectory chat validation failed")

    assert "record 'row-1'" in message
    assert "path=output," in message


def test_response_history_function_call_without_output_warns():
    record = _response_record(messages=[_response_input_message(), _function_call()])

    message = _validation_warning(record, "has no matching output")

    assert "record 'row-1'" in message
    assert "trajectory response validation failed" in message
    assert "path=input[1].call_id," in message


def test_final_function_call_without_output_is_allowed():
    record = _response_record(response=[_function_call()])

    _assert_valid_session(record)


def test_extension_fields_do_not_fail_validation():
    record = _chat_record(
        response={
            "role": "assistant",
            "content": "answer",
            "reasoning_content": "extension field",
        }
    )

    _assert_valid_session(record)


def test_empty_session_returns_no_patch_or_warning():
    _assert_valid_session()


@pytest.mark.parametrize("field", ["messages", "response"])
def test_malformed_json_warns_with_record_id(field: str):
    record = _chat_record(**{field: "not-json"})

    message = _validation_warning(record, f"{field} contains malformed JSON")

    assert "record 'row-1'" in message


@pytest.mark.parametrize("field", ["messages", "response"])
@pytest.mark.parametrize("value", ["", "   ", None])
def test_blank_or_non_string_json_warns(field: str, value: object):
    record = _chat_record()
    record[field] = value

    _validation_warning(record, f"{field} must be a non-empty JSON string")


@pytest.mark.parametrize("messages", [[], ["not-an-object"], {}])
def test_invalid_messages_shape_warns(messages: object):
    record = _chat_record(messages=messages)

    _validation_warning(record, "messages must be a non-empty JSON array")


@pytest.mark.parametrize("response", [[], [{"role": "assistant", "content": "answer"}], 5, True])
def test_chat_response_must_be_an_object(response: object):
    record = _chat_record(response=response)

    _validation_warning(record, "response must be a JSON object")


@pytest.mark.parametrize("response", [{}, [], [1, 2], 5, True])
def test_response_output_must_be_a_nonempty_array(response: object):
    record = _response_record(response=response)

    _validation_warning(record, "response must be a non-empty JSON array of objects")


def test_chat_schema_errors_precede_business_errors():
    errors = _validate_conversation(
        [{"role": "user", "content": "question"}],
        {"role": "user", "content": 42},
        "chat",
    )

    assert [error["source"] for error in errors] == [
        "jsonschema",
        "jsonschema",
        "trajectory",
    ]
    assert errors[0]["path"] == "output"
    assert errors[1]["path"] == "output"
    assert errors[2]["path"] == "output.role"


def test_response_schema_errors_precede_business_errors():
    output = _response_output_message(content=42, status="in_progress")
    errors = _validate_conversation(
        [_response_input_message(), _function_call()],
        [output],
        "response",
    )

    assert errors[0]["source"] == "jsonschema"
    assert errors[0]["path"] == "output"
    assert [error["source"] for error in errors[1:]] == ["trajectory", "trajectory"]
    assert errors[1]["path"] == "input[1].call_id"
    assert errors[2]["path"] == "output[0].status"


def test_chat_output_uses_output_schema_instead_of_input_schema():
    errors = _validate_conversation(
        [{"role": "user", "content": "question"}, {"role": "assistant"}],
        {"role": "assistant"},
        "chat",
    )

    assert len(errors) == 1
    assert errors[0]["path"] == "output"
    assert errors[0]["source"] == "jsonschema"
    assert "'content' is a required property" in errors[0]["message"]


def test_response_input_message_is_rejected_by_output_schema():
    item = _response_input_message()

    errors = _validate_conversation([item], [item], "response")

    assert any(error["path"] == "output" for error in errors)
    assert any(error["path"] == "output[0].role" for error in errors)
    assert any(error["path"] == "output[0].status" for error in errors)


def test_response_overlapping_input_message_definitions_are_accepted():
    item = _response_input_message()

    assert _validate_conversation([item], [_response_output_message()], "response") == []


def test_response_easy_text_input_message_is_accepted():
    item = {"role": "user", "content": "question"}

    assert _validate_conversation([item], [_response_output_message()], "response") == []


def test_response_easy_assistant_history_is_accepted():
    item = {"role": "assistant", "content": "previous answer"}

    assert _validate_conversation([item], [_response_output_message()], "response") == []


def test_response_schema_uses_anyof_for_both_input_message_unions():
    path = Path(__file__).parents[2] / "tools" / "schema" / "response.json"
    document = json.loads(path.read_text(encoding="utf-8"))
    definitions = document["input"]["$defs"]

    regular = definitions["ResponseInput"]["items"]
    media = definitions["ResponseMediaInputItem"]["anyOf"][1]
    assert "anyOf" in regular and "oneOf" not in regular
    assert "anyOf" in media and "oneOf" not in media


def test_response_output_null_logprobs_is_rejected():
    output = _response_output_message()
    output["content"][0]["logprobs"] = None

    errors = _validate_conversation([_response_input_message()], [output], "response")

    assert len(errors) == 1
    assert errors[0]["path"] == "output"
    assert errors[0]["source"] == "jsonschema"
    assert "logprobs" in errors[0]["message"]


def test_response_output_null_reasoning_status_is_rejected():
    reasoning = _reasoning_item(status=None)

    errors = _validate_conversation(
        [_response_input_message()],
        [reasoning, _response_output_message()],
        "response",
    )

    assert len(errors) == 1
    assert errors[0]["path"] == "output"
    assert errors[0]["source"] == "jsonschema"


def test_response_history_reasoning_requires_id():
    reasoning = _reasoning_item()
    del reasoning["id"]

    errors = _validate_conversation(
        [_response_input_message(), reasoning],
        [_response_output_message()],
        "response",
    )

    assert len(errors) == 1
    assert errors[0]["path"] == "input"
    assert errors[0]["source"] == "jsonschema"


def test_response_history_output_message_requires_new_fields():
    item = _response_output_message()
    del item["id"]
    del item["status"]

    errors = _validate_conversation([item], [_response_output_message()], "response")

    assert len(errors) == 1
    assert errors[0]["path"] == "input"
    assert errors[0]["source"] == "jsonschema"


def test_response_custom_tool_output_is_accepted():
    item = {
        "id": "ctco-1",
        "type": "custom_tool_call_output",
        "call_id": "call-1",
        "output": "result",
        "status": "completed",
    }

    assert _validate_conversation([_response_input_message()], [item], "response") == []


def test_response_custom_tool_output_validation_does_not_recurse():
    item = {
        "type": "custom_tool_call_output",
        "call_id": "call-1",
        "output": "result",
        "status": "completed",
    }

    errors = _validate_conversation([_response_input_message()], [item], "response")

    assert len(errors) == 1
    assert errors[0]["path"] == "output"
    assert errors[0]["source"] == "jsonschema"


def test_chat_schema_error_names_the_failing_field():
    errors = _validate_conversation(
        [
            {"role": "user", "content": "question"},
            {"role": "tool", "content": "result", "tool_call_id": 123},
        ],
        {"role": "assistant", "content": "answer"},
        "chat",
    )

    assert len(errors) == 1
    assert errors[0]["path"] == "input"
    assert "tool_call_id: 123 is not of type 'string'" in errors[0]["message"]


def test_chat_schema_error_points_at_the_content_part():
    errors = _validate_conversation(
        [{"role": "user", "content": [{"type": "input_image", "image_url": "x"}]}],
        {"role": "assistant", "content": "answer"},
        "chat",
    )

    assert len(errors) == 1
    assert errors[0]["message"].startswith("0.content.0.")


def test_response_unknown_item_type_is_rejected_by_schema():
    errors = _validate_conversation(
        [{"type": "unsupported", "id": "item-1"}],
        [_response_output_message()],
        "response",
    )

    assert len(errors) == 1
    assert errors[0]["path"] == "input"
    assert errors[0]["source"] == "jsonschema"


@pytest.mark.parametrize(
    "item",
    [
        {"type": "item_reference", "id": "item-1"},
        {"id": "item-1"},
    ],
)
def test_response_item_reference_is_accepted(item: dict[str, object]):
    assert _validate_conversation([item], [_response_output_message()], "response") == []


@pytest.mark.parametrize("content", [None, "   "])
def test_chat_null_or_blank_assistant_content_is_accepted(content: object):
    record = _chat_record(response={"role": "assistant", "content": content})

    _assert_valid_session(record)


@pytest.mark.parametrize("call_id", ["", "   "])
def test_chat_blank_tool_call_id_is_allowed_by_new_schema(call_id: str):
    record = _chat_record(
        messages=[{"role": "user", "content": "question"}],
        response=_chat_assistant_with_tool_call(call_id),
    )

    _assert_valid_session(record)


def test_chat_empty_input_tool_calls_are_allowed_by_new_schema():
    message = _chat_assistant_with_tool_call()
    message["tool_calls"] = []
    record = _chat_record(
        messages=[{"role": "user", "content": "question"}, message],
    )

    _assert_valid_session(record)


@pytest.mark.parametrize("call_id", [None, 123])
def test_chat_non_string_tool_call_id_has_schema_error(call_id: object):
    errors = _validate_conversation(
        [{"role": "user", "content": "question"}, _chat_assistant_with_tool_call(call_id)],
        {"role": "assistant", "content": "answer"},
        "chat",
    )

    assert len(errors) == 1
    assert errors[0]["path"] == "input"
    assert "tool_calls.0.id" in errors[0]["message"]


@pytest.mark.parametrize(
    ("call", "expected"),
    [
        (
            {"id": "call-1", "type": "function", "function": {"name": "lookup"}},
            "tool_calls.0.function: 'arguments' is a required property",
        ),
        (
            {"id": "call-1", "type": "custom", "custom": {"input": "{}"}},
            "tool_calls.0.custom: 'name' is a required property",
        ),
        ({"id": "call-1", "type": "unsupported"}, "tool_calls.0"),
    ],
)
def test_chat_tool_call_shape_is_enforced_by_input_schema(call: dict, expected: str):
    message = _chat_assistant_with_tool_call()
    message["tool_calls"] = [call]
    errors = _validate_conversation(
        [
            {"role": "user", "content": "question"},
            message,
            {"role": "tool", "tool_call_id": "call-1", "content": "result"},
        ],
        {"role": "assistant", "content": "answer"},
        "chat",
    )

    assert len(errors) == 1
    assert errors[0]["path"] == "input"
    assert expected in errors[0]["message"]


def test_chat_assistant_tool_call_must_be_answered_immediately():
    record = _chat_record(
        messages=[
            {"role": "user", "content": "question"},
            _chat_assistant_with_tool_call(),
            {"role": "user", "content": "interrupt"},
            {"role": "tool", "tool_call_id": "call-1", "content": "result"},
        ]
    )

    _validation_warning(record, "has no matching tool response")


def test_chat_trailing_tool_call_in_final_response_is_allowed():
    record = _chat_record(
        messages=[
            {"role": "user", "content": "question"},
            _chat_assistant_with_tool_call(),
            {"role": "tool", "tool_call_id": "call-1", "content": "result"},
        ],
        response=_chat_assistant_with_tool_call("call-2"),
    )

    _assert_valid_session(record)


def test_chat_duplicate_tool_call_id_across_input_and_output_is_rejected():
    record = _chat_record(
        messages=[
            {"role": "user", "content": "question"},
            _chat_assistant_with_tool_call(),
            {"role": "tool", "tool_call_id": "call-1", "content": "result"},
        ],
        response=_chat_assistant_with_tool_call(),
    )

    message = _validation_warning(record, "duplicate tool call ID")

    assert "path=output.tool_calls[0].id," in message


def test_chat_tool_response_without_preceding_call_is_rejected():
    record = _chat_record(
        messages=[
            {"role": "user", "content": "question"},
            {"role": "tool", "tool_call_id": "call-1", "content": "result"},
        ]
    )

    _validation_warning(record, "no preceding assistant tool call matches")


@pytest.mark.parametrize("role", ["system", "developer", "user"])
def test_chat_conversation_accepts_valid_initial_role(role: str):
    record = _chat_record(messages=[{"role": role, "content": "instruction"}])

    _assert_valid_session(record)


def test_chat_conversation_rejects_invalid_initial_role():
    record = _chat_record(
        messages=[{"role": "assistant", "content": "answer"}],
        response={"role": "assistant", "content": "more"},
    )

    _validation_warning(record, "must start with")


@pytest.mark.parametrize("status", ["in_progress", "incomplete"])
def test_response_final_assistant_must_have_completed_status(status: str):
    errors = _validate_conversation(
        [_response_input_message()],
        [_response_output_message(status=status)],
        "response",
    )

    assert errors == [
        {
            "path": "output[0].status",
            "message": "final assistant message must have completed status",
            "source": "trajectory",
        }
    ]


def test_response_final_assistant_missing_status_has_schema_and_business_errors():
    output = _response_output_message()
    del output["status"]

    errors = _validate_conversation([_response_input_message()], [output], "response")

    assert [(error["source"], error["path"]) for error in errors] == [
        ("jsonschema", "output"),
        ("trajectory", "output[0].status"),
    ]


@pytest.mark.parametrize("phase", [None, "final_answer"])
def test_response_final_assistant_accepts_null_or_final_answer_phase(phase: object):
    output = _response_output_message(phase=phase)
    original = copy.deepcopy(output)

    assert _validate_conversation([_response_input_message()], [output], "response") == []
    assert output == original


def test_response_non_final_assistant_commentary_phase_is_accepted():
    commentary = _response_output_message(id="msg-commentary", phase="commentary")
    final = _response_output_message(phase="final_answer")

    assert _validate_conversation([_response_input_message()], [commentary, final], "response") == []


def test_response_final_assistant_commentary_phase_is_rejected():
    errors = _validate_conversation(
        [_response_input_message()],
        [_response_output_message(phase="commentary")],
        "response",
    )

    assert errors == [
        {
            "path": "output[0].phase",
            "message": "final assistant message phase must be 'final_answer' or null",
            "source": "trajectory",
        }
    ]


def test_response_assistant_invalid_phase_has_schema_and_business_errors():
    errors = _validate_conversation(
        [_response_input_message()],
        [_response_output_message(phase="invalid")],
        "response",
    )

    assert [(error["source"], error["path"]) for error in errors] == [
        ("jsonschema", "output"),
        ("trajectory", "output[0].phase"),
    ]


def test_response_reasoning_content_is_validated():
    reasoning = _reasoning_item()
    reasoning["content"][0].pop("text")

    errors = _validate_conversation(
        [reasoning],
        [_response_output_message()],
        "response",
    )

    assert len(errors) == 1
    assert errors[0]["path"] == "input"
    assert "'text' is a required property" in errors[0]["message"]


def test_response_reasoning_empty_content_is_accepted():
    reasoning = _reasoning_item(content=[])

    assert _validate_conversation([reasoning], [_response_output_message()], "response") == []


def test_response_reasoning_rejects_non_reasoning_content():
    reasoning = _reasoning_item(content=[{"type": "output_text", "text": "not reasoning"}])

    errors = _validate_conversation([reasoning], [_response_output_message()], "response")

    assert len(errors) == 1
    assert errors[0]["path"] == "input"


def test_response_function_output_without_preceding_call_is_rejected():
    item = {
        "id": "fco-1",
        "type": "function_call_output",
        "call_id": "call-1",
        "output": "result",
        "status": "completed",
    }

    errors = _validate_conversation([_response_input_message()], [item], "response")

    assert errors == [
        {
            "path": "output[0].call_id",
            "message": "no preceding function_call matches",
            "source": "trajectory",
        }
    ]


def test_error_details_are_bounded():
    messages = [{"role": "user", "content": "question"}] + [
        {"role": "unsupported", "content": "x" * 5_000} for _ in range(50)
    ]
    record = _chat_record(messages=messages)

    details = _validation_warning(record, "trajectory chat validation failed")

    assert details.count("path=") == 20
    assert "truncated=true" in details
    assert len(details) < 10_000


def test_error_details_include_summary():
    record = _chat_record(response={"role": "assistant", "content": 42})

    details = _validation_warning(record, "trajectory chat validation failed")

    assert "error_count=1" in details
    assert "truncated=false" in details


def test_validation_is_repeatable_and_does_not_mutate_input():
    record = _response_record()
    original = copy.deepcopy(record)
    stage = CheckTrajectoryStage()
    first_context = _context()
    second_context = _context()

    first = stage.transform_session((record,), first_context)
    second = stage.transform_session((record,), second_context)

    assert first == second == {}
    assert first_context.emitted_warnings == second_context.emitted_warnings == ()
    assert record == original


def test_unknown_api_format_is_rejected_before_spec_loading():
    with pytest.raises(ValueError, match="unsupported api_format 'unsupported'"):
        _validate_conversation([], [], "unsupported")


@pytest.mark.parametrize("document", [{}, {"input": {}}, {"input": {"type": "array"}}, []])
def test_spec_requires_input_and_output_objects(tmp_path, document: object):
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(_SpecError):
        _Spec(str(path))


def test_spec_rejects_invalid_schema_section(tmp_path):
    path = tmp_path / "spec.json"
    path.write_text(
        json.dumps({"input": {"type": "invalid"}, "output": {"type": "object"}}),
        encoding="utf-8",
    )

    with pytest.raises(_SpecError, match="section 'input' is invalid"):
        _Spec(str(path))


def test_spec_resolves_section_references_from_the_document_root(tmp_path):
    path = tmp_path / "spec.json"
    path.write_text(
        json.dumps(
            {
                "input": {
                    "type": "array",
                    "items": {"$ref": "#/input/$defs/Item"},
                    "$defs": {
                        "Mode": {"type": "string", "enum": ["strict"]},
                        "Item": {
                            "type": "object",
                            "properties": {
                                "mode": {"$ref": "#/input/$defs/Mode", "description": "mode"},
                            },
                        },
                    },
                },
                "output": {"type": "object"},
            }
        ),
        encoding="utf-8",
    )
    spec = _Spec(str(path))

    assert spec.validate([{"mode": "lenient"}], "input") == [
        "0.mode: 'lenient' is not one of ['strict']"
    ]


def test_spec_errors_emit_spec_invalid_warning(monkeypatch):
    def fail_validation(*args):
        raise _SpecError("schema spec is invalid")

    monkeypatch.setattr(
        "wt_sdk.etl.stages.trajectory_check._validate_conversation",
        fail_validation,
    )
    context = _context()

    assert CheckTrajectoryStage().transform_session((_chat_record(),), context) == {}

    assert len(context.emitted_warnings) == 1
    warning = context.emitted_warnings[0]
    assert warning.warning_type == "TrajectorySpecInvalid"
    assert "trajectory check unusable for record 'row-1'" in warning.message
    assert "schema spec is invalid" in warning.message


@pytest.mark.parametrize(
    "error",
    [
        ModuleNotFoundError("No module named 'jsonschema'", name="jsonschema"),
        OSError("schema file unavailable"),
        RuntimeError("validator failed"),
    ],
)
def test_execution_errors_emit_unavailable_warning(monkeypatch, error: Exception):
    def fail_validation(*args):
        raise error

    monkeypatch.setattr(
        "wt_sdk.etl.stages.trajectory_check._validate_conversation",
        fail_validation,
    )
    context = _context()

    assert CheckTrajectoryStage().transform_session((_chat_record(),), context) == {}

    assert len(context.emitted_warnings) == 1
    warning = context.emitted_warnings[0]
    assert warning.warning_type == "TrajectoryCheckUnavailable"
    assert "record 'row-1'" in warning.message
    assert type(error).__name__ in warning.message
    assert str(error) in warning.message
