"""Offline coverage for final-conversation trajectory validation."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from wt_sdk.etl import CheckTrajectoryStage, SessionKey, StageContext
from wt_sdk.etl.exceptions import StageTransformError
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


def _response_record() -> dict[str, object]:
    return _chat_record(
        job_id="dataset#CoDeX#model#task",
        messages=[
            {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "question"}],
            }
        ],
        response={
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "answer"}],
            "status": "completed",
        },
    )


def _assistant_message_with_phase(phase: object) -> dict[str, object]:
    return {
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "answer"}],
        "status": "completed",
        "phase": phase,
    }


def _reasoning_item() -> dict[str, object]:
    return {
        "type": "reasoning",
        "summary": [],
        "content": [
            {
                "type": "reasoning_text",
                "text": "Now verify GET /files/<id> serves Content-Type same value.",
            }
        ],
        "encrypted_content": None,
        "internal_chat_message_metadata_passthrough": {
            "turn_id": "01a25bb9-769c-7c12-9814-2bf39d488c18",
        },
    }


def _assistant_with_tool_call_id(call_id: object) -> dict[str, object]:
    return {
        "role": "assistant",
        "content": "answer",
        "tool_calls": [
            {
                "id": call_id,
                "type": "function",
                "function": {"name": "lookup", "arguments": "{}"},
            }
        ],
    }


def _chat_errors_for_message(message: dict[str, object]) -> list[dict[str, str]]:
    conversation = [{"role": "user", "content": "question"}, message]
    if message["role"] == "tool":
        conversation.append({"role": "assistant", "content": "answer"})
    return _validate_conversation(conversation, "chat")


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
    assert "role: 'unsupported' is not one of" in message
    assert "path=messages[1]," in message


def test_chat_schema_errors_emit_warning():
    record = _chat_record(response={"role": "assistant", "content": 42})

    message = _validation_warning(record, "trajectory chat validation failed")

    assert "record 'row-1'" in message


def test_response_history_function_call_without_output_warns():
    record = _chat_record(
        job_id="dataset#CoDeX#model#task",
        messages=[
            {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "question"}],
            },
            {
                "type": "function_call",
                "id": "fc-1",
                "call_id": "call-1",
                "name": "lookup",
                "arguments": "{}",
            },
        ],
        response={
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "answer"}],
        },
    )

    message = _validation_warning(record, "has no matching output")

    assert "record 'row-1'" in message
    assert "trajectory response validation failed" in message


def test_final_function_call_without_output_is_allowed():
    record = _response_record()
    record["response"] = json.dumps(
        {
            "type": "function_call",
            "id": "fc-1",
            "call_id": "call-1",
            "name": "lookup",
            "arguments": "{}",
        }
    )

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


@pytest.mark.parametrize("response", [[], [1, 2], 5, True, json.dumps("text")])
def test_invalid_response_shape_warns(response: object):
    record = _chat_record(response=response)

    message = _validation_warning(record, "response must be a JSON object")

    assert "record 'row-1'" in message


def test_response_may_be_a_json_array():
    record = _chat_record(
        response=[
            {"role": "assistant", "content": "answer"},
            {"role": "assistant", "content": "more"},
        ]
    )

    _assert_valid_session(record)


def test_response_array_must_end_with_assistant_message():
    record = _chat_record(
        response=[
            {"role": "assistant", "content": "answer"},
            {"role": "user", "content": "not an answer"},
        ]
    )

    _validation_warning(record, "final response must be an assistant message")


def test_final_chat_response_must_be_assistant_message():
    record = _chat_record(response={"role": "user", "content": "not an answer"})

    _validation_warning(record, "final response must be an assistant message")


def test_chat_schema_errors_precede_business_errors():
    errors = _validate_conversation([{"role": "assistant", "content": 42}], "chat")

    assert [error["source"] for error in errors] == ["llm-comply.schema", "trajectory"]


def test_response_schema_errors_precede_business_errors():
    conversation = [
        {
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "question"}],
        },
        {
            "type": "function_call",
            "call_id": "call-1",
            "name": "lookup",
            "arguments": "{}",
        },
        {"type": "message", "role": "assistant", "content": 42, "status": "completed"},
    ]

    errors = _validate_conversation(conversation, "response")

    assert errors[0]["source"] == "llm-comply.schema"
    assert errors[-1]["source"] == "trajectory"
    assert "has no matching output" in errors[-1]["message"]


def test_response_final_message_must_be_assistant():
    item = {
        "type": "message",
        "role": "user",
        "content": [{"type": "input_text", "text": "not an answer"}],
        "status": "completed",
    }

    errors = _validate_conversation([item], "response")

    assert errors == [
        {
            "path": "input[0].role",
            "message": "final response must be an assistant message, got 'user'",
            "source": "trajectory",
        }
    ]


@pytest.mark.parametrize(
    "status",
    [pytest.param(None, id="missing"), "in_progress", "incomplete"],
)
def test_response_final_assistant_must_have_completed_status(status: object):
    item = _assistant_message_with_phase(None)
    if status is None:
        del item["status"]
    else:
        item["status"] = status

    errors = _validate_conversation([item], "response")

    assert errors == [
        {
            "path": "input[0].status",
            "message": "final assistant message must have completed status",
            "source": "trajectory",
        }
    ]


def test_response_assistant_null_phase_is_accepted_without_mutation():
    item = _assistant_message_with_phase(None)
    original = copy.deepcopy(item)

    assert _validate_conversation([item], "response") == []
    assert item == original


def test_response_final_assistant_final_answer_phase_is_accepted():
    item = _assistant_message_with_phase("final_answer")

    assert _validate_conversation([item], "response") == []


def test_response_non_final_assistant_commentary_phase_is_accepted():
    conversation = [
        _assistant_message_with_phase("commentary"),
        _assistant_message_with_phase("final_answer"),
    ]

    assert _validate_conversation(conversation, "response") == []


def test_response_final_assistant_commentary_phase_is_rejected():
    item = _assistant_message_with_phase("commentary")

    errors = _validate_conversation([item], "response")

    assert errors == [
        {
            "path": "input[0].phase",
            "message": "final assistant message phase must be 'final_answer' or null",
            "source": "trajectory",
        }
    ]


def test_response_assistant_invalid_phase_has_schema_and_business_errors():
    item = _assistant_message_with_phase("invalid")

    errors = _validate_conversation([item], "response")

    assert [(error["source"], error["path"]) for error in errors] == [
        ("llm-comply.schema", "input[0]"),
        ("trajectory", "input[0].phase"),
    ]
    assert "phase: 'invalid' is not one of" in errors[0]["message"]
    assert "must be 'final_answer' or null" in errors[1]["message"]


def test_response_assistant_null_phase_does_not_skip_content_validation():
    item = _assistant_message_with_phase(None)
    item["content"] = 42

    errors = _validate_conversation([item], "response")

    assert [(error["source"], error["path"]) for error in errors] == [
        ("llm-comply.schema", "input[0]")
    ]


def test_response_reasoning_text_content_is_accepted_without_mutation():
    item = _reasoning_item()
    original = copy.deepcopy(item)

    assert _validate_conversation([item], "response") == []
    assert item == original


def test_response_reasoning_text_blocks_are_still_validated():
    item = _reasoning_item()
    item["content"][0].pop("text")

    errors = _validate_conversation([item], "response")

    assert len(errors) == 1
    assert errors[0]["path"] == "input[0]"
    assert errors[0]["source"] == "llm-comply.schema"
    assert errors[0]["message"].startswith("content.0: ")
    assert "'text' is a required property" in errors[0]["message"]


def test_response_reasoning_other_fields_are_still_validated():
    item = _reasoning_item()
    item["summary"] = "invalid"

    errors = _validate_conversation([item], "response")

    assert len(errors) == 1
    assert errors[0]["path"] == "input[0]"
    assert "summary" in errors[0]["message"]


def test_response_reasoning_empty_content_is_accepted():
    item = _reasoning_item()
    item["content"] = []

    assert _validate_conversation([item], "response") == []


def test_response_reasoning_rejects_non_reasoning_content():
    item = _reasoning_item()
    item["content"] = [{"type": "output_text", "text": "not reasoning"}]

    errors = _validate_conversation([item], "response")

    assert errors
    assert errors[0]["path"] == "input[0]"


def test_response_null_reasoning_status_and_logprobs_are_accepted():
    reasoning = {**_reasoning_item(), "id": "rs-1", "status": None}
    message = _assistant_message_with_phase(None)
    message["id"] = "msg-1"
    message["content"][0].update({"annotations": [], "logprobs": None})
    original = copy.deepcopy([reasoning, message])

    assert _validate_conversation([reasoning, message], "response") == []
    assert [reasoning, message] == original


def test_response_relaxed_fields_validate_present_values():
    reasoning = {**_reasoning_item(), "status": "invalid"}
    message = _assistant_message_with_phase(None)
    message["content"][0]["logprobs"] = 42

    errors = _validate_conversation([reasoning, message], "response")

    assert [error["path"] for error in errors] == ["input[0]", "input[1]"]
    assert all(error["source"] == "llm-comply.schema" for error in errors)


@pytest.mark.parametrize(
    "item",
    [
        {"type": "item_reference", "id": "item-1"},
        {"id": "item-1"},
    ],
)
def test_response_item_reference_is_accepted(item):
    assert _validate_conversation([item], "response") == []


@pytest.mark.parametrize(
    "message",
    [
        pytest.param(
            {"role": "tool", "content": "result"},
            id="missing-tool-call-id",
        ),
        pytest.param(
            {"role": "tool", "content": "result", "tool_call_id": None},
            id="null-tool-call-id",
        ),
        pytest.param(
            {"role": "tool", "content": "result", "tool_call_id": 123},
            id="numeric-tool-call-id",
        ),
        pytest.param(
            {"role": "assistant", "content": "answer", "tool_calls": "invalid"},
            id="invalid-tool-calls-type",
        ),
    ],
)
def test_schema_validation_errors_are_not_duplicated(message: dict[str, object]):
    errors = _chat_errors_for_message(message)

    assert [(error["source"], error["path"]) for error in errors] == [
        ("llm-comply.schema", "messages[1]")
    ]


def test_null_assistant_content_is_accepted():
    assert _chat_errors_for_message({"role": "assistant", "content": None}) == []


@pytest.mark.parametrize(
    "message",
    [
        pytest.param(_assistant_with_tool_call_id(None), id="null"),
        pytest.param(_assistant_with_tool_call_id(123), id="numeric"),
    ],
)
def test_assistant_tool_call_id_has_schema_error(message):
    errors = _chat_errors_for_message(message)

    assert [(error["source"], error["path"]) for error in errors] == [
        ("llm-comply.schema", "messages[1]")
    ]


@pytest.mark.parametrize(
    "message",
    [
        pytest.param(
            {"role": "tool", "content": "result", "tool_call_id": ""},
            id="empty-tool-call-id",
        ),
        pytest.param(
            {"role": "tool", "content": "result", "tool_call_id": "   "},
            id="blank-tool-call-id",
        ),
        pytest.param(
            _assistant_with_tool_call_id("   "),
            id="blank-tool-call-id-in-assistant",
        ),
    ],
)
def test_project_does_not_add_blank_id_validation(message: dict[str, object]):
    assert _chat_errors_for_message(message) == []


def test_empty_assistant_tool_call_id_has_schema_error():
    errors = _chat_errors_for_message(_assistant_with_tool_call_id(""))

    assert [(error["source"], error["path"]) for error in errors] == [
        ("llm-comply.schema", "messages[1]")
    ]
    assert errors[0]["message"].startswith("tool_calls.0.id: ")


@pytest.mark.parametrize(
    ("message", "expected_prefix"),
    [
        pytest.param(
            {"role": "assistant"},
            # Rendered by _format_error, so the wording is ours to pin.
            "has none of: content, tool_calls, function_call, refusal, "
            "reasoning_content, reasoning, audio",
            id="missing-assistant-content",
        ),
        pytest.param(
            {"role": "assistant", "content": "answer", "tool_calls": []},
            # Only the path is ours; jsonschema words the minItems message.
            "tool_calls: ",
            id="empty-tool-calls",
        ),
    ],
)
def test_assistant_payload_rule_is_enforced_by_schema(
    message: dict[str, object], expected_prefix: str
):
    errors = _chat_errors_for_message(message)

    assert [(error["source"], error["path"]) for error in errors] == [
        ("llm-comply.schema", "messages[1]")
    ]
    assert errors[0]["message"].startswith(expected_prefix)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        (
            "tool_calls",
            [
                {
                    "id": "call-1",
                    "type": "function",
                    "function": {"name": "lookup", "arguments": "{}"},
                }
            ],
        ),
        ("function_call", {"name": "lookup", "arguments": "{}"}),
        ("refusal", "cannot answer"),
        ("reasoning_content", "thinking"),
        ("reasoning", "thinking"),
        ("audio", {"id": "audio-1"}),
    ],
)
def test_assistant_payload_fields_satisfy_missing_content(field, value):
    assert _chat_errors_for_message({"role": "assistant", field: value}) == []


def test_custom_tool_call_is_accepted():
    message = {
        "role": "assistant",
        "content": "answer",
        "tool_calls": [
            {
                "id": "call-1",
                "type": "custom",
                "custom": {"name": "lookup", "input": "{}"},
            }
        ],
    }

    assert _chat_errors_for_message(message) == []


@pytest.mark.parametrize(
    ("call", "expected"),
    [
        (
            {"id": "call-1", "type": "function", "function": {"name": "lookup"}},
            "tool_calls.0.function: ",
        ),
        (
            {"id": "call-1", "type": "custom", "custom": {"input": "{}"}},
            "tool_calls.0.custom: ",
        ),
        (
            {"id": "call-1", "type": "unsupported"},
            "tool_calls.0.type: ",
        ),
    ],
)
def test_tool_call_shape_is_enforced_by_schema(call, expected):
    message = {"role": "assistant", "content": "answer", "tool_calls": [call]}

    errors = _chat_errors_for_message(message)

    assert len(errors) == 1
    assert errors[0]["source"] == "llm-comply.schema"
    assert errors[0]["message"].startswith(expected)


def test_blank_assistant_content_is_not_checked_by_project():
    record = _chat_record(response={"role": "assistant", "content": "   "})

    _assert_valid_session(record)


def test_assistant_tool_call_must_be_answered_immediately():
    record = _chat_record(
        messages=[
            {"role": "user", "content": "question"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call-1",
                        "type": "function",
                        "function": {"name": "lookup", "arguments": "{}"},
                    }
                ],
            },
            {"role": "user", "content": "interrupt"},
            {"role": "tool", "tool_call_id": "call-1", "content": "result"},
        ]
    )

    _validation_warning(record, "has no matching tool response")


def test_trailing_tool_call_in_final_response_is_allowed():
    record = _chat_record(
        messages=[
            {"role": "user", "content": "question"},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call-1",
                        "type": "function",
                        "function": {"name": "lookup", "arguments": "{}"},
                    }
                ],
            },
            {"role": "tool", "tool_call_id": "call-1", "content": "result"},
        ],
        response={
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": "call-2",
                    "type": "function",
                    "function": {"name": "lookup", "arguments": "{}"},
                }
            ],
        },
    )

    _assert_valid_session(record)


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
        _validate_conversation([], "unsupported")


def test_chat_schema_error_names_the_failing_field():
    errors = _chat_errors_for_message({"role": "tool", "content": "result", "tool_call_id": 123})

    assert [(error["source"], error["path"]) for error in errors] == [
        ("llm-comply.schema", "messages[1]")
    ]
    assert "tool_call_id: 123 is not of type 'string'" in errors[0]["message"]


def test_chat_schema_error_points_at_the_content_part():
    conversation = [
        {"role": "user", "content": [{"type": "input_image", "image_url": "x"}]},
        {"role": "assistant", "content": "answer"},
    ]

    errors = _validate_conversation(conversation, "chat")

    assert len(errors) == 1
    assert errors[0]["message"].startswith("content.0.type: ")


def test_response_unknown_item_type_is_rejected_by_schema():
    errors = _validate_conversation([{"type": "unsupported", "id": "item-1"}], "response")

    assert [(error["source"], error["path"]) for error in errors] == [
        ("llm-comply.schema", "input[0]")
    ]
    assert "is not one of" in errors[0]["message"]


def test_spec_rejects_missing_required_definitions():
    path = Path(__file__).parents[2] / "tools" / "schema" / "openai_chat.json"

    with pytest.raises(StageTransformError, match="missing ChatCompletionRequestNope"):
        _Spec(str(path), {"ChatCompletionRequestNope"})


@pytest.mark.parametrize("document", [{}, {"schemas": {}}, []])
def test_spec_requires_a_nonempty_schemas_object(tmp_path, document: object):
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(_SpecError, match="has no 'schemas' object"):
        _Spec(str(path), set())


def test_spec_rejects_invalid_schema_definitions(tmp_path):
    path = tmp_path / "spec.json"
    path.write_text(
        json.dumps({"schemas": {"Item": {"type": "invalid"}}}),
        encoding="utf-8",
    )

    with pytest.raises(_SpecError, match="definition 'Item' is invalid"):
        _Spec(str(path), {"Item"})


def test_spec_keeps_keywords_next_to_a_reference(tmp_path):
    path = tmp_path / "spec.json"
    path.write_text(
        json.dumps(
            {
                "schemas": {
                    "Mode": {"type": "string", "enum": ["strict"]},
                    "Item": {
                        "type": "object",
                        "properties": {
                            "mode": {"$ref": "#/schemas/Mode", "description": "mode"},
                        },
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    spec = _Spec(str(path), {"Item"})

    assert spec.validate({"mode": "lenient"}, "Item") == [
        "mode: 'lenient' is not one of ['strict']"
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
def test_execution_errors_emit_unavailable_warning(monkeypatch, error):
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
