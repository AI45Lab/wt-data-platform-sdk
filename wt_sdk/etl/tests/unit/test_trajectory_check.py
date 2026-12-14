"""Offline coverage for final-conversation trajectory validation."""

from __future__ import annotations

import copy
import json

import pytest

from wt_sdk.etl import CheckTrajectoryStage, SessionKey, StageContext
from wt_sdk.etl.stages.trajectory_check import _trajectory_errors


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
        },
    )


def _assistant_message_with_phase(phase: object) -> dict[str, object]:
    return {
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "answer"}],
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
    return _trajectory_errors(conversation, "chat")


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


def test_valid_chat_conversation_returns_no_patch():
    stage = CheckTrajectoryStage()

    assert stage.output_fields == ()
    assert stage.transform_session((_chat_record(),), _context()) == {}


def test_codex_job_uses_openai_response_validation():
    record = _response_record()

    assert CheckTrajectoryStage().transform_session((record,), _context()) == {}


def test_only_last_session_record_is_checked():
    earlier = _chat_record("earlier", response={"role": "unsupported", "content": "bad"})
    last = _chat_record("last")

    patches = CheckTrajectoryStage().transform_session((earlier, last), _context())

    assert patches == {}


def test_invalid_last_record_warns_with_its_id_and_error_details():
    earlier = _chat_record("earlier")
    last = _chat_record("last", response={"role": "unsupported", "content": "bad"})
    context = _context()

    assert CheckTrajectoryStage().transform_session((earlier, last), context) == {}

    assert len(context.emitted_warnings) == 1
    message = context.emitted_warnings[0].message
    assert "record 'last'" in message
    assert "unsupported message role" in message
    assert "path=messages[1].role" in message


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

    assert CheckTrajectoryStage().transform_session((record,), _context()) == {}


def test_extension_warnings_do_not_fail_validation():
    record = _chat_record(
        response={
            "role": "assistant",
            "content": "answer",
            "reasoning_content": "extension field",
        }
    )

    context = _context()
    assert CheckTrajectoryStage().transform_session((record,), context) == {}
    assert context.emitted_warnings == ()


def test_empty_session_returns_no_patch():
    assert CheckTrajectoryStage().transform_session((), _context()) == {}


@pytest.mark.parametrize("field", ["messages", "response"])
def test_malformed_json_warns_with_record_id(field: str):
    record = _chat_record(**{field: "not-json"})

    message = _validation_warning(record, f"{field} contains malformed JSON")

    assert "record 'row-1'" in message


@pytest.mark.parametrize("messages", [[], ["not-an-object"], {}])
def test_invalid_messages_shape_warns(messages: object):
    record = _chat_record(messages=messages)

    _validation_warning(record, "messages must be a non-empty JSON array")


@pytest.mark.parametrize("response", [[1, 2], 5, True, json.dumps("text")])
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

    assert CheckTrajectoryStage().transform_session((record,), _context()) == {}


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
    errors = _trajectory_errors([{"role": "assistant", "content": None}], "chat")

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
        {"type": "message", "role": "assistant", "content": 42},
    ]

    errors = _trajectory_errors(conversation, "response")

    assert errors[0]["source"] == "llm-comply.schema"
    assert errors[-1]["source"] == "trajectory"
    assert "has no matching output" in errors[-1]["message"]


def test_response_assistant_null_phase_is_accepted_without_mutation():
    item = _assistant_message_with_phase(None)
    original = copy.deepcopy(item)

    assert _trajectory_errors([item], "response") == []
    assert item == original


@pytest.mark.parametrize("phase", ["commentary", "final_answer"])
def test_response_assistant_valid_phase_is_preserved(phase):
    item = _assistant_message_with_phase(phase)

    assert _trajectory_errors([item], "response") == []


def test_response_assistant_invalid_phase_still_fails():
    item = _assistant_message_with_phase("invalid")

    errors = _trajectory_errors([item], "response")

    assert len(errors) == 1
    assert errors[0]["path"] == "input[0]"
    assert "phase" in errors[0]["message"]


def test_response_assistant_null_phase_does_not_skip_content_validation():
    item = _assistant_message_with_phase(None)
    item["content"] = 42

    errors = _trajectory_errors([item], "response")

    assert errors
    assert all("phase" not in error["message"] for error in errors)


def test_response_reasoning_text_content_is_accepted_without_mutation():
    item = _reasoning_item()
    original = copy.deepcopy(item)

    assert _trajectory_errors([item], "response") == []
    assert item == original


def test_response_reasoning_text_blocks_are_still_validated():
    item = _reasoning_item()
    item["content"][0].pop("text")

    errors = _trajectory_errors([item], "response")

    assert len(errors) == 1
    assert errors[0]["path"] == "input[0].content[0]"
    assert errors[0]["source"] == "llm-comply.schema"
    assert "text" in errors[0]["message"]


def test_response_reasoning_other_fields_are_still_validated():
    item = _reasoning_item()
    item["summary"] = "invalid"

    errors = _trajectory_errors([item], "response")

    assert len(errors) == 1
    assert errors[0]["path"] == "input[0]"
    assert "summary" in errors[0]["message"]


@pytest.mark.parametrize(
    "content",
    [
        [],
        [{"type": "output_text", "text": "not reasoning"}],
    ],
)
def test_response_reasoning_content_compatibility_is_narrow(content):
    item = _reasoning_item()
    item["content"] = content

    errors = _trajectory_errors([item], "response")

    assert errors
    assert errors[0]["path"] == "input[0]"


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
            {"role": "assistant", "content": None},
            id="null-assistant-content",
        ),
        pytest.param(
            _assistant_with_tool_call_id(None),
            id="null-tool-call-id-in-assistant",
        ),
        pytest.param(
            _assistant_with_tool_call_id(123),
            id="numeric-tool-call-id-in-assistant",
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
            _assistant_with_tool_call_id(""),
            id="empty-tool-call-id-in-assistant",
        ),
        pytest.param(
            _assistant_with_tool_call_id("   "),
            id="blank-tool-call-id-in-assistant",
        ),
    ],
)
def test_project_does_not_add_blank_id_validation(message: dict[str, object]):
    assert _chat_errors_for_message(message) == []


@pytest.mark.parametrize(
    "message",
    [
        pytest.param({"role": "assistant"}, id="missing-assistant-content"),
        pytest.param(
            {"role": "assistant", "content": "answer", "tool_calls": []},
            id="empty-tool-calls",
        ),
    ],
)
def test_llm_comply_semantic_validation_is_preserved(message: dict[str, object]):
    errors = _chat_errors_for_message(message)

    assert [(error["source"], error["path"]) for error in errors] == [
        ("llm-comply.semantic", "messages[1]")
    ]


def test_blank_assistant_content_is_not_checked_by_project():
    record = _chat_record(response={"role": "assistant", "content": "   "})

    assert CheckTrajectoryStage().transform_session((record,), _context()) == {}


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

    assert CheckTrajectoryStage().transform_session((record,), _context()) == {}


def test_conversation_must_start_with_user_or_system_message():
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


def test_error_details_include_spec_version():
    record = _chat_record(response={"role": "assistant", "content": 42})

    details = _validation_warning(record, "trajectory chat validation failed")

    assert "spec_version=" in details
    assert '"spec_version"' not in details


def test_validation_is_repeatable_and_does_not_mutate_input():
    record = _response_record()
    original = copy.deepcopy(record)
    stage = CheckTrajectoryStage()

    first = stage.transform_session((record,), _context())
    second = stage.transform_session((record,), _context())

    assert first == second == {}
    assert record == original


def test_unknown_api_format_is_rejected_before_spec_loading():
    with pytest.raises(ValueError, match="unsupported api_format 'unsupported'"):
        _trajectory_errors([], "unsupported")


@pytest.mark.parametrize(
    "error",
    [
        ModuleNotFoundError("No module named 'llm_comply'", name="llm_comply"),
        OSError("schema file unavailable"),
        RuntimeError("validator failed"),
    ],
)
def test_execution_errors_emit_unavailable_warning(monkeypatch, error):
    def fail_validation(*args):
        raise error

    monkeypatch.setattr(
        "wt_sdk.etl.stages.trajectory_check._trajectory_errors",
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


def test_spec_version_load_error_emits_unavailable_warning(monkeypatch):
    monkeypatch.setattr(
        "wt_sdk.etl.stages.trajectory_check._trajectory_errors",
        lambda *args: [],
    )

    def fail_load_spec(api_format):
        raise OSError(f"schema unavailable for {api_format}")

    monkeypatch.setattr(
        "wt_sdk.etl.stages.trajectory_check._load_spec",
        fail_load_spec,
    )
    context = _context()

    assert CheckTrajectoryStage().transform_session((_chat_record(),), context) == {}

    assert len(context.emitted_warnings) == 1
    warning = context.emitted_warnings[0]
    assert warning.warning_type == "TrajectoryCheckUnavailable"
    assert "OSError" in warning.message
    assert "schema unavailable for chat" in warning.message
