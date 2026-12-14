import importlib.util
import json
from pathlib import Path

import pytest

SCRIPT_PATH = (
    Path(__file__).parents[2] / "examples" / "llm_comply_check" / "check_trajectory.py"
)
SPEC = importlib.util.spec_from_file_location("check_trajectory_script", SCRIPT_PATH)
check_trajectory = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check_trajectory)


def make_chat_conversation():
    return [
        {"role": "user", "content": "Read a file"},
        {
            "role": "assistant",
            "content": "",
            "reasoning_content": "thinking",
            "encrypted_content": "encrypted",
            "tool_calls": [
                {
                    "id": "call-1",
                    "type": "function",
                    "function": {"name": "Read", "arguments": '{"path":"a.txt"}'},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "call-1", "content": "contents"},
        {"role": "assistant", "content": "Done"},
    ]


def make_response_conversation():
    return [
        {"type": "message", "role": "user", "content": "What is the weather?"},
        {
            "type": "function_call",
            "call_id": "call-1",
            "name": "get_weather",
            "arguments": '{"city":"Tokyo"}',
        },
        {"type": "function_call_output", "call_id": "call-1", "output": "Sunny"},
    ]


def make_anthropic_conversation():
    return [
        {"role": "user", "content": "What is the weather?"},
        {
            "role": "assistant",
            "content": [
                {
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "get_weather",
                    "input": {"city": "Tokyo"},
                }
            ],
        },
        {
            "role": "user",
            "content": [
                {"type": "tool_result", "tool_use_id": "toolu_1", "content": "Sunny"}
            ],
        },
    ]


def test_chat_schema_semantics_extensions_and_tool_pairing():
    report = check_trajectory.validate_trajectory({"messages": make_chat_conversation()})

    assert report["valid"] is True
    assert report["format"] == "chat"
    assert report["summary"] == {
        "items": 4,
        "schema_checks": 4,
        "semantic_checks": 3,
        "errors": 0,
        "warnings": 2,
    }
    assert {warning["path"].rsplit(".", 1)[-1] for warning in report["warnings"]} == {
        "reasoning_content",
        "encrypted_content",
    }


def test_chat_reports_schema_and_tool_argument_errors():
    conversation = make_chat_conversation()
    conversation[0]["content"] = 3
    conversation[1]["tool_calls"][0]["function"]["arguments"] = "not-json"
    del conversation[2]

    report = check_trajectory.validate_trajectory(conversation)

    assert report["valid"] is False
    assert any(error["source"] == "llm-comply.schema" for error in report["errors"])
    assert any("invalid JSON string" in error["message"] for error in report["errors"])
    assert any("no matching tool response" in error["message"] for error in report["errors"])


def test_chat_rejects_duplicate_tool_responses():
    conversation = make_chat_conversation()
    conversation.insert(3, conversation[2])

    report = check_trajectory.validate_trajectory(conversation)

    assert report["valid"] is False
    assert any("duplicate response" in error["message"] for error in report["errors"])


def test_response_validates_items_and_function_output_pairing():
    report = check_trajectory.validate_trajectory(
        {"input": make_response_conversation()},
        "response",
    )

    assert report["valid"] is True
    assert report["summary"]["items"] == 3
    assert report["summary"]["schema_checks"] == 3
    assert report["summary"]["semantic_checks"] == 0


def test_response_reports_invalid_arguments_and_missing_output():
    conversation = make_response_conversation()
    conversation[1]["arguments"] = "[]"
    del conversation[2]

    report = check_trajectory.validate_trajectory(conversation, "response")

    assert report["valid"] is False
    assert any("expected a JSON object" in error["message"] for error in report["errors"])
    assert any("no matching output" in error["message"] for error in report["errors"])


def test_response_rejects_unknown_item_type():
    report = check_trajectory.validate_trajectory(
        [{"type": "unknown", "content": "text"}],
        "response",
    )

    assert report["valid"] is False
    assert report["errors"][0]["path"] == "input[0].type"
    assert "unsupported input item type" in report["errors"][0]["message"]


def test_anthropic_validates_content_blocks_and_tool_result_pairing():
    report = check_trajectory.validate_trajectory(make_anthropic_conversation(), "message")

    assert report["valid"] is True
    assert report["summary"]["items"] == 3
    assert report["summary"]["schema_checks"] == 3


def test_anthropic_reports_additional_fields_and_unknown_tool_result():
    conversation = [
        {
            "role": "user",
            "extra": True,
            "content": [{"type": "tool_result", "tool_use_id": "missing"}],
        }
    ]

    report = check_trajectory.validate_trajectory(conversation, "message")

    assert report["valid"] is False
    assert any(error["source"] == "llm-comply.schema" for error in report["errors"])
    assert any("no preceding assistant tool_use" in error["message"] for error in report["errors"])


def test_anthropic_reports_missing_tool_result():
    report = check_trajectory.validate_trajectory(make_anthropic_conversation()[:2], "message")

    assert report["valid"] is False
    assert any("no matching tool result" in error["message"] for error in report["errors"])


def test_cli_defaults_to_chat_and_outputs_json(tmp_path, capsys):
    path = tmp_path / "trajectory.json"
    path.write_text(json.dumps([{"role": "user", "content": "hello"}]))

    exit_code = check_trajectory.main([str(path)])
    report = json.loads(capsys.readouterr().out)

    assert exit_code == 0
    assert report["valid"] is True
    assert report["format"] == "chat"
    assert report["file"] == str(path)


def test_cli_returns_one_for_validation_errors(tmp_path, capsys):
    path = tmp_path / "invalid.json"
    path.write_text(json.dumps([{"role": "user", "content": 3}]))

    exit_code = check_trajectory.main([str(path)])
    report = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert report["valid"] is False
    assert report["errors"]


def test_cli_returns_two_for_invalid_json(tmp_path, capsys):
    path = tmp_path / "broken.json"
    path.write_text("{bad json")

    exit_code = check_trajectory.main([str(path)])
    report = json.loads(capsys.readouterr().out)

    assert exit_code == 2
    assert report["valid"] is False
    assert report["errors"][0]["source"] == "input"


@pytest.mark.parametrize("api_format", ["chat", "response", "message"])
def test_empty_trajectory_is_an_input_error(api_format):
    with pytest.raises(check_trajectory.InputError, match="must not be empty"):
        check_trajectory.validate_trajectory([], api_format)


def test_cli_output_saves_the_same_report_and_creates_parent_dirs(tmp_path, capsys):
    trajectory_path = tmp_path / "trajectory.json"
    trajectory_path.write_text(json.dumps([{"role": "user", "content": "hello"}]))
    output_path = tmp_path / "nested" / "report.json"

    exit_code = check_trajectory.main(
        [str(trajectory_path), "--output", str(output_path)]
    )
    stdout_report = json.loads(capsys.readouterr().out)

    assert exit_code == 0
    assert json.loads(output_path.read_text()) == stdout_report


def test_help_describes_formats_output_examples_and_exit_codes(capsys):
    with pytest.raises(SystemExit) as caught:
        check_trajectory.main(["--help"])

    help_text = capsys.readouterr().out
    assert caught.value.code == 0
    assert "--output PATH" in help_text
    assert "--format response" in help_text
    assert "--format message --output report.json" in help_text
    assert "exit codes:" in help_text
