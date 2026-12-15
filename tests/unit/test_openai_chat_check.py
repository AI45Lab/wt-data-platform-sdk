import copy
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPT_PATH = Path(__file__).parents[2] / "examples" / "openai_chat_check" / "check_openai_chat.py"
SPEC = importlib.util.spec_from_file_location("check_openai_chat_script", SCRIPT_PATH)
check_openai_chat = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check_openai_chat)


class FakeClient:
    def __init__(self, rows, fail_jobs=None):
        self.rows = rows
        self.fail_jobs = fail_jobs or set()
        self.calls = []
        self.config = SimpleNamespace(tables=SimpleNamespace(landing_table="wt_landing"))

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return None

    def query_data(self, **kwargs):
        self.calls.append(kwargs)
        if kwargs["partition"] in self.fail_jobs:
            raise RuntimeError(f"cannot read {kwargs['partition']}")
        return [
            row
            for row in self.rows
            if row["job_id"] == kwargs["partition"] and row["session_id"] in kwargs["filter_query"]
        ]


def test_fetch_landing_records_batches_multiple_jobs_and_sessions(monkeypatch):
    rows = [
        {"job_id": "job-a", "session_id": "s1", "step_id": 1, "value": "a1-1"},
        {"job_id": "job-a", "session_id": "s2", "step_id": 1, "value": "a2-1"},
        {"job_id": "job-b", "session_id": "s1", "step_id": 1, "value": "b1-1"},
        {"job_id": "job-a", "session_id": "s1", "step_id": 2, "value": "a1-2"},
    ]
    client = FakeClient(rows)
    monkeypatch.setattr("wt_sdk.WTGatewayClient", lambda: client)

    result = check_openai_chat.fetch_landing_records(
        [
            {"job_id": "job-a", "session_id": ["s1", "s2", "missing"]},
            {"job_id": "job-b", "session_id": ["s1"]},
            {"job_id": "job-a", "session_id": ["s1"]},
        ]
    )

    assert len(client.calls) == 2
    assert client.calls[0]["partition"] == "job-a"
    assert "session_id IN ('s1', 's2', 'missing')" in client.calls[0]["filter_query"]
    assert client.calls[0]["order_by"] == "step_id"
    assert client.calls[0]["checkout_latest"] is True
    assert client.calls[0]["exclude_none"] is False
    assert client.calls[0]["deserialize_json"] is True
    assert client.calls[1]["partition"] == "job-b"
    assert [row["step_id"] for row in result[("job-a", "s1")]] == [1, 2]
    assert result[("job-a", "s2")] == [rows[1]]
    assert result[("job-b", "s1")] == [rows[2]]
    assert result[("job-a", "missing")] == []


def test_fetch_landing_records_escapes_literals(monkeypatch):
    client = FakeClient([])
    monkeypatch.setattr("wt_sdk.WTGatewayClient", lambda: client)

    check_openai_chat.fetch_landing_records([{"job_id": "job'1", "session_id": ["session'1"]}])

    assert "job_id = 'job''1'" in client.calls[0]["filter_query"]
    assert "session_id IN ('session''1')" in client.calls[0]["filter_query"]


def test_fetch_landing_records_continues_after_job_query_failure(monkeypatch):
    rows = [{"job_id": "job-b", "session_id": "s2", "step_id": 1}]
    client = FakeClient(rows, fail_jobs={"job-a"})
    monkeypatch.setattr("wt_sdk.WTGatewayClient", lambda: client)

    with pytest.raises(check_openai_chat.BatchQueryError) as caught:
        check_openai_chat.fetch_landing_records(
            [
                {"job_id": "job-a", "session_id": ["s1"]},
                {"job_id": "job-b", "session_id": ["s2"]},
            ]
        )

    assert len(client.calls) == 2
    assert caught.value.results[("job-a", "s1")] == []
    assert caught.value.results[("job-b", "s2")] == rows
    assert "cannot read job-a" in caught.value.errors["job-a"]


def test_extract_last_conversation_appends_response_without_merging_or_mutating():
    final_response = {"role": "assistant", "content": "final"}
    records = [
        {
            "step_id": 1,
            "messages": [{"role": "user", "content": "earlier"}],
            "response": {"role": "assistant", "content": "earlier response"},
        },
        {
            "step_id": 2,
            "messages": [{"role": "user", "content": "latest"}],
            "response": final_response,
        },
    ]
    original = copy.deepcopy(records)

    conversation = check_openai_chat.extract_last_conversation(records)

    assert conversation == [
        {"role": "user", "content": "latest"},
        {"role": "assistant", "content": "final"},
    ]
    assert len(conversation) == 2
    assert conversation[-1] is final_response
    assert records == original


@pytest.mark.parametrize(
    "records, error_text",
    [
        ([], "non-empty"),
        ([{"messages": "not-a-list", "response": {}}], "messages"),
        ([{"messages": [{}], "response": None}], "response"),
    ],
)
def test_extract_last_conversation_rejects_invalid_records(records, error_text):
    with pytest.raises(ValueError, match=error_text):
        check_openai_chat.extract_last_conversation(records)


def make_tool_conversation():
    return [
        {"role": "system", "content": "You are helpful."},
        {"role": "user", "content": "Read a file"},
        {
            "role": "assistant",
            "content": "",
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


def test_validator_accepts_core_conversation_and_input_forms():
    conversation = make_tool_conversation()

    for value in (conversation, {"messages": conversation}, json.dumps(conversation)):
        report = check_openai_chat.validate_openai_chat_conversation(value)
        assert report["valid"] is True
        assert report["message_count"] == 5
        assert report["errors"] == []
        assert report["warnings"] == []


def test_validator_warns_about_extensions_without_failing_compatibility_mode():
    conversation = [
        {"role": "user", "content": "hello"},
        {
            "role": "assistant",
            "content": "hello",
            "reasoning_content": "thinking",
            "encrypted_content": "encrypted",
        },
    ]

    report = check_openai_chat.validate_openai_chat_conversation(conversation)

    assert report["valid"] is True
    assert len(report["warnings"]) == 2
    assert any("reasoning_content" in warning for warning in report["warnings"])
    assert any("encrypted_content" in warning for warning in report["warnings"])


def test_validator_accepts_content_part_lists_and_null_assistant_action_content():
    conversation = [
        {"role": "user", "content": [{"type": "text", "text": "run"}]},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "call-1",
                    "type": "function",
                    "function": {"name": "Bash", "arguments": "{}"},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "call-1", "content": "ok"},
    ]

    assert check_openai_chat.validate_openai_chat_conversation(conversation)["valid"] is True

    del conversation[1]["content"]
    assert check_openai_chat.validate_openai_chat_conversation(conversation)["valid"] is True


@pytest.mark.parametrize(
    "conversation, error_text",
    [
        ([], "non-empty list"),
        ([{"role": "unknown", "content": "x"}], "unsupported role"),
        ([{"role": "user", "content": 3}], "expected a string"),
        ([{"role": "user"}], "content: required"),
        (
            [{"role": "user", "content": [{"text": "missing type"}]}],
            "content[0].type",
        ),
        (
            [
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call-1",
                            "type": "function",
                            "function": {"name": "Bash", "arguments": "not-json"},
                        }
                    ],
                }
            ],
            "arguments: invalid JSON",
        ),
        (
            [
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call-1",
                            "type": "function",
                            "function": {"name": "Bash", "arguments": "[]"},
                        }
                    ],
                }
            ],
            "expected a JSON object",
        ),
        (
            [{"role": "tool", "tool_call_id": "unknown", "content": "x"}],
            "no preceding assistant tool call",
        ),
    ],
)
def test_validator_reports_structural_errors(conversation, error_text):
    report = check_openai_chat.validate_openai_chat_conversation(conversation)

    assert report["valid"] is False
    assert any(error_text in error for error in report["errors"])


def test_validator_reports_missing_and_duplicate_tool_responses():
    missing = make_tool_conversation()[:3]
    missing_report = check_openai_chat.validate_openai_chat_conversation(missing)
    assert missing_report["valid"] is False
    assert any("has no matching tool response" in error for error in missing_report["errors"])

    duplicate = make_tool_conversation()[:4] + [make_tool_conversation()[3]]
    duplicate_report = check_openai_chat.validate_openai_chat_conversation(duplicate)
    assert duplicate_report["valid"] is False
    assert any("duplicate tool response" in error for error in duplicate_report["errors"])


def test_validator_returns_report_for_invalid_json():
    report = check_openai_chat.validate_openai_chat_conversation("{bad json")

    assert report["valid"] is False
    assert "invalid JSON" in report["errors"][0]


def test_load_query_config_supports_multiple_jobs(tmp_path):
    config = tmp_path / "queries.yaml"
    config.write_text(
        "- job_id: job-a\n"
        "  session_id: [s1, s2]\n"
        "- job_id: job-b\n"
        "  session_id:\n"
        "    - s3\n"
    )

    assert check_openai_chat.load_query_config(config) == [
        {"job_id": "job-a", "session_id": ["s1", "s2"]},
        {"job_id": "job-b", "session_id": ["s3"]},
    ]


@pytest.mark.parametrize(
    "content",
    [
        "job_id: job-a\nsession_id: s1\n",
        "- job_id: job-a\n  session_id: []\n",
        "- job_id: job-a\n  session_id: s1\n",
    ],
)
def test_load_query_config_rejects_invalid_shapes(tmp_path, content):
    config = tmp_path / "queries.yaml"
    config.write_text(content)

    with pytest.raises(ValueError):
        check_openai_chat.load_query_config(config)


def test_main_continues_when_one_session_is_missing(monkeypatch, capsys):
    records = [
        {
            "messages": [{"role": "user", "content": "hello"}],
            "response": {"role": "assistant", "content": "hello"},
        }
    ]
    monkeypatch.setattr(
        check_openai_chat,
        "fetch_landing_records",
        lambda queries: {("job-a", "missing"): [], ("job-a", "present"): records},
    )

    exit_code = check_openai_chat.main(["--job-id", "job-a", "--session-id", "missing", "present"])
    output = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert output["total"] == 2
    assert output["passed"] == 1
    assert output["failed"] == 1
    assert output["results"][0]["errors"] == ["no landing records found"]
    assert output["results"][1]["valid"] is True
    assert output["results"][1]["message_count"] == 2


def test_write_conversation_json_creates_parent_and_preserves_message_list(tmp_path):
    conversation = [
        {"role": "user", "content": "hello"},
        {"role": "assistant", "content": "world"},
    ]
    output_path = tmp_path / "nested" / "conversation.json"

    result = check_openai_chat.write_conversation_json(conversation, output_path)

    assert result == output_path
    assert json.loads(output_path.read_text()) == conversation


def test_conversation_export_path_distinguishes_jobs_with_same_session(tmp_path):
    first = check_openai_chat._conversation_export_path(tmp_path, "job/a", "session-1")
    second = check_openai_chat._conversation_export_path(tmp_path, "job/b", "session-1")

    assert first != second
    assert first.name == "session-1.json"
    assert second.name == "session-1.json"


def test_main_exports_extracted_conversation_when_requested(monkeypatch, capsys, tmp_path):
    records = [
        {
            "messages": [{"role": "user", "content": "hello"}],
            "response": {"role": "assistant", "content": "exported"},
        }
    ]
    monkeypatch.setattr(
        check_openai_chat,
        "fetch_landing_records",
        lambda queries: {("job-a", "session-a"): records},
    )
    export_dir = tmp_path / "conversations"

    exit_code = check_openai_chat.main(
        [
            "--job-id",
            "job-a",
            "--session-id",
            "session-a",
            "--export-dir",
            str(export_dir),
        ]
    )
    output = json.loads(capsys.readouterr().out)
    result = output["results"][0]
    exported = json.loads(Path(result["export_path"]).read_text())

    assert exit_code == 0
    assert result["valid"] is True
    assert exported == [
        {"role": "user", "content": "hello"},
        {"role": "assistant", "content": "exported"},
    ]
