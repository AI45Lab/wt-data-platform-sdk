import importlib.util
import json
from pathlib import Path

SCRIPT_PATH = Path(__file__).parents[2] / "examples" / "extract_trajectory" / "extract_trajectory.py"
SPEC = importlib.util.spec_from_file_location("extract_trajectory_script", SCRIPT_PATH)
extract_trajectory = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(extract_trajectory)


def test_main_exports_last_conversation_without_validation(monkeypatch, capsys, tmp_path):
    records = [
        {
            "messages": [{"role": "user", "content": "earlier"}],
            "response": {"role": "assistant", "content": "earlier response"},
        },
        {
            "messages": [{"role": "user", "content": "最新问题"}],
            "response": {"role": "assistant", "content": "最终回答"},
        },
    ]
    monkeypatch.setattr(
        extract_trajectory,
        "fetch_landing_records",
        lambda queries: {("job-a", "session-a"): records},
    )
    export_dir = tmp_path / "conversations"

    exit_code = extract_trajectory.main(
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
    exported = json.loads(Path(result["export_path"]).read_text(encoding="utf-8"))

    assert exit_code == 0
    assert output["success"] is True
    assert output["total"] == 1
    assert output["exported"] == 1
    assert output["failed"] == 0
    assert result["message_count"] == 2
    assert "valid" not in result
    assert Path(result["export_path"]) == export_dir / "job-a" / "session-a.json"
    assert exported == [
        {"role": "user", "content": "最新问题"},
        {"role": "assistant", "content": "最终回答"},
    ]


def test_main_continues_exporting_when_one_session_is_missing(monkeypatch, capsys, tmp_path):
    records = [
        {
            "messages": [{"role": "user", "content": "hello"}],
            "response": {"role": "assistant", "content": "hello"},
        }
    ]
    monkeypatch.setattr(
        extract_trajectory,
        "fetch_landing_records",
        lambda queries: {("job-a", "missing"): [], ("job-a", "present"): records},
    )

    exit_code = extract_trajectory.main(
        [
            "--job-id",
            "job-a",
            "--session-id",
            "missing",
            "present",
            "--export-dir",
            str(tmp_path),
        ]
    )
    output = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert output["success"] is False
    assert output["total"] == 2
    assert output["exported"] == 1
    assert output["failed"] == 1
    assert output["results"][0]["error"] == "no landing records found"
    assert output["results"][1]["message_count"] == 2
    assert Path(output["results"][1]["export_path"]).is_file()
