"""Standalone ``<total_tokens>`` system notes must not split one trajectory.

When a model emits only thinking blocks without visible output, the harness can
insert a retry user prompt before the trailing ``<total_tokens>`` system
message, shifting that counter to a later index. Ignoring standalone
``<total_tokens>`` system messages during fingerprinting keeps the session in
one append-only chain while leaving persisted ``messages`` untouched.
"""

import json

from wt_sdk.etl import SessionKey, StageContext, UpdateIsTrainableStage
from wt_sdk.etl.stages.trainability import (
    _detect_trainable_record_ids,
    _fingerprint_messages,
    _is_total_tokens_message,
)


def _total_tokens_msg(tokens_left: int) -> dict:
    return {
        "role": "system",
        "content": f"<total_tokens>{tokens_left} tokens left</total_tokens>",
    }


def _row(
    row_id: str,
    step_id: int,
    messages: list,
    *,
    is_session_completed: bool = False,
    reward: float | None = None,
) -> dict:
    return {
        "id": row_id,
        "step_id": step_id,
        "messages": json.dumps(messages),
        "response": json.dumps({"role": "assistant", "content": "answer"}),
        "is_session_completed": is_session_completed,
        "meta_json": json.dumps({"status_code": 200}),
        "reward": reward,
    }


def test_is_total_tokens_message_matches_standalone_system_messages():
    assert _is_total_tokens_message(_total_tokens_msg(14980611)) is True
    assert _is_total_tokens_message(
        {"role": "system", "content": "  \n<total_tokens>100 tokens left</total_tokens>\n "}
    ) is True
    assert _is_total_tokens_message(
        {
            "role": "system",
            "content": [{"type": "text", "text": "<total_tokens>42 tokens left</total_tokens>"}],
        }
    ) is True


def test_is_total_tokens_message_preserves_embedded_or_non_system_messages():
    # Main system prompts with embedded <total_tokens> must not be dropped.
    assert _is_total_tokens_message(
        {
            "role": "system",
            "content": "You are a Claude agent.\n\n<total_tokens>15000000 tokens left</total_tokens>",
        }
    ) is False
    # Multiple tags separated by real text must not be dropped.
    assert _is_total_tokens_message(
        {
            "role": "system",
            "content": "<total_tokens>10</total_tokens> important context <total_tokens>20</total_tokens>",
        }
    ) is False
    # Non-system roles must not be dropped.
    assert _is_total_tokens_message(
        {"role": "user", "content": "<total_tokens>10 tokens left</total_tokens>"}
    ) is False
    assert _is_total_tokens_message(
        {"role": "assistant", "content": "<total_tokens>10 tokens left</total_tokens>"}
    ) is False
    # Multi-block system content must not be dropped.
    assert _is_total_tokens_message(
        {
            "role": "system",
            "content": [
                {"type": "text", "text": "System instructions"},
                {"type": "text", "text": "<total_tokens>10 tokens left</total_tokens>"},
            ],
        }
    ) is False


def test_shifted_total_tokens_after_no_visible_output_retry_stays_in_one_chain():
    base_system = {
        "role": "system",
        "content": "Base prompt\n\n<total_tokens>15000000 tokens left</total_tokens>",
    }
    u1 = {"role": "user", "content": "solve task"}
    a1 = {"role": "assistant", "content": "running tool"}
    t1 = {"role": "tool", "content": "tool output"}
    retry_prompt = {
        "role": "user",
        "content": (
            "[Your previous response had no visible output. "
            "Please continue and produce a user-visible response.]"
        ),
    }
    a2 = {"role": "assistant", "content": "done"}

    step1_msgs = [base_system, u1, _total_tokens_msg(14981520)]
    step2_msgs = [*step1_msgs, a1, t1, _total_tokens_msg(14980611)]
    # Step 3 inserts retry_prompt BEFORE the trailing <total_tokens> note from step 2.
    step3_msgs = [
        base_system,
        u1,
        _total_tokens_msg(14981520),
        a1,
        t1,
        retry_prompt,
        _total_tokens_msg(14980611),
    ]
    step4_msgs = [*step3_msgs, a2, _total_tokens_msg(14980151)]

    session = (
        _row("row-1", 1, step1_msgs),
        _row("row-2", 2, step2_msgs),
        _row("row-3", 3, step3_msgs),
        _row("row-4", 4, step4_msgs, is_session_completed=True, reward=10.0),
    )

    diagnostics: dict = {}
    trainable_ids = _detect_trainable_record_ids(session, diagnostics=diagnostics)

    assert trainable_ids == {"row-4"}
    assert {evidence["chain_count"] for evidence in diagnostics.values()} == {1}
    assert diagnostics["row-3"]["relation"] == "strict_prefix_extension"
    assert diagnostics["row-3"]["matched_record_id"] == "row-2"


def test_total_tokens_filtering_does_not_modify_persisted_messages():
    step1_msgs = [
        {"role": "system", "content": "prompt"},
        {"role": "user", "content": "q1"},
        _total_tokens_msg(1000),
    ]
    step2_msgs = [
        {"role": "system", "content": "prompt"},
        {"role": "user", "content": "q1"},
        {"role": "user", "content": "retry"},
        _total_tokens_msg(1000),
    ]
    step3_msgs = [
        *step2_msgs,
        {"role": "assistant", "content": "a1"},
        _total_tokens_msg(900),
    ]
    original_json = [json.dumps(m) for m in (step1_msgs, step2_msgs, step3_msgs)]
    session = (
        _row("row-1", 1, step1_msgs),
        _row("row-2", 2, step2_msgs),
        _row("row-3", 3, step3_msgs, is_session_completed=True, reward=1.0),
    )
    context = StageContext(
        pipeline_name="landing_enrichment_pipeline",
        pipeline_version="8",
        session_key=SessionKey(job_id="job-1", session_id="session-1"),
        stage_name="update_is_trainable",
    )

    patches = UpdateIsTrainableStage().transform_session(session, context)

    assert patches == {
        "row-1": {"is_trainable": False},
        "row-2": {"is_trainable": False},
        "row-3": {"is_trainable": True, "reward": 1.0},
    }
    assert all("messages" not in patch for patch in patches.values())
    assert [record["messages"] for record in session] == original_json


def test_differing_embedded_total_tokens_system_prompts_still_split_chains():
    session = [
        _row(
            "row-1",
            1,
            [
                {"role": "system", "content": "Prompt A <total_tokens>100</total_tokens>"},
                {"role": "user", "content": "q1"},
            ],
        ),
        _row(
            "row-2",
            2,
            [
                {"role": "system", "content": "Prompt B <total_tokens>100</total_tokens>"},
                {"role": "user", "content": "q1"},
                {"role": "assistant", "content": "a1"},
            ],
        ),
    ]

    diagnostics: dict = {}
    _detect_trainable_record_ids(session, diagnostics=diagnostics)

    assert diagnostics["row-2"]["relation"] == "new_chain"
    assert len(_fingerprint_messages(json.loads(session[0]["messages"]))) == 2
