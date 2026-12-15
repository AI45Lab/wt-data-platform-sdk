"""Harness ``<total_tokens>`` counters must not split one trajectory.

Claude Code / gateway harnesses may inject ``<total_tokens>...</total_tokens>``
as standalone ``system`` or ``user`` messages, as extra text blocks inside
``system``/``user`` content lists, or embedded inside ``system``/``user`` text.
Filtering all such tags during fingerprinting keeps the session in one
append-only chain while leaving persisted ``messages`` untouched.
"""

import json

from wt_sdk.etl import SessionKey, StageContext, UpdateIsTrainableStage
from wt_sdk.etl.stages.trainability import (
    _detect_trainable_record_ids,
    _fingerprint_messages,
    _is_total_tokens_message,
    _normalize_message,
)


def _total_tokens_msg(tokens_left: int, *, role: str = "system") -> dict:
    return {
        "role": role,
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


def test_is_total_tokens_message_matches_standalone_system_and_user_messages():
    assert _is_total_tokens_message(_total_tokens_msg(14980611, role="system")) is True
    assert _is_total_tokens_message(_total_tokens_msg(14980611, role="user")) is True
    assert (
        _is_total_tokens_message(
            {"role": "system", "content": "  \n<total_tokens>100 tokens left</total_tokens>\n "}
        )
        is True
    )
    assert (
        _is_total_tokens_message(
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "<total_tokens>42 tokens left</total_tokens>"}
                ],
            }
        )
        is True
    )
    assert (
        _is_total_tokens_message(
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "<total_tokens>10</total_tokens>"},
                    {"type": "text", "text": "  "},
                ],
            }
        )
        is True
    )


def test_is_total_tokens_message_keeps_messages_with_other_content_or_other_roles():
    # Messages carrying real text alongside <total_tokens> are kept (tag is stripped in normalization).
    assert (
        _is_total_tokens_message(
            {
                "role": "system",
                "content": (
                    "You are a Claude agent.\n\n"
                    "<total_tokens>15000000 tokens left</total_tokens>"
                ),
            }
        )
        is False
    )
    assert (
        _is_total_tokens_message(
            {
                "role": "user",
                "content": (
                    "<total_tokens>10</total_tokens> important context "
                    "<total_tokens>20</total_tokens>"
                ),
            }
        )
        is False
    )
    # Multi-block user content with non-tag blocks is kept (tag block is stripped in normalization).
    assert (
        _is_total_tokens_message(
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Solve task"},
                    {"type": "text", "text": "<total_tokens>10 tokens left</total_tokens>"},
                ],
            }
        )
        is False
    )
    # Empty messages without <total_tokens> are not treated as token-counter messages.
    assert _is_total_tokens_message({"role": "user", "content": ""}) is False
    assert (
        _is_total_tokens_message({"role": "user", "content": [{"type": "text", "text": "   "}]})
        is False
    )
    # Non-system/user roles are not filtered.
    assert (
        _is_total_tokens_message(
            {"role": "assistant", "content": "<total_tokens>10 tokens left</total_tokens>"}
        )
        is False
    )
    assert (
        _is_total_tokens_message(
            {"role": "tool", "content": "<total_tokens>10 tokens left</total_tokens>"}
        )
        is False
    )


def test_embedded_total_tokens_tags_and_blocks_are_stripped_during_normalization():
    user_str_with_tag = {
        "role": "user",
        "content": "Solve the task\n\n<total_tokens>15000000 tokens left</total_tokens>",
    }
    user_blocks_with_tag = {
        "role": "user",
        "content": [
            {"type": "text", "text": "Solve the task"},
            {"type": "text", "text": "<total_tokens>14999000 tokens left</total_tokens>"},
        ],
    }
    user_plain = {"role": "user", "content": "Solve the task"}

    assert _normalize_message(user_str_with_tag) == _normalize_message(user_plain)
    assert _normalize_message(user_blocks_with_tag) == _normalize_message(user_plain)

    user_tool_result_with_tag = {
        "role": "user",
        "content": [
            {"type": "tool_result", "tool_use_id": "t1", "content": "ok"},
            {"type": "text", "text": "<total_tokens>14998000 tokens left</total_tokens>"},
        ],
    }
    user_tool_result_plain = {
        "role": "user",
        "content": [{"type": "tool_result", "tool_use_id": "t1", "content": "ok"}],
    }
    assert _normalize_message(user_tool_result_with_tag) == _normalize_message(
        user_tool_result_plain
    )

    system_middle_tag = {
        "role": "system",
        "content": (
            "Section 1\n\n<total_tokens>15000000 tokens left</total_tokens>\n\n"
            "Today's date is 2026-12-02."
        ),
    }
    system_plain = {
        "role": "system",
        "content": "Section 1\n\nToday's date is 2026-12-02.",
    }
    assert _normalize_message(system_middle_tag) == _normalize_message(system_plain)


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

    step1_msgs = [base_system, u1, _total_tokens_msg(14981520, role="system")]
    step2_msgs = [*step1_msgs, a1, t1, _total_tokens_msg(14980611, role="system")]
    # Step 3 inserts retry_prompt BEFORE the trailing <total_tokens> note from step 2.
    step3_msgs = [
        base_system,
        u1,
        _total_tokens_msg(14981520, role="system"),
        a1,
        t1,
        retry_prompt,
        _total_tokens_msg(14980611, role="system"),
    ]
    step4_msgs = [*step3_msgs, a2, _total_tokens_msg(14980151, role="system")]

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


def test_user_embedded_and_standalone_total_tokens_variations_stay_in_one_chain():
    sys_v1 = {
        "role": "system",
        "content": "System\n\n<total_tokens>15000000 tokens left</total_tokens>",
    }
    sys_v2 = {
        "role": "system",
        "content": "System\n\n<total_tokens>14990000 tokens left</total_tokens>",
    }
    u1_v1 = {
        "role": "user",
        "content": "question 1\n\n<total_tokens>14995000 tokens left</total_tokens>",
    }
    u1_v2 = {
        "role": "user",
        "content": [
            {"type": "text", "text": "question 1"},
            {"type": "text", "text": "<total_tokens>14990000 tokens left</total_tokens>"},
        ],
    }
    u1_plain = {"role": "user", "content": "question 1"}
    a1 = {"role": "assistant", "content": "answer 1"}
    u2 = {"role": "user", "content": "question 2"}
    a2 = {"role": "assistant", "content": "answer 2"}

    session = (
        _row("row-1", 1, [sys_v1, u1_v1, _total_tokens_msg(14995000, role="user")]),
        _row("row-2", 2, [sys_v2, u1_v2, a1, u2, _total_tokens_msg(14990000, role="user")]),
        _row(
            "row-3",
            3,
            [sys_v2, u1_plain, a1, u2, a2, _total_tokens_msg(14985000, role="user")],
            is_session_completed=True,
            reward=1.0,
        ),
    )

    diagnostics: dict = {}
    trainable_ids = _detect_trainable_record_ids(session, diagnostics=diagnostics)

    assert trainable_ids == {"row-3"}
    assert {evidence["chain_count"] for evidence in diagnostics.values()} == {1}


def test_total_tokens_filtering_does_not_modify_persisted_messages():
    step1_msgs = [
        {"role": "system", "content": "prompt\n\n<total_tokens>1000 tokens left</total_tokens>"},
        {"role": "user", "content": "q1\n\n<total_tokens>1000 tokens left</total_tokens>"},
        _total_tokens_msg(1000, role="user"),
    ]
    step2_msgs = [
        {"role": "system", "content": "prompt\n\n<total_tokens>950 tokens left</total_tokens>"},
        {"role": "user", "content": "q1"},
        {"role": "user", "content": "retry"},
        _total_tokens_msg(950, role="system"),
    ]
    step3_msgs = [
        *step2_msgs,
        {"role": "assistant", "content": "a1"},
        _total_tokens_msg(900, role="user"),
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


def test_differing_embedded_total_tokens_prompts_still_split_chains():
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
