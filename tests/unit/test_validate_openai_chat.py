import importlib.util
from pathlib import Path

SCRIPT_PATH = (
    Path(__file__).parents[2] / "examples" / "openai_chat_check" / "validate_openai_chat.py"
)
SPEC = importlib.util.spec_from_file_location("validate_openai_chat_script", SCRIPT_PATH)
validate_openai_chat = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(validate_openai_chat)
validate_openai_chat_conversation = validate_openai_chat.validate_openai_chat_conversation


def test_empty_conversation():
    result = validate_openai_chat_conversation([])
    assert result["valid"] is False


def test_invalid_tool_arguments():
    conversation = [
        {
            "role": "assistant",
            "tool_calls": [
                {
                    "id": "call_1",
                    "type": "function",
                    "function": {
                        "name": "test",
                        "arguments": "not-json",
                    },
                }
            ],
        }
    ]

    result = validate_openai_chat_conversation(
        conversation,
        require_tool_responses=False,
    )
    assert result["valid"] is False


def test_array_arguments_rejected():
    conversation = [
        {
            "role": "assistant",
            "tool_calls": [
                {
                    "id": "call_1",
                    "type": "function",
                    "function": {
                        "name": "test",
                        "arguments": "[]",
                    },
                }
            ],
        }
    ]

    result = validate_openai_chat_conversation(
        conversation,
        require_tool_responses=False,
    )
    assert result["valid"] is False


def test_system_text_content_parts():
    conversation = [
        {
            "role": "system",
            "content": [{"type": "text", "text": "helpful"}],
        }
    ]

    result = validate_openai_chat_conversation(conversation)
    assert result["valid"] is True


def test_assistant_refusal():
    conversation = [
        {
            "role": "assistant",
            "content": None,
            "refusal": "I cannot help with that request.",
        }
    ]

    result = validate_openai_chat_conversation(conversation)
    assert result["valid"] is True


def test_normal_tool_call():
    conversation = [
        {
            "role": "assistant",
            "tool_calls": [
                {
                    "id": "call_1",
                    "type": "function",
                    "function": {
                        "name": "get_weather",
                        "arguments": '{"city": "Tokyo"}',
                    },
                }
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "call_1",
            "content": "Sunny",
        },
    ]

    result = validate_openai_chat_conversation(conversation)
    assert result["valid"] is True
