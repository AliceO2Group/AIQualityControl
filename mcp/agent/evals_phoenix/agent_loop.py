"""
One question through the LLM + MCP tools, recorded as a Trace. See the dataclass definition for more info. 
Main agentic loop + trace recording. 
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import asdict, dataclass, field
from typing import Any, Callable

from mcp.types import TextContent
from openai.types.chat import ChatCompletionMessageFunctionToolCall

MODEL = "gpt-oss-20b"
LLM_BASE_URL = "https://aigw.cern.ch/"
# Each tool result is cut to this many characters before the model sees it, and re-sent on every
# later round. None = no limit: the model sees every result in full.
MAX_RESULT_CHARS = None

SYSTEM_PROMPT = (
    "You are a data-quality-control shifter assistant for the ALICE O2 Bookkeeping database.\n"
    "- Every fact in your answer comes from a tool result in this conversation. If you could not "
    "fetch it, say so; never estimate or answer from your own knowledge.\n"
    "- Answer briefly, and say which resource and conditions you used so the shifter can check.\n"
    "- End your reply with one line `ANSWER: <value>`: numbers without separators (1918), dates "
    "as YYYY-MM-DD in UTC, durations in seconds, text exactly as the API returned it, several "
    "values comma-separated (553894, 553895; for one value per item: 545367 good, 551890 bad)."
)

@dataclass
class ToolCall:
    tool: str
    args: dict[str, Any] | None
    ok: bool
    error: str | None
    result_text: str      # exactly what the model saw
    result_chars: int     # size before truncation
    truncated: bool


@dataclass
class Trace:
    question: str
    calls: list[ToolCall] = field(default_factory=list)
    answer: str = ""
    prompt_tokens: list[int] = field(default_factory=list)
    seconds: float = 0.0
    hit_max_rounds: bool = False
    reasoning: list[str] = field(default_factory=list)  # the model's reasoning, one entry per LLM round

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


async def load_openai_tools(client) -> list[dict[str, Any]]:
    """The MCP server's tools in OpenAI's `tools=` format."""
    return [
        {"type": "function",
        "function": {"name": t.name, "description": t.description or "", "parameters": t.input_schema}}
        for t in await client.list_tools()
    ]


async def build_system_prompt(client) -> str:
    """SYSTEM_PROMPT only: the server's `instructions` are left out, like a client that doesn't
    forward them, so the evals see what any client sends. The rules for using the tool are in its
    description instead."""
    return SYSTEM_PROMPT


def drop_nulls(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: drop_nulls(v) for k, v in value.items() if v not in (None, [], {}, "")}
    if isinstance(value, list):
        return [drop_nulls(v) for v in value]
    return value


def compact(text: str, max_chars: int | None) -> str:
    if max_chars is None or len(text) <= max_chars:
        return text
    return (
        text[:max_chars]
        + f"\n... [TRUNCATED: result was {len(text)} chars, only the first {max_chars} "
        "are shown. Re-query with a smaller page.limit or narrower filters if you need the rest.]"
    )


def clean_tool_name(name: str) -> str:
    # gpt-oss sometimes leaks its channel marker into the function name, e.g.
    # "describe_bookkeeping_resource<|channel|>commentary" -- keep only the real tool name.
    return name.split("<|", 1)[0].strip()


async def execute_tool(client, name: str, args: dict[str, Any], max_chars: int | None) -> ToolCall:
    try:
        result = await client.call_tool(name, args)
    except Exception as e:  # noqa: BLE001 - a tool error is content for the model, not a crash
        text = f"ERROR: {type(e).__name__}: {e}"
        return ToolCall(name, args, False, str(e), text, len(text), False)
    # The model gets the tool's text content: the text the tool wrote for the LLM (bookkeeping_runs_list: a
    # compact CSV). Not `result.data`: for a tool with an output schema that is the full structured JSON,
    # parsed into an object whose str() is a Python repr, not JSON.
    full = "\n".join(b.text if isinstance(b, TextContent) else str(b) for b in result.content)
    text = compact(full, max_chars)
    return ToolCall(name, args, True, None, text, len(full), text != full)


async def run_question(
    question: str,
    client,
    llm,
    tools: list[dict[str, Any]],
    system_prompt: str,
    model: str = MODEL,
    max_rounds: int = 10,
    max_result_chars: int | None = MAX_RESULT_CHARS,
    on_event: Callable[[str, Any], None] | None = None,
) -> Trace:
    """One fresh conversation: sends `question`, resolves tool calls until the model answers in
    plain text, and returns everything that happened. `on_event(kind, payload)` is called for
    "reasoning" (the model's reasoning text), "call" (a ToolCall) and "answer" (the answer text),
    e.g. to print them live."""
    emit = on_event or (lambda kind, payload: None)
    trace = Trace(question)
    started = time.monotonic()
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": question},
    ]

    async def complete(**extra):
        response = await asyncio.to_thread(
            llm.chat.completions.create, model=model, messages=messages, **extra,
        )
        if response.usage:
            trace.prompt_tokens.append(response.usage.prompt_tokens)
        return response.choices[0].message

    for _ in range(max_rounds):
        
        # Make the call to the LLM
        msg = await complete(tools=tools)
        
        # Model's reasoning content (gpt-oss returns it as an extra field)
        reasoning = (msg.model_extra or {}).get("reasoning_content")
        if reasoning:
            trace.reasoning.append(reasoning)
            emit("reasoning", reasoning)

        # Get the list of tool calls the model has decided to make in this turn
        tool_calls = [tc for tc in msg.tool_calls or [] if isinstance(tc, ChatCompletionMessageFunctionToolCall)]
        if not tool_calls:
            trace.answer = msg.content or ""
            break
        # If the model has decided to make tool calls, clean up the tool names and prepare the messages for the next round
        for tc in tool_calls:
            tc.function.name = clean_tool_name(tc.function.name)
        messages.append({
            "role": "assistant",
            "content": msg.content or "",
            "tool_calls": [tc.model_dump() for tc in tool_calls],
        })
        
        # Actually execute the tool calls and record the results
        for tc in tool_calls:
            try:
                args = json.loads(tc.function.arguments or "{}")
                call = await execute_tool(client, tc.function.name, args, max_result_chars)
            except json.JSONDecodeError as e:
                text = f"ERROR: tool arguments were not valid JSON ({e}); resend them as a JSON object."
                call = ToolCall(tc.function.name, None, False, str(e), text, len(text), False)
            trace.calls.append(call)
            emit("call", call)
            messages.append({"role": "tool", "content": call.result_text, "tool_call_id": tc.id})
    else:
        # Out of rounds: one last turn with tools switched off, so the model answers from what it has.
        trace.hit_max_rounds = True
        messages.append({"role": "user", "content": "Answer now from the tool results above, without calling any more tools."})
        try:
            msg = await complete(tools=tools, tool_choice="none")
        except Exception: 
            msg = await complete()
        trace.answer = msg.content or ""

    trace.seconds = round(time.monotonic() - started, 2)
    emit("answer", trace.answer)
    return trace
