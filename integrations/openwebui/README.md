# Fleet Chat in OpenWebUI

`fleet_chat.py` is a self-contained OpenWebUI Pipe Function. It creates a separate,
multi-turn chat with the fleet's local Qwen model. The assistant can inspect live
fleet status, individual agents, runs, and unanswered questions through four
bounded, read-only tools. OpenWebUI stores conversation history as usual.

This is a chat assistant using the fleet model, not an attached dsh coding pod.
It cannot edit a workspace, resume paused workers, dispatch work, or message a
worker. It runs inference directly through vLLM, like other OpenWebUI chats;
it is not a scheduled fleet attempt and its chat tokens are not in fleet's ledger.
No new model server or GPU allocation is started. Each request has a bounded
history, completion size and tool loop. Only OpenWebUI administrators can use it.

## Install

1. In OpenWebUI's Admin Panel → Functions, create a function with ID `fleet_chat`,
   name **Fleet Chat**, and paste `fleet_chat.py` as its content.
2. Save and enable the function. In its Valves, set `FLEET_URL`, `MODEL_URL`, and
   `MODEL` to the fleet API and an already-running fleet model server.
3. Refresh the model list, select **Fleet Chat**, and start a conversation.

The deployment defaults are CT 100 (`http://10.0.3.40:8300`) and Qwen on
CT 102 (`http://10.0.3.31:8001/v1`, model `Qwen3.8-27B-FP8`). The pipe needs
only OpenWebUI's existing `httpx` and `pydantic` dependencies. It has no fleet
admin token. URLs and model selection are admin configuration, never tool arguments.

Try: “Which agents are working right now?”, then “Why is that agent paused?”
or “Help me plan the next step for that issue.” Replies identify unavailable
state instead of inventing work. Background title/tag tasks do not invoke tools.

Update the function content after code changes; fleetd's automatic deployment
does not update OpenWebUI. Disable the function to roll back the integration.

Protocol: [OpenWebUI Pipe Functions](https://docs.openwebui.com/features/extensibility/plugin/functions/pipe/).

Validation: `uv run pytest -q tests/test_openwebui.py` and `uv run ruff check .`.
