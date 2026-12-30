# CAN Intelligence AI Bridge

Experimental phase 1: a read-only, interactive LLM client. The existing CAN Intelligence service must be running at 127.0.0.1:8090.

## Build and run
From the repository root:

```sh
go build -o /tmp/can-ai-bridge ./cmd/ai-bridge
export CAN_AI_MODEL='YOUR_TOOL_CALLING_MODEL_ID'
read -rs -p 'API key: ' CAN_AI_KEY; echo
export CAN_AI_KEY
/tmp/can-ai-bridge
unset CAN_AI_KEY
```

The default endpoint is OpenRouter. For another compatible provider set CAN_AI_ENDPOINT to its HTTPS chat-completions URL. Choose a model that supports function calling and verify its free pricing and quota before use; the bridge does not enforce provider billing. API keys must not be committed to Git or put into prompts. The command above assumes Bash.

Example questions:
- Are both CAN receivers running?
- Which signals are currently recognised?
- What activity sessions are available?
- Inspect CAN ID 0x466 in session 12 (replace with an actual session ID).

The model sees tool output and conversation history. This can include vehicle readings; only use a provider whose data handling you accept. No raw SQL, arbitrary URL, shell, CAN transmit or mutation tools are exposed. The existing application's own API security is unchanged. No new listening port is opened.

Type /reset to clear the local conversation context or /quit to exit. Clearing local context does not delete provider records.

## Planned stages
1. Validate read-only tools on HOME/vcan and VAN.
2. Add a local authenticated web chat page with server-side keys, provider selection and explicit free-only settings.
3. Add bounded local statistics, comparison and passive experiment controls with human-visible state, time limits and cancellation.
4. Add discovery proposals with evidence, explicit approval and existing reusable home-screen widget selection.
5. Add MCP transport over the same allowlisted tools. No arbitrary shell or vehicle control.

This initial CLI is a validation harness, not the finished GUI or an MCP server.
