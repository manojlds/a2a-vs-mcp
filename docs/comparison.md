# A2A 1.0 vs MCP 2026-07-28 for serving an agent

Same agent (pi-durable 1.7.0), same scenarios, two protocols. Everything below was observed while building and
running this repo (`pnpm demo`, `pnpm test`), unless marked *spec*.

Versions: MCP spec 2026-07-28 with `@modelcontextprotocol/server|client` 2.4.0 and `ext-tasks` 0.2.3. Tasks
extension (SEP-2663, stable), Skills (SEP-2640, beta), Events (SEP-3415, beta). A2A 1.0 with `@a2a-js/sdk` 1.3.0.

## Side by side

| Concern | MCP (agent as a task-returning tool) | A2A (agent as a peer) |
|---|---|---|
| Discovery | `server/discover` → capabilities and extensions; `tools/list`; `skills/list` | Static Agent Card at `/.well-known/agent-card.json`: skills, capabilities, interfaces |
| Starting work | `tools/call run_agent` → `resultType:"task"` with `taskId`, `pollIntervalMs`, `ttlMs` | `SendMessage` / `SendStreamingMessage` → `Task` |
| Conversation identity | None in the protocol. This repo adds a `contextId` tool argument | First class: `contextId` and `taskId` |
| Progress | Forbidden on tasks (*spec*). Only `statusMessage` via `tasks/get` polling, or our Events stream. Sync (non-task) calls get `notifications/progress` | Native: status updates on the SSE stream, `SubscribeToTask` to re-attach |
| Asking the human | `input_required` + `inputRequests` (elicitation with a JSON Schema form) → `tasks/update {inputResponses}` | `INPUT_REQUIRED` + a free-text agent message → a follow-up message on the same `taskId` |
| Sync alternative | MRTR: the tool returns `input_required`, the client retries with `inputResponses` + signed `requestState` | Blocking `SendMessage` returns the task in `INPUT_REQUIRED`; same follow-up |
| Cancel | `tasks/cancel` (ack only; cooperative) | `CancelTask` (blocks until the executor publishes `CANCELED`) |
| Updates while disconnected | No webhook for tasks. Events extension has webhooks, but for upstream world events, not task completion (*spec*) | Push notifications: per-task webhook config, every status/artifact event POSTed |
| Server restart, client side | Nothing to redo: the 2026 core is stateless, `tasks/get` with the old `taskId` just works | Client re-resolves the card and keeps using `GetTask`; works because task records are in a durable store |
| Server restart, server side | Task state is *derived* from the agent's durable storage: zero extra code | SDK keeps task records but runs execution on an in-process bus. Without reconcile glue a task left `WORKING` stays `WORKING` forever (try `A2A_NO_RECONCILE=1 pnpm demo crash`) |
| "Skills" | Instructions + files for the *client's* model, served as resources with per-file SHA-256 digests; the SDK verifies them (`verified=true`) | Advertisement of what the *remote* agent can do; no content is shipped |
| Transports | Streamable HTTP, stdio | JSON-RPC, HTTP+JSON (REST), gRPC from one handler |

## Streaming the answer

- **A2A: yes, natively.** `SendStreamingMessage` is an SSE stream. The answer arrives as `artifactUpdate` chunks
  (`append: true`), and the final text replaces them (`append: false, lastChunk: true`). Progress comes as
  `statusUpdate`s on the same stream.
- **MCP: not for tasks.** A task's result exists only once it completes (`tasks/get`), and the Tasks spec forbids
  progress notifications on tasks. A *synchronous* `tools/call` may send `notifications/progress` (a message string,
  not content). To stream text anyway, this server adds a non-standard `partial` field to its own Events event type
  (`agent.task.updated`), which the client reads over `events/stream`. It works, but no other MCP client will know to
  look for it.

## What it took (lines are rough)

| Piece | MCP | A2A |
|---|---|---|
| Task lifecycle server side | Hand-rolled: `ext-tasks` 0.2.3 has no 2026-07-28 receiver. `tasks/get`, `tasks/update`, `tasks/cancel` ≈ 60 lines | SDK: `AgentExecutor` ≈ 40 lines, plus a `node:sqlite` `TaskStore` ≈ 35 lines |
| Task client | `ext-tasks` requester works, but the SDK `Client` throws on `resultType:"task"`, so the host must provide a raw HTTP dispatcher | SDK client works directly |
| Crash recovery | Free (state derived from pi-durable) | Boot reconciliation that re-follows unfinished runs and writes their states and pushes ≈ 25 lines |
| Human in the loop | Map `inputRequests` keys to the parked tool's task id | Store the run ref in `Task.metadata`; follow-up message → signal |
| Events / push | Events extension fully hand-rolled (no SDK support): `events/list`, `events/poll`, `events/stream` ≈ 70 lines | SDK push sender + store: configuration only |
| Skills / skills | SDK `loadSkills()` + `attach()`: 2 lines | Card JSON |

## SDK traps hit (so you don't have to)

MCP (v2 SDK 2.4.0):

- The client defaults to the 2025 handshake. Pin `versionNegotiation: { mode: { pin: "2026-07-28" } }`.
- `tasks/get` and `tasks/cancel` must be registered with the 3-argument `setRequestHandler` or they return
  method-not-found on 2026 requests.
- `tasks/update` handlers find `inputResponses` on `ctx.mcpReq.inputResponses`, not in params.
- A completed task's `result` needs `resultType:"complete"`, or the ext-tasks client rejects it.
- `createMcpHandler` builds a server per request, so all task state lives outside the factory. That's what makes
  "derive it from the agent's storage" the natural design.
- `notifications/tasks` push is not reachable through `createMcpHandler`: its `subscriptions/listen` filter strips
  `taskIds`. Clients poll.

A2A (SDK 1.3.0):

- Types are ts-proto: numeric enums, `$case` oneofs, required empty fields. Build with `X.fromJSON`.
- `execute()` must not return until the task is terminal or interrupted; the SDK settles the bus when it does.
- A request without `A2A-Version: 1.0` is treated as 0.3 and refused.
- Push delivery is fire-and-forget with no retries, and the default push store is in memory.

## Takeaways

1. **Running an agent inside MCP is now a real option.** With the Tasks extension, a tool call becomes a durable,
   pollable, cancellable task that can stop and ask the human a structured question. The stateless 2026 core makes it
   the easier of the two to make crash-proof, *if* the agent underneath is durable.
2. **A2A is still the better fit for agent-to-agent conversation:** first-class context and task ids, streaming
   progress, push notifications for disconnected callers, and a public card for discovery.
3. **MCP's gaps for agents are progress and "call me back":** no progress notifications on tasks, no task webhook, and
   Events is beta with no SDK. Modelling task updates as an Event type (as here) works but is not what the spec
   intends.
4. **"Skills" means different things.** MCP ships know-how to the caller's model; A2A advertises a remote capability.
   They complement each other: this server does both.
5. **Durability is not a protocol feature in either.** Both protocols give you task *handles*; neither makes the work
   survive a crash. pi-durable does, and the MCP shape (state derived on demand) fits it more naturally than A2A's
   in-process event bus.

## How nanobot runs agents inside MCP

[obot-platform/nanobot](https://github.com/obot-platform/nanobot) (Go, checked at `95eaf9f`, Sep 2026; the repo is now
in maintenance mode, replaced by the official MCP Go SDK plus obot's `mmmcp`). It is the closest prior art: every
agent *is* an MCP server. It predates Tasks, so it builds the same pieces out of 2025-06-18 primitives:

| Need | nanobot (MCP 2025-06-18, stateful sessions) | This repo (MCP 2026-07-28) |
|---|---|---|
| Entry point | One tool per agent, `chat-with-<agent> {prompt, attachments}` (`pkg/servers/agent`) | `run_agent {goal, contextId}` |
| Conversation | The MCP session (`Mcp-Session-Id`) is the thread; history lives in session data in a database | `contextId` argument mapped to a pi-durable conversation |
| Streaming | Standard `notifications/progress` on the call's `progressToken`, with the real payload in `_meta["ai.nanobot.progress/completion"]`: message id, role, and an item (text delta, tool-call arguments, reasoning) | Non-standard `partial` in our own Events payload, because progress on tasks is forbidden |
| Long-running work | `_meta["ai.nanobot.async"]: true` returns at once with a `resource_link` to `chat://progress`; the run goes on in a goroutine and `notifications/resources/updated` says when to re-read | `resultType:"task"`, then `tasks/get` |
| State a client can re-read | Resources: `chat://history` (one content per message), `chat://progress` (current or last exchange), `chat://elicitation` (pending question) | `tasks/get`, `events/poll` |
| Asking the human | Standard server→client `elicitation/create`; the pending request is also saved so a reconnecting UI can show it again | `input_required` + `inputRequests`, answered by `tasks/update` |
| Agents calling agents | Sub-agents are MCP servers too; their progress is forwarded up the chain | Not attempted |
| UI | No bundled UI: `/api/events/{thread}` SSE replays history, progress and the pending elicitation from those resources | `src/gateway.ts` + `ui/` |
| Crash | The run is a goroutine; history persists, but an in-flight run dies with the process (no resume code found) | pi-durable resumes it; task state is derived from storage |

So nanobot's answer to "can an agent stream over MCP?" is the same as ours: use a standard channel and put a
private payload in it. Its channel (`notifications/progress`) only works for synchronous calls under the 2026 spec;
moving it to Tasks would lose streaming unless something like Events carries it.

discobot and discobox (checked earlier) do not do this: discobot's agent is an MCP *client* served over its own
HTTP + SSE API, and discobox only parses MCP `tools/call` in its credential proxy.
