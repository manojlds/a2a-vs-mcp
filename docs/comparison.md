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
| Status updates | Standard push: `subscriptions/listen` with `taskIds`, then `notifications/tasks` with the full task on every change (`statusMessage`, `inputRequests`, `result`). Or poll `tasks/get`. `notifications/progress` is forbidden on tasks (*spec*); sync (non-task) calls get it | Native: status updates on the SSE stream, `SubscribeToTask` to re-attach |
| Asking the human | `input_required` + `inputRequests` (elicitation with a JSON Schema form) → `tasks/update {inputResponses}` | `TASK_STATE_INPUT_REQUIRED` + an agent message (text here; structured parts need a convention both sides agree on) → a follow-up message on the same `taskId` |
| Sync alternative | MRTR: the tool returns `input_required`, the client retries with `inputResponses` + signed `requestState` | Blocking `SendMessage` returns the task in `INPUT_REQUIRED`; same follow-up |
| Cancel | `tasks/cancel` (ack only; cooperative) | `CancelTask` (blocks until the executor publishes `CANCELED`) |
| Updates while disconnected | No webhook for tasks; the Tasks SEP (1686) left task-completion webhooks as future work, and the Tasks and Events working group owns them but hasn't specified them yet. Events has webhooks (`events/subscribe`), and a server can define its own task event, but the Events docs say to use Tasks for "a long-running operation it started itself" | Push notifications: per-task webhook config, every status/artifact event POSTed |
| Server restart, client side | Nothing to redo: the 2026 core is stateless, `tasks/get` with the old `taskId` just works | Client re-resolves the card and keeps using `GetTask`; works because task records are in a durable store |
| Server restart, server side | Task state is *derived* from the agent's durable storage: zero extra code | SDK keeps task records but runs execution on an in-process bus. Without reconcile glue a task left `WORKING` stays `WORKING` forever (try `A2A_NO_RECONCILE=1 pnpm demo crash`) |
| "Skills" | Instructions + files for the *client's* model, served as resources with per-file SHA-256 digests; the SDK verifies them (`verified=true`) | Advertisement of what the *remote* agent can do; no content is shipped |
| Transports | Streamable HTTP, stdio | JSON-RPC, HTTP+JSON (REST), gRPC from one handler |
| Rendering the result | MCP Apps: the tool points at a `ui://` HTML View; the host runs it in a sandboxed iframe and hands it the result | A2UI (an A2A extension): the agent sends a JSON component tree; the client renders it with its own native widgets |

## Streaming the answer

- **A2A: yes, natively.** `SendStreamingMessage` is an SSE stream. The answer arrives as `artifactUpdate` chunks
  (`append: true`), and the final text replaces them (`append: false, lastChunk: true`). Progress comes as
  `statusUpdate`s on the same stream.
- **MCP: status yes, answer text no.** `notifications/tasks` pushes every status change with the full task, so
  progress messages, questions and the final result all arrive without polling. But a task's result exists only once
  it completes, and the Tasks spec forbids `notifications/progress` on tasks. A *synchronous* `tools/call` may send `notifications/progress` (a message string,
  not content). To stream text anyway, this server adds a non-standard `partial` field to its own Events event type
  (`agent.task.updated`), which the client reads over `events/stream`. It works, but no other MCP client will know to
  look for it.

## Widgets: MCP Apps vs A2UI

The same report, `{title, findings, nextSteps}` from the agent's `present_report` tool, rendered on both sides.

| | MCP Apps (`io.modelcontextprotocol/ui`) | A2UI 1.0 over A2A |
|---|---|---|
| What crosses the wire | HTML + script, once, as a resource (`text/html;profile=mcp-app`); then the data as `structuredContent` | JSON only: `createSurface`, `updateComponents`, `updateDataModel` in a DataPart (`application/a2ui+json`) |
| How a client finds it | `tools/list`: `run_agent._meta.ui.resourceUri`; the host declares the extension with its MIME types | Agent Card `capabilities.extensions` lists the catalogs; the client offers `a2uiRendererCapabilities` on each message and the `X-A2A-Extensions` header |
| Who draws it | The server's code, in a sandboxed iframe (`sandbox="allow-scripts"`) | The client's components, from a catalog the client chose (here the basic catalog, via `@a2ui/react`) |
| Look and feel | Whatever the server ships; it matches the host only if it reads `hostContext` styles | The host's own, through `--a2ui-*` CSS variables, but the host has to do it: the default theme follows the OS colour scheme, so in dark mode it drew a black card inside this light-only page until the widget got `a2ui-light` and the variables were mapped to this palette |
| Freedom | Anything a web page can do: charts, editors, maps | Only what the catalog has; anything else needs a custom catalog both sides agree on |
| User acts | `ui/message` (send a chat message as the user), `tools/call` (through the host, which can approve) | An action event (`{name, context}`) sent to the agent as an A2A message (what this repo uses), a local client function, or a typed `callAgentFunction` on the agent |
| Calls that skip the chat turn | `tools/call` through the host; `_meta.ui.visibility: ["app"]` hides the tool from the model (here `rate_report`) | `callAgentFunction` / `agentFunctionResponse` (A2UI 1.0); functions default to renderer-only callers |
| Protocol in between | JSON-RPC over postMessage between host page and View: `ui/initialize`, `tool-input`, `tool-result`, `size-changed` | None: the renderer is a library in the client |
| Safety story | Sandboxed iframe, CSP the server declares, host mediates every tool call | No code runs at all; the processor validates every message against the catalog schema (it caught non-identifier component ids here) |
| Without a capable client | The tool still returns text content; the View is optional | The agent must not send A2UI; it falls back to text |
| Code here | View: 100 lines of HTML, no SDK. Host: ~50 lines with the SDK's `AppBridge` | Agent: ~50 lines building the surface. Client: ~25 lines with `MessageProcessor` and `A2uiSurface` |

Takeaway: they answer different questions. MCP Apps lets a server ship a real application into the chat and keep its
look; A2UI lets an agent describe UI that the client draws as its own, with nothing executable crossing a trust
boundary. For a remote agent you don't control, A2UI's model is the safer one; for a tool vendor that wants its own
interface inside every host, MCP Apps is the stronger one. A2UI is transport-agnostic, so nothing stops an MCP server
returning A2UI too. Both can call back without a chat turn: MCP Apps through the host (which can hide the tool from the
model), A2UI with typed function calls.

## Agent to agent: one agent calling the other

`src/orchestrator.ts` is a second Pi Durable agent that delegates to the research agent, once over each protocol.
The calling side is where the two protocols differ most for agents, and where neither does much.

| | MCP | A2A |
|---|---|---|
| Start | `tools/call run_agent` → task | `SendMessage` (`returnImmediately`) → task |
| Follow | `tasks/get`, then `subscriptions/listen` | `GetTask`, then `SubscribeToTask` |
| Same conversation across delegations | `run_agent`'s own `contextId` argument (a convention) | The `contextId` the server assigned, sent back on the next message |
| The callee's question | Elicitation under a key, with a schema; answer under that key with `tasks/update` | Text in the status message, no id; answer with a message on the `taskId` |
| Right after answering | The task moves on; the old key is gone | The reply still says `INPUT_REQUIRED` with the same text; the caller has to tell the old question from a new one itself (this repo compares the text) |
| Answer streaming to the caller | No (status only) | Yes: `artifactUpdate` chunks on the subscription |
| Callee talking to the caller first | Not possible: MCP is client → server; the callee can only ask inside its own task | Possible if the caller also serves A2A (not built here) |
| Caller code | ≈ 65 lines | ≈ 85 lines |

What neither protocol does for the caller, and this repo had to write once for both:

- **Remember what a parked call waits on.** The `delegations` table maps each parked tool call to its remote task.
  A protocol task id is just a string to the caller; keeping it is the caller's job.
- **Follow it again after a restart.** At boot the orchestrator re-follows every unsettled delegation and wakes the
  parked call with a durable signal when the remote task settles.
- **Cancel down the chain.** The `delegate` tool's `cancel` hook sends `tasks/cancel` / `CancelTask` when the
  orchestrator's run is aborted. Neither protocol links a task to the task that started it.
- **Start at most once.** The remote task id is memoised in the tool call. A crash between the start and the memo
  would start a second remote task: neither start call carries an idempotency key here.

## What it took (lines are rough)

| Piece | MCP | A2A |
|---|---|---|
| Task lifecycle server side | Hand-rolled: `ext-tasks` 0.2.3 has no 2026-07-28 receiver. `tasks/get`, `tasks/update`, `tasks/cancel` ≈ 60 lines | SDK: `AgentExecutor` ≈ 40 lines, plus a `node:sqlite` `TaskStore` ≈ 35 lines |
| Task client | `ext-tasks` requester works, but the SDK `Client` throws on `resultType:"task"`, so the host must provide a raw HTTP dispatcher | SDK client works directly |
| Crash recovery | Free (state derived from pi-durable) | Boot reconciliation that re-follows unfinished runs and writes their states and pushes ≈ 25 lines |
| Human in the loop | Map `inputRequests` keys to the parked tool's task id | Store the run ref in `Task.metadata`; follow-up message → signal |
| Events / push | Events extension fully hand-rolled (no SDK support): `events/list`, `events/poll`, `events/stream` ≈ 70 lines. Task status notifications (`subscriptions/listen` + `notifications/tasks`) served in front of the SDK ≈ 60 lines | SDK push sender + store: configuration only |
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
- `createMcpHandler` serves `subscriptions/listen` itself, before any handler you register, and its filter only
  knows the core list-changed types: a request for `taskIds` is acknowledged with `{}` and closed. This repo answers
  task subscriptions in front of it (`listenTasks` in `src/mcp.ts`, routed in `src/server.ts`).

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
   progress and answers, push notifications for disconnected callers, and a public card for discovery. With one agent
   calling another, both protocols worked and took about the same caller code; MCP's keyed, typed questions were the
   cleaner half, A2A's conversation ids and streamed answers the other.
3. **MCP's gaps for agents are streamed answers and "call me back":** task status is pushed in the standard way
   (`notifications/tasks`), but there is no way to stream partial result content on a task and no task webhook for a
   disconnected client. Events can carry either as a server's own event type (this repo streams answer text that
   way), but no other client will know to look. The SDK doesn't serve task notifications yet either.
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
