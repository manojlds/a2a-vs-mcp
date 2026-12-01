# a2a-vs-mcp

One durable agent, served two ways, with the same scenarios run against both:

- **MCP**, protocol revision 2026-07-28: the agent runs *inside* MCP as a task-returning tool. It uses the
  extensions `io.modelcontextprotocol/tasks`, `io.modelcontextprotocol/skills` and `io.modelcontextprotocol/events`.
- **A2A 1.0**: the agent is a remote peer with an Agent Card, streaming, input-required and push notifications.

A second agent, the **orchestrator**, calls the first one over each protocol: agent to agent. Its `delegate` tool
starts a task on the research agent and parks durably until it finishes or asks a question; the question goes to the
orchestrator's own human and the answer back down.

Its result comes back as a widget on each side: an **MCP App** (`io.modelcontextprotocol/ui`, an HTML View in a
sandboxed iframe) and **A2UI 1.0** (the A2UI A2A extension, native components from a catalog the client chose).

The agent is built on [pi-durable](https://www.npmjs.com/package/@earendil-works/pi-durable) 1.7.0. It researches a
topic in steps, can park durably to ask a human, and survives `kill -9`. It runs on **OpenCode Go `hy4-flash`** by default
(free tier). Tests and `pnpm demo` scenarios can run fully offline on a scripted faux model.

**Findings: [docs/comparison.md](docs/comparison.md).**

## Chat UI

```bash
pnpm install --ignore-scripts
pnpm start                # builds the UI, serves everything on http://127.0.0.1:4410
```

Pick the **MCP** or **A2A** agent in the sidebar and chat. The two **Orchestrator** agents are agents you talk to
that delegate to the research agent; their wire panel shows the calls between the two agents. The right-hand **Wire** panel shows every protocol frame
the conversation produced (click one for the raw JSON). **Discovery** shows how a client finds the agent:
`server/discover` + `tools/list` + `skills/list` for MCP, the Agent Card for A2A. When the agent asks for approval, a
question card appears; MCP answers it with `tasks/update`, A2A with a follow-up message on the same task.

When the agent finishes it shows a report card. On MCP it is the server's MCP App View (`ui://research/report.html`)
in a sandboxed iframe: its next-step buttons send `ui/message`, and 👍/👎 call the app-only `rate_report` tool through
the host. On A2A it is an A2UI surface rendered by `@a2ui/react`; a button click goes back to the agent as an A2UI
action in a DataPart. The host ↔ View postMessage frames appear on the wire too.

The UI's backend (`src/gateway.ts`) is an ordinary MCP host and A2A client of the same server, so everything you see
went over the real protocols. For UI development: `pnpm serve` plus `pnpm ui:dev` (Vite on :4409, proxying `/api`).

Model: put `OPENCODE_API_KEY=...` in `.env` (gitignored; the scripts load it with `--env-file-if-exists`).

## Run the scenarios

```bash
pnpm demo                 # all scenarios, offline (faux model); spawns and kills its own server on :4410
pnpm demo crash events    # pick scenarios: discovery long input cancel crash crash-input events widgets
pnpm serve                # just the server: MCP at /mcp, A2A card at /.well-known/agent-card.json
pnpm test                 # end-to-end, offline
pnpm check                # tsc
```

| Variable | Effect |
|---|---|
| `AGENT_MODEL` | `opencode-go/hy4-flash` (default), any `opencode-go/<id>`, `anthropic/<id>` (needs `ANTHROPIC_API_KEY`), or `faux` (offline, scripted) |
| `AGENT_STEP_MS` | Length of each research step (default 400) |
| `A2A_NO_RECONCILE=1` | Turn off A2A boot reconciliation, to watch A2A tasks stay WORKING after a crash |
| `PORT`, `DATA_DIR` | For `pnpm serve` (defaults 4410, `./data`) |

## Scenarios (`src/demo.ts`)

1. **Discovery**: MCP `server/discover` + tools + skills (digest-verified read) vs the A2A Agent Card.
2. **Long task with progress**: MCP task polling (`statusMessage`) vs an A2A SSE stream.
3. **Human in the loop**: MCP `input_required` → `tasks/update` vs A2A `INPUT_REQUIRED` → a follow-up message.
4. **Cancel**: `tasks/cancel` vs `CancelTask`.
5. **Crash mid-run**: SIGKILL the server, restart, both tasks finish.
6. **Crash while waiting for a human**: SIGKILL, restart, answer, both finish.
7. **Updates without holding the call**: MCP `subscriptions/listen` → `notifications/tasks` (standard) and this
   server's own `events/stream` event vs A2A push webhooks.
8. **Widgets**: the MCP App resource and `structuredContent` vs the A2UI artifact, checked with the A2UI processor.
9. **Agent to agent** (`agents`): the orchestrator delegates over each protocol. The research agent's question is
   relayed to the orchestrator's human and the answer passed down; cancelling the orchestrator cancels the remote
   task; a `kill -9` while it waits, and after the restart it follows the remote task again and finishes.

## Layout

| File | What |
|---|---|
| `src/agent.ts` | The pi-durable agent and a protocol-neutral runtime: `start`, `state`, `follow`, `answer`, `cancel`. Run state is derived from storage |
| `src/mcp.ts` | MCP adapter: `run_agent` tool, hand-rolled 2026-07-28 Tasks receiver, SDK Skills, hand-rolled Events |
| `src/a2a.ts` | A2A adapter: executor, `node:sqlite` TaskStore, Agent Card, push, boot reconciliation |
| `src/a2ui.ts` | A2UI 1.0 over A2A: the report as a surface, renderer capabilities, incoming actions |
| `src/views/report-app.html` | The MCP App View, speaking raw JSON-RPC over postMessage (no SDK) |
| `src/server.ts` | One process hosting both, plus the UI. pi-durable storage has a single writer |
| `src/orchestrator.ts` | The calling agent: `delegate` / `answer_delegate` tools that park on a remote MCP or A2A task, the `delegations` table, re-follow at boot, cascading cancel |
| `src/gateway.ts` | The UI backend: drives both protocols and the orchestrators, and records the wire |
| `ui/` | React chat UI (Vite); `ui/widgets.tsx` hosts MCP App Views (AppBridge) and renders A2UI |
| `src/clients/*` | MCP host (ext-tasks requester, SkillsClient, raw Events stream) and A2A client (SDK, push receiver) |
| `skills/` | The skill served over MCP |
