# a2a-vs-mcp

One durable agent, served two ways, with the same scenarios run against both:

- **MCP**, protocol revision 2026-07-28: the agent runs *inside* MCP as a task-returning tool. It uses the
  extensions `io.modelcontextprotocol/tasks`, `io.modelcontextprotocol/skills` and `io.modelcontextprotocol/events`.
- **A2A 1.0**: the agent is a remote peer with an Agent Card, streaming, input-required and push notifications.

The agent is built on [pi-durable](https://www.npmjs.com/package/@earendil-works/pi-durable) 1.7.0. It researches a
topic in steps, can park durably to ask a human, and survives `kill -9`. It runs on **OpenCode Go `hy4-flash-free`** by default
(free tier). Tests and `pnpm demo` scenarios can run fully offline on a scripted faux model.

**Findings: [docs/comparison.md](docs/comparison.md).**

## Chat UI

```bash
pnpm install --ignore-scripts
pnpm start                # builds the UI, serves everything on http://127.0.0.1:4410
```

Pick the **MCP** or **A2A** agent in the sidebar and chat. The right-hand **Wire** panel shows every protocol frame
the conversation produced (click one for the raw JSON). **Discovery** shows how a client finds the agent:
`server/discover` + `tools/list` + `skills/list` for MCP, the Agent Card for A2A. When the agent asks for approval, a
question card appears; MCP answers it with `tasks/update`, A2A with a follow-up message on the same task.

The UI's backend (`src/gateway.ts`) is an ordinary MCP host and A2A client of the same server, so everything you see
went over the real protocols. For UI development: `pnpm serve` plus `pnpm ui:dev` (Vite on :4409, proxying `/api`).

Model: put `OPENCODE_API_KEY=...` in `.env` (gitignored; the scripts load it with `--env-file-if-exists`).

## Run the scenarios

```bash
pnpm demo                 # all scenarios, offline (faux model); spawns and kills its own server on :4410
pnpm demo crash events    # pick scenarios: discovery long input cancel crash crash-input events
pnpm serve                # just the server: MCP at /mcp, A2A card at /.well-known/agent-card.json
pnpm test                 # end-to-end, offline
pnpm check                # tsc
```

| Variable | Effect |
|---|---|
| `AGENT_MODEL` | `opencode-go/hy4-flash-free` (default), any `opencode-go/<id>`, `anthropic/<id>` (needs `ANTHROPIC_API_KEY`), or `faux` (offline, scripted) |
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
7. **Updates without holding the call**: MCP Events `events/stream` vs A2A push webhooks.

## Layout

| File | What |
|---|---|
| `src/agent.ts` | The pi-durable agent and a protocol-neutral runtime: `start`, `state`, `follow`, `answer`, `cancel`. Run state is derived from storage |
| `src/mcp.ts` | MCP adapter: `run_agent` tool, hand-rolled 2026-07-28 Tasks receiver, SDK Skills, hand-rolled Events |
| `src/a2a.ts` | A2A adapter: executor, `node:sqlite` TaskStore, Agent Card, push, boot reconciliation |
| `src/server.ts` | One process hosting both, plus the UI. pi-durable storage has a single writer |
| `src/gateway.ts` | The UI backend: drives both protocols and records the wire |
| `ui/` | React chat UI (Vite) |
| `src/clients/*` | MCP host (ext-tasks requester, SkillsClient, raw Events stream) and A2A client (SDK, push receiver) |
| `skills/` | The skill served over MCP |
