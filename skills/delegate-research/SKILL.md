---
name: delegate-research
description: How to hand a research job to this server's durable agent and follow it to completion
---

# Delegating research to the durable agent

This server runs a durable research agent behind the `run_agent` tool.

1. Call `run_agent` with `{ "goal": "<what to research>" }`. Declare the
   `io.modelcontextprotocol/tasks` extension so the call returns a task
   instead of blocking. Pass a `contextId` to continue an earlier conversation.
2. Poll `tasks/get` at the returned `pollIntervalMs`. `statusMessage` shows the
   agent's current step.
3. If the status becomes `input_required`, show the user the question in
   `inputRequests` and send their answer with `tasks/update`.
4. Prefer subscribing to the `agent.task.updated` event (Events extension,
   `events/stream`) over tight polling when you follow many tasks.
5. Work survives server restarts: keep the `taskId` and keep polling.

Ask for approval in the goal (for example "... and confirm before publishing")
when the user wants to review the result first.
