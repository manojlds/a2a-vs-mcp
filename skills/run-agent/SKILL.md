---
name: run-agent
description: When to hand a job to this server's durable agent through the run_agent tool, and how to follow it to the end
---

# Running the durable agent

This server runs a durable agent behind one tool, `run_agent`. Hand it a job
when the job takes several steps or a long time, may need the user's approval
partway through, or must survive a restart. Do short lookups yourself.

## Starting and continuing

- Call `run_agent` with `{ "goal": "..." }`. Declare the
  `io.modelcontextprotocol/tasks` extension, so the call returns a task at
  once instead of blocking until the agent finishes.
- Each call is one turn. To continue the same conversation, pass the same
  `contextId` on every call (for example your thread id). The agent keeps
  what was said under that id. Without a `contextId`, every call starts a
  new conversation.
- If the user wants to review the result first, say so in the goal (for
  example "... and confirm before publishing").

## Following the task

1. Send `subscriptions/listen` with the `taskId`. The server pushes
   `notifications/tasks` with the whole task each time it changes. If the
   acknowledgement leaves your task id out, poll `tasks/get` at the returned
   `pollIntervalMs` instead.
2. `statusMessage` shows the agent's current step.
3. On `input_required`, show the user the question in `inputRequests` and
   send their answer with `tasks/update`, under the same key.
4. On `completed`, the result is the agent's answer. `tasks/cancel` stops a
   task early.
5. Work survives server restarts: keep the `taskId` and listen or poll again.
