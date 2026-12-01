// A second agent that calls the research agent: agent to agent, once over MCP and once over A2A.
//
// The orchestrator is the same Pi Durable runtime with different tools. Its `delegate` tool starts a task on the
// research agent and parks durably until that task finishes or asks a question; the host follows the remote task and
// wakes the tool with a signal. A question goes back to the orchestrator's model, which answers it from the user's
// request or asks its own human (`ask_human`), then sends the answer down with `answer_delegate`.
//
// What the protocols don't do for a calling agent, this file does: remember which remote task each parked tool call
// waits on (the `delegations` table), follow it again after a restart, and cancel it when the caller is cancelled.
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { fauxAssistantMessage, fauxToolCall, type FauxResponseFactory } from "@earendil-works/pi-ai/providers/faux";
import { obj, str } from "@earendil-works/pi-schema";
import { defineExtension, defineSignal, defineTool, section, type TaskId, type ToolExecutionApi } from "@earendil-works/pi-durable";
import { SendMessageRequest, TaskState, taskStateToJSON, type Task } from "@a2a-js/sdk";
import {
  ClientFactory, ClientFactoryOptions, DefaultAgentCardResolver, JsonRpcTransportFactory, type Client as A2aClient,
} from "@a2a-js/sdk/client";
import { askHuman, openAgent, textOf, type AgentRuntime, type Msg, type Role } from "./agent.ts";
import { rpc, type Tap } from "./clients/mcp-client.ts";
import { tapFetch } from "./clients/tap-fetch.ts";
import type { AdapterDb } from "./store.ts";

export type Via = "mcp" | "a2a";
/** The remote task a parked tool call waits on. */
type Handle = { via: Via; taskId: string; contextId: string };
/** Why a parked tool call wakes: the remote task finished, or it is waiting for an answer. */
type Settled = { status: "completed" | "failed" | "cancelled" | "input_required"; text: string; key: string; task: string };

const RemoteSettled = defineSignal({
  name: "orchestrator.remote-settled", version: 1, schema: obj({ status: str(), text: str(), key: str(), task: str() }),
});
const WAIT_MS = 24 * 3600_000;
const pause = (ms: number) => new Promise((r) => setTimeout(r, ms));

// ---------- the remote agent, over each protocol ----------

type Follow = { settled: Promise<Settled>; stop: () => void };
interface RemoteAgent {
  label: string;
  start(goal: string, conversationId: number, priorContextId: string | undefined): Promise<Handle>;
  reply(h: Handle, key: string, text: string, conversationId: number): Promise<void>;
  cancel(h: Handle, conversationId: number): Promise<void>;
  /** Follow until the task is terminal or asks a question other than `ignoreKey` (the one just answered). */
  follow(h: Handle, conversationId: number, onLive: (status: string, message: string) => void, ignoreKey?: string): Follow;
}

/** MCP: tools/call returns a task; subscriptions/listen pushes its status; tasks/update answers; tasks/cancel stops. */
function mcpRemote(base: string, tapOf: (conv: number) => Tap): RemoteAgent {
  const url = `${base}/mcp`;
  const settledOf = (t: any): Settled | undefined => {
    const task = String(t.taskId ?? "");
    if (t.status === "completed") {
      const text = (t.result?.content ?? []).map((c: any) => c.text ?? "").join("");
      return { status: t.result?.isError ? "failed" : "completed", text, key: "", task };
    }
    if (t.status === "input_required") {
      const key = Object.keys(t.inputRequests ?? {})[0] ?? "";
      return { status: "input_required", text: String(t.inputRequests?.[key]?.params?.message ?? "Input required"), key, task };
    }
    if (t.status === "failed") return { status: "failed", text: String(t.error?.message ?? t.statusMessage ?? "failed"), key: "", task };
    if (t.status === "cancelled") return { status: "cancelled", text: "", key: "", task };
    return undefined;
  };
  return {
    label: "MCP",
    async start(goal, conv) {
      // contextId is run_agent's own argument (MCP has no conversation id): one orchestrator conversation, one remote one.
      const contextId = `orchestrator-${conv}`;
      const r: any = await rpc(url, { method: "tools/call", params: { name: "run_agent", arguments: { goal, contextId } } }, { tap: tapOf(conv) });
      if (r.kind === "error") throw new Error(r.error.message);
      if (r.result?.resultType !== "task") throw new Error("run_agent did not return a task");
      return { via: "mcp", taskId: r.result.taskId, contextId };
    },
    async reply(h, key, text, conv) {
      await rpc(url, { method: "tasks/update", params: { taskId: h.taskId, inputResponses: { [key]: { action: "accept", content: { answer: text } } } } }, { tap: tapOf(conv) });
    },
    async cancel(h, conv) { await rpc(url, { method: "tasks/cancel", params: { taskId: h.taskId } }, { tap: tapOf(conv) }); },
    follow(h, conv, onLive, ignoreKey) {
      let stopped = false;
      let ac: AbortController | undefined;
      const settled = new Promise<Settled>((resolve) => {
        const check = (t: any) => {
          const s = settledOf(t);
          if (s && !(s.status === "input_required" && s.key === ignoreKey)) { resolve(s); return true; }
          onLive(String(t.status ?? "working"), String(t.statusMessage ?? ""));
          return false;
        };
        void (async () => {
          while (!stopped) {
            try {
              const g: any = await rpc(url, { method: "tasks/get", params: { taskId: h.taskId } }, { tap: tapOf(conv) });
              if (g.kind === "result" && check({ taskId: h.taskId, ...g.result })) return;
              let done = false;
              ac = new AbortController();
              await rpc(url, { method: "subscriptions/listen", params: { notifications: { taskIds: [h.taskId] } } }, {
                tap: tapOf(conv), signal: ac.signal,
                onNotification: (n) => {
                  if (n.method !== "notifications/tasks" || n.params?.taskId !== h.taskId) return;
                  if (check(n.params)) { done = true; ac!.abort(); }
                },
              });
              if (done) return;
            } catch { /* server down or stream cut: try again */ }
            if (!stopped) await pause(1000); // the stream ended without settling (restart, or no push): read again
          }
        })();
      });
      return { settled, stop: () => { stopped = true; ac?.abort(); } };
    },
  };
}

const partsText = (parts: any[] | undefined) => (parts ?? []).flatMap((p) => p.content?.$case === "text" ? [p.content.value] : []).join("");

/** A2A: SendMessage starts a task; SubscribeToTask streams it; a message on the task answers; CancelTask stops. */
function a2aRemote(base: string, tapOf: (conv: number) => Tap): RemoteAgent {
  const clients = new Map<number, Promise<A2aClient>>();
  const clientFor = (conv: number) => {
    let c = clients.get(conv);
    if (!c) {
      const f = tapFetch(tapOf(conv));
      c = new ClientFactory(ClientFactoryOptions.createFrom(ClientFactoryOptions.default, {
        transports: [new JsonRpcTransportFactory({ fetchImpl: f })],
        cardResolver: new DefaultAgentCardResolver({ fetchImpl: f } as any),
        preferredTransports: ["JSONRPC"],
      })).createFromUrl(`${base}/`);
      c.catch(() => clients.delete(conv)); // not up yet: try again next time
      clients.set(conv, c);
    }
    return c;
  };
  const send = async (conv: number, text: string, ids: { taskId?: string; contextId?: string }) => {
    const req = SendMessageRequest.fromJSON({
      message: { messageId: crypto.randomUUID(), role: "ROLE_USER", parts: [{ text, mediaType: "text/plain" }], ...ids },
      configuration: { acceptedOutputModes: ["text/plain"], returnImmediately: true, historyLength: 0 },
    });
    return (await (await clientFor(conv)).sendMessage(req)) as unknown as Task;
  };
  const settledOf = (t: Task): Settled | undefined => {
    const state = t.status?.state;
    const task = t.id;
    if (state === TaskState.TASK_STATE_COMPLETED) {
      const text = (t.artifacts ?? []).map((a) => partsText(a.parts)).join("");
      return { status: "completed", text, key: "", task };
    }
    // A2A has no id for the question; its text is the key, so the one just answered isn't mistaken for a new one.
    if (state === TaskState.TASK_STATE_INPUT_REQUIRED) {
      const text = partsText(t.status?.message?.parts) || "Input required";
      return { status: "input_required", text, key: text, task };
    }
    if (state === TaskState.TASK_STATE_FAILED || state === TaskState.TASK_STATE_REJECTED) {
      return { status: "failed", text: partsText(t.status?.message?.parts) || "failed", key: "", task };
    }
    if (state === TaskState.TASK_STATE_CANCELED) return { status: "cancelled", text: "", key: "", task };
    return undefined;
  };
  return {
    label: "A2A",
    async start(goal, conv, priorContextId) {
      // A2A has conversations built in: reuse the contextId the server gave this orchestrator conversation before.
      const t = await send(conv, goal, priorContextId ? { contextId: priorContextId } : {});
      return { via: "a2a", taskId: t.id, contextId: t.contextId };
    },
    async reply(h, _key, text, conv) { await send(conv, text, { taskId: h.taskId, contextId: h.contextId }); },
    async cancel(h, conv) { await (await clientFor(conv)).cancelTask({ tenant: "", id: h.taskId, metadata: undefined }); },
    follow(h, conv, onLive, ignoreKey) {
      let stopped = false;
      const settled = new Promise<Settled>((resolve) => {
        const check = (t: Task) => {
          const s = settledOf(t);
          if (s && !(s.status === "input_required" && s.key === ignoreKey)) { resolve(s); return true; }
          onLive(taskStateToJSON(t.status?.state ?? TaskState.TASK_STATE_WORKING), partsText(t.status?.message?.parts));
          return false;
        };
        void (async () => {
          while (!stopped) {
            try {
              const client = await clientFor(conv);
              const get = () => client.getTask({ tenant: "", id: h.taskId, historyLength: 0 });
              if (check(await get())) return;
              for await (const ev of client.resubscribeTask({ tenant: "", id: h.taskId })) {
                if (stopped) return;
                const p = ev.payload;
                if (p?.$case !== "statusUpdate") continue;
                const state = p.value.status?.state;
                const settles = state !== TaskState.TASK_STATE_WORKING && state !== TaskState.TASK_STATE_SUBMITTED;
                if (settles) { if (check(await get())) return; } // read the whole task: the answer is in its artifacts
                else onLive(taskStateToJSON(state!), partsText(p.value.status?.message?.parts));
              }
            } catch { /* server down or stream cut: try again */ }
            if (!stopped) await pause(1000);
          }
        })();
      });
      return { settled, stop: () => { stopped = true; } };
    },
  };
}

// ---------- the orchestrator agent ----------

const ROLE_TEXT = [
  "You are an assistant that works with a remote research agent. You don't research anything yourself.",
  "For every request to research, look into, check or review something, call `delegate` with the user's request as the",
  "goal, word for word, including any request to confirm or approve. `delegate` waits until the research agent",
  "finishes or asks a question.",
  "When the research agent asks a question: if the user's own message already answers it, call `answer_delegate` with",
  "that answer. Otherwise ask the user with `ask_human`, then pass their answer on with `answer_delegate`. Never invent",
  "an approval.",
  "When it finishes, give the user its answer in a few sentences, and say it came from the research agent.",
  "For ordinary chat, just answer. Keep answers short; use Markdown.",
].join("\n");

/** The scripted model: delegate, relay the question to the human, pass the answer down, report back. */
const decide: FauxResponseFactory = (t) => {
  const messages = t.messages as unknown as Msg[];
  const lastUser = messages.findLastIndex((m) => m.role === "user");
  const goal = textOf(messages[lastUser]?.content);
  const results = messages.slice(lastUser + 1).filter((m) => m.role === "toolResult");
  const last = results.at(-1);
  if (!last) return fauxAssistantMessage([fauxToolCall("delegate", { goal })], { stopReason: "toolUse" });
  const text = textOf(last.content);
  if (last.toolName === "ask_human") {
    return fauxAssistantMessage([fauxToolCall("answer_delegate", { answer: text })], { stopReason: "toolUse" });
  }
  if (text.startsWith("status: input_required")) {
    const question = text.match(/"([^]*)"/)?.[1] ?? "The research agent needs an answer.";
    return fauxAssistantMessage([fauxToolCall("ask_human", { question: `The research agent asks: ${question}` })], { stopReason: "toolUse" });
  }
  const [status, , ...body] = text.split("\n");
  return fauxAssistantMessage(`${status === "status: completed" ? "The research agent says" : `The delegated task ended (${status.slice(8)})`}: ${body.join(" ").trim()}`);
};

export type Orchestrator = Awaited<ReturnType<typeof openOrchestrator>>;

export async function openOrchestrator(opts: { via: Via; dbPath: string; db: AdapterDb; base: string }) {
  const { via, db } = opts;
  db.exec(`create table if not exists delegations(
    via text not null, tool_task_id integer not null, conversation_id integer not null,
    remote_task_id text not null, context_id text not null, status text not null, message text not null default '',
    question_key text not null default '', answered_key text not null default '', settled integer not null default 0,
    primary key(via, tool_task_id))`);
  type Row = { tool_task_id: number; conversation_id: number; remote_task_id: string; context_id: string; status: string;
    message: string; question_key: string; answered_key: string; settled: number };

  const taps = new Map<number, Tap>();
  const tapOf = (conv: number): Tap => (frame) => taps.get(conv)?.(frame);
  const remote = via === "mcp" ? mcpRemote(opts.base, tapOf) : a2aRemote(opts.base, tapOf);
  const following = new Map<number, () => void>();
  let runtime!: AgentRuntime;

  const upsert = db.prepare(`insert into delegations(via, tool_task_id, conversation_id, remote_task_id, context_id, status, answered_key)
    values (?, ?, ?, ?, ?, 'working', ?) on conflict(via, tool_task_id) do nothing`);
  const setLive = db.prepare("update delegations set status = ?, message = ? where via = ? and tool_task_id = ?");
  const setSettled = db.prepare("update delegations set status = ?, message = ?, question_key = ?, settled = 1 where via = ? and tool_task_id = ?");
  const byTool = db.prepare("select * from delegations where via = ? and tool_task_id = ?");
  const latest = db.prepare("select * from delegations where via = ? and conversation_id = ? order by rowid desc limit 1");
  const open = db.prepare("select * from delegations where via = ? and settled = 0");

  /** Follow the remote task a parked tool call waits on, and wake the call when it settles. */
  function watch(toolTaskId: number, conv: number, h: Handle, ignoreKey = "") {
    upsert.run(via, toolTaskId, conv, h.taskId, h.contextId, ignoreKey);
    if (following.has(toolTaskId)) return;
    const f = remote.follow(h, conv, (status, message) => setLive.run(status, message, via, toolTaskId), ignoreKey || undefined);
    following.set(toolTaskId, f.stop);
    void f.settled.then(async (s) => {
      following.delete(toolTaskId);
      await runtime.harness.signal(toolTaskId as TaskId, RemoteSettled, "settled", s, ctx);
      setSettled.run(s.status, s.text, s.key, via, toolTaskId); // after the signal is stored, so a crash between follows again
    }).catch((e) => console.error("[orchestrator] wake", e));
  }

  const park = async (api: ToolExecutionApi, h: Handle) => {
    await api.details({ via, task: h.taskId }, ctx);
    return { kind: "sleep" as const, signals: [RemoteSettled.key("settled")], checkpoint: h, until: api.now() + WAIT_MS };
  };
  const woke = (s: Settled) => {
    const who = `the research agent (${remote.label} task ${s.task.slice(0, 8)})`;
    const text = s.status === "completed" ? `${who} finished:\n\n${s.text}`
      : s.status === "input_required" ? `${who} is waiting for an answer to:\n"${s.text}"\nIf the user's request already answers it, call answer_delegate with that answer. Otherwise ask the user with ask_human first, then call answer_delegate with their answer.`
      : s.status === "cancelled" ? `${who} was cancelled.\n` : `${who} failed:\n\n${s.text}`;
    return { output: [{ type: "text" as const, text: `status: ${s.status}\n${text}` }] };
  };
  const stopFollowing = (toolTaskId: number) => { following.get(toolTaskId)?.(); following.delete(toolTaskId); };
  const cancelRemote = async (api: ToolExecutionApi) => { // the caller was cancelled: cancel what it waits on
    stopFollowing(Number(api.taskId));
    const h = api.checkpoint as Handle | undefined;
    if (h) await remote.cancel(h, api.conversationId as number).catch((e) => console.error("[orchestrator] cancel", e));
  };

  const delegate = defineTool({
    name: "delegate",
    description: `Hand a research job to the remote research agent (over ${remote.label}). Waits until it finishes or asks a question.`,
    parameters: obj({ goal: str() }),
    replay: "safe",
    async execute(args, api, c) {
      const s = await api.readSignal(RemoteSettled, "settled", c);
      if (s?.kind === "value") return woke(s.value as Settled);
      if (s?.kind === "expired") return { output: [{ type: "text", text: "status: failed\nThe research agent did not finish in time." }], isError: true };
      const conv = api.conversationId as number;
      // Started at most once: the memo holds the remote task across restarts of this call.
      let h = await api.memo<Handle>("handle", c);
      if (!h) {
        const prior = (latest.get(via, conv) as Row | undefined)?.context_id;
        h = await api.memo<Handle>("handle", await remote.start(args.goal, conv, prior), c);
      }
      watch(Number(api.taskId), conv, h);
      return park(api, h);
    },
    cancel: async (_args, api) => cancelRemote(api),
  });

  const answerDelegate = defineTool({
    name: "answer_delegate",
    description: "Send an answer to the question the research agent is waiting on, then wait until it finishes or asks again.",
    parameters: obj({ answer: str() }),
    replay: "safe",
    async execute(args, api, c) {
      const s = await api.readSignal(RemoteSettled, "settled", c);
      if (s?.kind === "value") return woke(s.value as Settled);
      if (s?.kind === "expired") return { output: [{ type: "text", text: "status: failed\nThe research agent did not finish in time." }], isError: true };
      const conv = api.conversationId as number;
      type Pending = { h: Handle; key: string };
      let p = await api.memo<Pending>("pending", c);
      if (!p) {
        const row = latest.get(via, conv) as Row | undefined;
        if (!row || row.status !== "input_required" || !row.settled) {
          return { output: [{ type: "text", text: "No delegated task is waiting for an answer." }], isError: true };
        }
        p = await api.memo<Pending>("pending", { h: { via, taskId: row.remote_task_id, contextId: row.context_id }, key: row.question_key }, c);
      }
      if (!(await api.memo<boolean>("sent", c))) {
        await remote.reply(p.h, p.key, args.answer, conv);
        await api.memo<boolean>("sent", true, c);
      }
      watch(Number(api.taskId), conv, p.h, p.key);
      return park(api, p.h);
    },
    cancel: async (_args, api) => cancelRemote(api),
  });

  const extension = defineExtension({
    name: "orchestrator",
    tools: [delegate, answerDelegate, askHuman],
    sections: [section("role", () => ROLE_TEXT, { tag: false })],
  });

  const role: Role = {
    extension: extension as unknown as Role["extension"],
    decide,
    describeParked: (slot) => {
      if (slot.name !== "delegate" && slot.name !== "answer_delegate") return undefined;
      const row = byTool.get(via, slot.taskId) as Row | undefined;
      if (!row) return `delegating over ${remote.label}`;
      return `research agent (${remote.label} task ${row.remote_task_id.slice(0, 8)}): ${row.message || row.status}`;
    },
  };

  runtime = await openAgent(opts.dbPath, { role });
  // After a restart: follow again every remote task a parked call still waits on.
  for (const r of open.all(via) as Row[]) {
    watch(r.tool_task_id, r.conversation_id, { via, taskId: r.remote_task_id, contextId: r.context_id }, r.answered_key);
  }

  return {
    via,
    runtime,
    /** Show this conversation's calls to the research agent on a wire panel. */
    setTap: (conv: number, tap: Tap | undefined) => { if (tap) taps.set(conv, tap); else taps.delete(conv); },
    /** The remote tasks this conversation delegated, newest first. */
    delegations: (conv: number) => (db.prepare("select * from delegations where via = ? and conversation_id = ? order by rowid desc")
      .all(via, conv) as Row[]).map((r) => ({ task: r.remote_task_id, status: r.status, settled: !!r.settled })),
    async close() {
      for (const stop of following.values()) stop();
      following.clear();
      await runtime.close();
    },
  };
}
