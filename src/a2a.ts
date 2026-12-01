// A2A 1.0 adapter (@a2a-js/sdk 1.3.0): the same durable agent, exposed as a remote agent with an Agent Card.
//
// The SDK persists *task records* (TaskStore) but runs execution on an in-process event bus. pi-durable already
// resumes the work itself after a crash; `reconcile()` is the glue that reattaches A2A task records to it.
import { randomUUID } from "node:crypto";
import {
  A2A_PROTOCOL_VERSION, Message, StreamResponse, Task, TaskArtifactUpdateEvent, TaskState, TaskStatusUpdateEvent,
  taskStateToJSON, type AgentCard, type ListTasksRequest, type ListTasksResponse,
} from "@a2a-js/sdk";
import {
  AgentEvent, DefaultPushNotificationSender, DefaultRequestHandler, InMemoryPushNotificationStore, RequestContext,
  ServerCallContext, resolveUserScope,
  type AgentExecutionEvent, type AgentExecutor, type ExecutionEventBus, type TaskStore,
} from "@a2a-js/sdk/server";
import { isTerminal, type AgentRuntime, type RunRef, type RunState } from "./agent.ts";
import { A2UI_EXTENSION, A2UI_MIME, BASIC_CATALOG, actionText, reportSurface, wantsA2ui } from "./a2ui.ts";
import type { AdapterDb } from "./store.ts";

const now = () => new Date().toISOString();
const TERMINAL = new Set(["TASK_STATE_COMPLETED", "TASK_STATE_FAILED", "TASK_STATE_CANCELED", "TASK_STATE_REJECTED"]);

// ---------- durable TaskStore on node:sqlite ----------

class SqliteTaskStore implements TaskStore {
  db: AdapterDb;
  constructor(db: AdapterDb) { this.db = db; }
  async save(t: Task, ctx: ServerCallContext) {
    this.db.prepare(`insert into a2a_tasks values (?,?,?,?,?,?) on conflict(tenant, owner, id) do update set
      context_id = excluded.context_id, state = excluded.state, body = excluded.body`)
      .run(ctx.tenant ?? "", resolveUserScope(ctx), t.id, t.contextId,
        t.status ? taskStateToJSON(t.status.state) : null, JSON.stringify(Task.toJSON(t)));
  }
  async load(id: string, ctx: ServerCallContext) {
    const r = this.db.prepare("select body from a2a_tasks where tenant = ? and owner = ? and id = ?")
      .get(ctx.tenant ?? "", resolveUserScope(ctx), id) as { body: string } | undefined;
    return r ? Task.fromJSON(JSON.parse(r.body)) : undefined;
  }
  async list(p: ListTasksRequest, ctx: ServerCallContext): Promise<ListTasksResponse> {
    const rows = this.db.prepare(`select body from a2a_tasks where tenant = ? and owner = ? and (? = '' or context_id = ?)
      order by rowid desc limit ?`).all(ctx.tenant ?? "", resolveUserScope(ctx), p.contextId ?? "", p.contextId ?? "",
      p.pageSize || 50) as { body: string }[];
    const tasks = rows.map((r) => Task.fromJSON(JSON.parse(r.body)));
    return { tasks, nextPageToken: "", pageSize: tasks.length, totalSize: tasks.length };
  }
  /** Every task left mid-flight, across owners: for boot reconciliation. */
  unfinished() {
    return (this.db.prepare("select tenant, owner, body from a2a_tasks").all() as { tenant: string; owner: string; body: string }[])
      .map((r) => ({ ...r, task: Task.fromJSON(JSON.parse(r.body)) }))
      .filter((r) => !TERMINAL.has(taskStateToJSON(r.task.status!.state)) && r.task.status!.state !== TaskState.TASK_STATE_INPUT_REQUIRED);
  }
}

// ---------- mapping agent run state -> A2A events ----------

const agentMessage = (taskId: string, contextId: string, text: string) =>
  Message.fromJSON({ messageId: randomUUID(), role: "ROLE_AGENT", taskId, contextId, parts: [{ text, mediaType: "text/plain" }] });

const STATE: Record<RunState["status"], string> = {
  working: "TASK_STATE_WORKING", input_required: "TASK_STATE_INPUT_REQUIRED", completed: "TASK_STATE_COMPLETED",
  failed: "TASK_STATE_FAILED", cancelled: "TASK_STATE_CANCELED",
};

/** What a follower has already sent for one task: the streamed answer text and the last status line. */
type Sent = { text: string; status: string };
export const newSent = (): Sent => ({ text: "", status: "" });

/**
 * The A2A events one agent state produces. The answer streams as chunks of one artifact (append: true), then the
 * final text replaces it (append: false, lastChunk: true). Status updates go out only when the status line changes.
 */
function eventsFor(s: RunState, taskId: string, contextId: string, sent: Sent, ui = false) {
  const out: AgentExecutionEvent[] = [];
  const artifact = (text: string, append: boolean, lastChunk: boolean) => AgentEvent.artifactUpdate(TaskArtifactUpdateEvent.fromJSON({
    taskId, contextId, append, lastChunk,
    artifact: { artifactId: `${taskId}-answer`, name: "answer", parts: [{ text, mediaType: "text/markdown" }] },
  }));
  if (s.status === "working" && s.partial) {
    if (s.partial.startsWith(sent.text)) {
      const delta = s.partial.slice(sent.text.length);
      if (delta) out.push(artifact(delta, sent.text.length > 0, false));
    } else out.push(artifact(s.partial, false, false)); // a new model message: start the artifact over
    sent.text = s.partial;
  }
  if (s.status === "completed") out.push(artifact(s.answer ?? "", false, true));
  if (s.status === "completed" && s.report && ui) {
    // A2UI: the report as a second artifact, one DataPart holding the list of A2UI messages.
    out.push(AgentEvent.artifactUpdate(TaskArtifactUpdateEvent.fromJSON({
      taskId, contextId, append: false, lastChunk: true,
      artifact: {
        artifactId: `${taskId}-ui`, name: "report-ui",
        parts: [{ data: reportSurface(`report_${taskId.replace(/-/g, "_")}`, s.report), metadata: { mimeType: A2UI_MIME } }],
      },
    })));
  }
  const text = s.status === "input_required" ? s.question!.text : s.error ?? s.statusMessage;
  const key = `${s.status}|${text ?? ""}`;
  if (key !== sent.status) {
    sent.status = key;
    const status = TaskStatusUpdateEvent.fromJSON({ taskId, contextId, status: { state: STATE[s.status], timestamp: now() } });
    if (text) status.status!.message = agentMessage(taskId, contextId, text);
    out.push(AgentEvent.statusUpdate(status));
  }
  return out;
}

const refOf = (task: Task | undefined): RunRef | undefined => (task?.metadata as any)?.run;
const uiOf = (task: Task | undefined): boolean => !!(task?.metadata as any)?.a2ui;
/** The text to run: the message's text parts, or the A2UI action a button click sent. */
const userText = (m: Message) =>
  actionText(m.parts) ?? m.parts.flatMap((p) => p.content?.$case === "text" ? [p.content.value] : []).join("");

// ---------- the executor ----------

class DurableAgentExecutor implements AgentExecutor {
  agent: AgentRuntime;
  constructor(agent: AgentRuntime) { this.agent = agent; }

  execute = async (rc: RequestContext, bus: ExecutionEventBus) => {
    const { taskId, contextId } = rc;
    let ref = refOf(rc.task);
    // A2UI only for clients that offered a renderer on this message (or on the message that started the task).
    const ui = wantsA2ui(rc.userMessage.metadata) || uiOf(rc.task);
    if (rc.task && ref) {
      // A follow-up message on an existing task: the answer to an input-required question.
      bus.publish(AgentEvent.task(rc.task));
      const s = await this.agent.state(ref);
      if (s.status === "input_required") await this.agent.answer(ref, s.question!.key, userText(rc.userMessage));
    } else {
      ref = await this.agent.start(`a2a:${contextId}`, userText(rc.userMessage), `a2a:${rc.userMessage.messageId}`);
      bus.publish(AgentEvent.task(Task.fromJSON({
        id: taskId, contextId, history: [Message.toJSON(rc.userMessage)], metadata: { run: ref, a2ui: ui },
        status: { state: "TASK_STATE_SUBMITTED", timestamp: now() },
      })));
    }
    // Hold the call until the task is terminal or interrupted: the SDK settles the bus when execute() returns.
    await new Promise<void>((resolve) => {
      let stop: (() => Promise<void>) | undefined;
      let settled = false;
      const sent = newSent();
      void this.agent.follow(ref!, (s) => {
        for (const e of eventsFor(s, taskId, contextId, sent, ui)) bus.publish(e);
        if (isTerminal(s) || s.status === "input_required") { settled = true; void stop?.(); resolve(); }
      }).then((st) => { stop = st; if (settled) void st(); });
    });
  };

  /** The run settles as `cancelled`; execute()'s follow loop then publishes TASK_STATE_CANCELED. */
  cancelTask = async (taskId: string, _bus: ExecutionEventBus) => {
    const task = await this.lookup(taskId);
    const ref = refOf(task);
    if (ref) await this.agent.cancel(ref);
  };
  lookup: (taskId: string) => Promise<Task | undefined> = async () => undefined;
}

// ---------- assembly ----------

export function agentCard(baseUrl: string): AgentCard {
  return {
    name: "Durable research agent",
    description: "A pi-durable research agent: long-running, asks for approval when told to, survives restarts.",
    version: "0.1.0",
    supportedInterfaces: [
      { url: `${baseUrl}/a2a/jsonrpc`, protocolBinding: "JSONRPC", tenant: "", protocolVersion: A2A_PROTOCOL_VERSION },
      { url: `${baseUrl}/a2a/rest`, protocolBinding: "HTTP+JSON", tenant: "", protocolVersion: A2A_PROTOCOL_VERSION },
    ],
    provider: undefined,
    capabilities: {
      streaming: true, pushNotifications: true, extendedAgentCard: false,
      extensions: [{
        uri: A2UI_EXTENSION, description: "Renders the research report as A2UI 1.0 components", required: false,
        params: { supportedCatalogIds: [BASIC_CATALOG], acceptsInlineCatalogs: false },
      }],
    },
    securitySchemes: {}, securityRequirements: [],
    defaultInputModes: ["text/plain"], defaultOutputModes: ["text/plain"],
    skills: [{
      id: "research", name: "Research", description: "Researches a topic in several steps and writes a short report.",
      tags: ["research", "long-running"], examples: ["Research durable execution", "Research pricing and confirm before publishing"],
      inputModes: ["text/plain"], outputModes: ["text/plain"], securityRequirements: [],
    }],
    signatures: [],
  };
}

export async function createA2a(agent: AgentRuntime, db: AdapterDb, baseUrl: string) {
  const store = new SqliteTaskStore(db);
  const executor = new DurableAgentExecutor(agent);
  const pushStore = new InMemoryPushNotificationStore();
  const pushSender = new DefaultPushNotificationSender(pushStore, { timeout: 5000 });
  const card = agentCard(baseUrl);
  const handler = new DefaultRequestHandler(card, store, executor, undefined, pushStore, pushSender);
  executor.lookup = (id) => store.load(id, new ServerCallContext({ requestedVersion: A2A_PROTOCOL_VERSION } as any));

  /**
   * Boot reconciliation. A2A task records survive a crash, but the SDK's event bus does not: a task left WORKING
   * would stay WORKING forever. pi-durable resumed the run itself; follow it and write its states back to the store.
   * (Push configs are in memory in this demo, so webhooks registered before the crash are gone.)
   */
  const stops: (() => Promise<void>)[] = [];
  const reconcile = process.env.A2A_NO_RECONCILE ? [] : store.unfinished(); // set it to watch tasks stay WORKING forever
  for (const { tenant, owner, task } of reconcile) {
    const ref = refOf(task);
    if (!ref) continue;
    const ctx = new ServerCallContext({ requestedVersion: A2A_PROTOCOL_VERSION, tenant } as any);
    if (owner !== "unknown") continue; // demo runs unauthenticated; a real server would rebuild the owner's context
    const sent = newSent();
    stops.push(await agent.follow(ref, async (s) => {
      if (s.partial && s.status === "working") return; // no one is streaming; skip token chunks
      const t = (await store.load(task.id, ctx))!;
      for (const e of eventsFor(s, task.id, task.contextId, sent, uiOf(task))) {
        if (e.kind === "artifactUpdate") {
          t.artifacts = [...(t.artifacts ?? []).filter((a) => a.artifactId !== e.data.artifact!.artifactId), e.data.artifact!];
          await pushSender.send(StreamResponse.fromJSON({ artifactUpdate: TaskArtifactUpdateEvent.toJSON(e.data) }), ctx, t);
        } else if (e.kind === "statusUpdate") {
          t.status = e.data.status;
          await pushSender.send(StreamResponse.fromJSON({ statusUpdate: TaskStatusUpdateEvent.toJSON(e.data) }), ctx, t);
        }
      }
      await store.save(t, ctx);
    }));
  }

  return { handler, card, close: async () => { for (const s of stops) await s(); } };
}
