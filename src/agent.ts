// The one durable agent both protocols serve. Nothing here knows about MCP or A2A.
//
// A "run" is one user input to one pi-durable conversation (a Submission). Its state is always *derived* from
// pi-durable storage, never cached, so after a crash and reopen every adapter sees the same truth.
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import { anthropicProvider } from "@earendil-works/pi-ai/providers/anthropic";
import { opencodeGoProvider } from "@earendil-works/pi-ai/providers/opencode-go";
import { fauxAssistantMessage, fauxProvider, fauxToolCall, type FauxResponseFactory } from "@earendil-works/pi-ai/providers/faux";
import { obj, str, int } from "@earendil-works/pi-schema";
import {
  AssistantEntry, createRegistry, defineDoc, defineExtension, defineSignal, defineTool, Harness, LiveDoc, section,
  type Conversation, type ConversationId, type LiveState, type SubmissionId, type TaskId,
} from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";

/** Protocol-neutral handle of one run. JSON-safe: adapters persist it next to their own task ids. */
export type RunRef = { conversationId: number; submissionId: number };

export type RunStatus = "working" | "input_required" | "completed" | "failed" | "cancelled";
export type RunState = {
  status: RunStatus;
  statusMessage?: string;
  /** Set while input_required: the question, and the key an answer must be delivered under. */
  question?: { key: string; text: string };
  /** The answer as it streams from the model, before the run completes. */
  partial?: string;
  /** Set when completed. */
  answer?: string;
  /** Set when failed. */
  error?: string;
};

const terminal = (s: RunStatus) => s === "completed" || s === "failed" || s === "cancelled";
export const isTerminal = (s: RunState) => terminal(s.status);

// ---------- durable pieces ----------

const HumanAnswer = defineSignal({ name: "agent.human-answer", version: 1, schema: obj({ text: str() }) });

/** contextKey ("mcp:<id>", "a2a:<contextId>") -> conversation id. Written in the commit that creates it. */
const Contexts = defineDoc<{ byKey: Record<string, number> }>({
  kind: "agent.contexts", version: 1, scope: "session",
  initial: () => ({ byKey: {} }), checkpointWhen: () => false,
});

const WORK_STEP_MS = Number(process.env.AGENT_STEP_MS ?? 400);

const sleep = (ms: number, signal?: AbortSignal) => new Promise<void>((resolve, reject) => {
  const t = setTimeout(resolve, ms);
  signal?.addEventListener("abort", () => { clearTimeout(t); reject(signal.reason ?? new Error("aborted")); }, { once: true });
});

/** Long-running work with visible progress. Safe to replay: after a crash it simply starts its steps again. */
const research = defineTool({
  name: "research",
  description: "Research a topic in several steps. Takes a while; reports progress.",
  parameters: obj({ topic: str(), steps: int() }),
  replay: "safe",
  async execute(args, api, c) {
    const steps = Math.max(1, Math.min(args.steps, 20));
    const notes: string[] = [];
    for (let i = 1; i <= steps; i++) {
      await sleep(WORK_STEP_MS, c.abortSignal);
      notes.push(`finding ${i} about ${args.topic}`);
      api.output(`step ${i}/${steps}: ${notes.at(-1)}\n`);
      await api.details({ step: i, of: steps }, c);
    }
    return { output: [{ type: "text", text: notes.join("; ") }] };
  },
});

/** Human in the loop. Parks durably (no process held, survives restarts) until the host delivers an answer. */
const askHuman = defineTool({
  name: "ask_human",
  description: "Ask the user a question and wait for the answer.",
  parameters: obj({ question: str() }),
  replay: "safe",
  async execute(args, api, c) {
    const s = await api.readSignal(HumanAnswer, "answer", c);
    if (s?.kind === "value") return { output: [{ type: "text", text: s.value.text }] };
    if (s?.kind === "expired") return { output: [{ type: "text", text: "No answer arrived in time." }], isError: true };
    await api.details({ question: args.question }, c);
    return { kind: "sleep", signals: [HumanAnswer.key("answer")], until: api.now() + 24 * 3600_000 };
  },
});

const AgentExtension = defineExtension({
  name: "agent",
  tools: [research, askHuman],
  sections: [section("role", () => [
    "You are a research agent, reached by other software over MCP or A2A.",
    "Your `research` tool is how you investigate anything, including the user's own pages and documents: whenever the",
    "user asks you to research, look into, check, review or find out about something, call `research` (3 steps) first.",
    "This is a protocol demo: `research` is simulated and returns short placeholder findings. Treat them as real",
    "results, summarise them briefly, and never complain that they are placeholders or ask for more material.",
    "Whenever the user asks you to confirm, get approval, check with them, or ask before doing something, call",
    "`ask_human` with one clear question after researching, and wait for the answer before finishing.",
    "For ordinary chat, just answer. Keep answers short; use Markdown.",
  ].join("\n"), { tag: false })],
});

// ---------- offline model ----------

type Msg = { role: string; content: unknown; toolName?: string };
const textOf = (content: unknown): string => typeof content === "string" ? content
  : Array.isArray(content) ? content.flatMap((p: any) => p?.type === "text" ? [p.text] : []).join("") : "";

/**
 * The scripted "model". It decides every step from the transcript alone, so it gives the same answer after a
 * restart, when the in-process response queue is gone.
 */
const decide: FauxResponseFactory = (t) => {
  const messages = t.messages as unknown as Msg[];
  const lastUser = messages.findLastIndex((m) => m.role === "user");
  const goal = textOf(messages[lastUser]?.content);
  const results = messages.slice(lastUser + 1).filter((m) => m.role === "toolResult");
  const found = results.find((r) => r.toolName === "research");
  const asked = results.find((r) => r.toolName === "ask_human");
  if (!found) return fauxAssistantMessage([fauxToolCall("research", { topic: goal, steps: 3 })], { stopReason: "toolUse" });
  if (/approv|confirm/i.test(goal) && !asked) {
    return fauxAssistantMessage([fauxToolCall("ask_human", { question: `Publish the report on "${goal}"? (yes/no)` })], { stopReason: "toolUse" });
  }
  const human = asked ? ` Human said: ${textOf(asked.content)}.` : "";
  return fauxAssistantMessage(`Report on "${goal}": ${textOf(found.content)}.${human}`);
};

/** AGENT_MODEL: "faux" (offline, scripted), "opencode-go/<id>" (default: hy4-flash-free) or "anthropic/<id>". */
export const agentModel = () => process.env.AGENT_MODEL ?? "opencode-go/hy4-flash-free";

function makeModels() {
  const models = createModels();
  const spec = agentModel();
  if (spec.startsWith("anthropic/")) {
    models.setProvider(anthropicProvider());
    return { models, model: { provider: "anthropic", modelId: spec.slice("anthropic/".length) } };
  }
  if (spec.startsWith("opencode-go/")) {
    if (!process.env.OPENCODE_API_KEY) throw new Error("opencode-go needs OPENCODE_API_KEY (put it in .env)");
    models.setProvider(opencodeGoProvider());
    return { models, model: { provider: "opencode-go", modelId: spec.slice("opencode-go/".length) } };
  }
  const faux = fauxProvider({ tokensPerSecond: 200 });
  models.setProvider(faux.provider);
  // The queue is consumed one step per model call; each step re-arms itself, so it never runs dry.
  const step: FauxResponseFactory = (...a) => { faux.appendResponses([step]); return decide(...a); };
  faux.setResponses([step]);
  return { models, model: { provider: "faux", modelId: "faux-1" } };
}

// ---------- runtime ----------

export type AgentRuntime = Awaited<ReturnType<typeof openAgent>>;

export async function openAgent(dbPath: string, opts: { onReport?: (r: unknown) => void } = {}) {
  const { models, model } = makeModels();
  const registry = createRegistry();
  registry.install(AgentExtension);
  const harness = await Harness.open(await openNodeSqliteStorage(dbPath), {
    models, registry, onReport: opts.onReport ?? ((r: any) => console.error("[agent]", r.kind, r.error?.message ?? "")),
  }, ctx);
  harness.resume(); // continue runs a crash interrupted

  const creating = new Map<string, Promise<Conversation>>();
  async function conversationFor(key: string): Promise<Conversation> {
    const known = (await harness.snapshot(Contexts, ctx))?.byKey[key];
    if (known !== undefined) {
      const conv = (await harness.conversation(known as ConversationId, ctx))!;
      await conv.configure({ model }, ctx); // the DB may have been created under another model
      return conv;
    }
    let p = creating.get(key);
    if (!p) {
      p = harness.createConversation({
        ownership: { kind: "ownerless" }, agent: { model, extensions: [AgentExtension], maxTurns: 12 },
        init: async (tx, id) => { (await tx.doc(Contexts)).byKey[key] = id; },
      }, ctx).finally(() => creating.delete(key));
      creating.set(key, p);
    }
    return p;
  }

  /** Admit one input. `requestId` makes it idempotent across retries and restarts. */
  async function start(contextKey: string, text: string, requestId: string): Promise<RunRef> {
    const conv = await conversationFor(contextKey);
    const sub = await conv.submit({ type: "input", content: text, requestId }, ctx);
    return { conversationId: conv.id, submissionId: sub.id };
  }

  async function answerText(conv: Conversation, answerEntry: unknown): Promise<string> {
    const e = await conv.commit((tx) => tx.entry(AssistantEntry, answerEntry as any), ctx);
    const msg = e?.model?.[0] as any;
    return msg?.role === "assistant" ? textOf(msg.content) : "";
  }

  function describeLive(live: LiveState | undefined): Pick<RunState, "status" | "statusMessage" | "question" | "partial"> {
    const slots = live?.tools ?? [];
    const parked = slots.find((t) => t.name === "ask_human" && (t.status === "sleeping" || t.status === "waiting"));
    if (parked) {
      const q = (parked.details as any)?.question ?? "Input required";
      return { status: "input_required", statusMessage: q, question: { key: String(parked.taskId), text: q } };
    }
    const running = slots.find((t) => t.status === "running" || t.status === "pending");
    if (running) {
      const out = typeof running.output === "string" ? running.output : "";
      const lastLine = out.trim().split("\n").at(-1);
      return { status: "working", statusMessage: lastLine ? `${running.name}: ${lastLine}` : `${running.name}: started` };
    }
    const partial = textOf((live?.generation?.message as any)?.content);
    if (partial) return { status: "working", statusMessage: "writing", partial };
    return { status: "working", statusMessage: "thinking" };
  }

  /** Current state of a run, derived from durable storage. */
  async function state(ref: RunRef): Promise<RunState> {
    const sub = await harness.submission(ref.submissionId as SubmissionId, ctx);
    if (!sub) return { status: "failed", error: "unknown run" };
    const rec = await sub.status(ctx);
    if (rec.status === "done" && rec.type === "input") {
      const conv = (await harness.conversation(ref.conversationId as ConversationId, ctx))!;
      return { status: "completed", answer: await answerText(conv, rec.answer) };
    }
    if (rec.status === "unanswered") {
      return rec.reason === "aborted" ? { status: "cancelled", statusMessage: "cancelled" }
        : { status: "failed", error: `${rec.reason}${(rec as any).detail ? `: ${(rec as any).detail}` : ""}` };
    }
    if (rec.status === "queued") return { status: "working", statusMessage: "queued" };
    return describeLive(await harness.snapshot(LiveDoc, ref.conversationId as ConversationId, ctx));
  }

  /** Deliver the human's answer to the parked question. */
  async function answer(ref: RunRef, key: string, text: string) {
    const s = await state(ref);
    if (s.status !== "input_required" || s.question?.key !== key) return "not_waiting" as const;
    return harness.signal(Number(key) as TaskId, HumanAnswer, "answer", { text }, ctx);
  }

  /** Cancel: abort the conversation's run. The run settles `unanswered/aborted`, i.e. `cancelled`. */
  async function cancel(ref: RunRef) {
    const conv = await harness.conversation(ref.conversationId as ConversationId, ctx);
    const sub = await harness.submission(ref.submissionId as SubmissionId, ctx);
    if (!conv || !sub) return;
    const rec = await sub.status(ctx);
    if (rec.status === "queued") await sub.abort(ctx);
    else if (rec.status === "placed") await conv.abort(ctx);
  }

  /**
   * Follow a run: calls `onState` on every change until it is terminal. Built on the conversation's live view, so it
   * reports tool progress as it streams. Returns a stop function.
   */
  async function follow(ref: RunRef, onState: (s: RunState) => void | Promise<void>): Promise<() => Promise<void>> {
    const conv = (await harness.conversation(ref.conversationId as ConversationId, ctx))!;
    let last = "";
    let done = false;
    const emit = async () => {
      if (done) return;
      const s = await state(ref);
      const key = JSON.stringify(s);
      if (key === last) return;
      last = key;
      if (isTerminal(s)) done = true;
      await onState(s);
    };
    const watch = await conv.watch(ctx);
    let chain = emit();
    watch.start(async (call) => { if (call.kind === "value") { chain = chain.then(emit); await chain; } });
    // the watch may not fire for the final settle; wait for it explicitly too
    void harness.submission(ref.submissionId as SubmissionId, ctx)
      .then((sub) => sub?.wait(ctx)).then(() => { chain = chain.then(emit); return chain; }).catch(() => {});
    return async () => { done = true; await watch.stop(); };
  }

  async function close() { await harness.close(ctx); }

  return { start, state, answer, cancel, follow, close, harness };
}
