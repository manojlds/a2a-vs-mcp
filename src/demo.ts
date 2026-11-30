// Runs the same scenarios against the same durable agent over MCP and over A2A, and prints what each side saw.
// The server runs as a child process so the crash scenarios can SIGKILL it.
import { spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { connectA2a, pushReceiver, stateName } from "./clients/a2a-client.ts";
import { connectMcp } from "./clients/mcp-client.ts";

const PORT = Number(process.env.DEMO_PORT ?? 4410);
const BASE = `http://127.0.0.1:${PORT}`;
const DATA = process.env.DEMO_DATA ?? mkdtempSync(join(tmpdir(), "a2a-vs-mcp-"));
const only = process.argv.slice(2);

const c = { mcp: "\x1b[36m", a2a: "\x1b[35m", dim: "\x1b[2m", bold: "\x1b[1m", off: "\x1b[0m" };
const log = (side: "mcp" | "a2a", ...a: unknown[]) => console.log(`${c[side]}[${side}]${c.off}`, ...a);
const title = (t: string) => console.log(`\n${c.bold}== ${t} ==${c.off}`);
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until<T>(f: () => Promise<T | undefined | false>, ms = 20_000): Promise<T> {
  const end = Date.now() + ms;
  for (;;) { const v = await f(); if (v) return v; if (Date.now() > end) throw new Error("timed out"); await wait(100); }
}

// ---------- server process ----------
let server: ChildProcess | undefined;
async function startServer() {
  server = spawn(process.execPath, [join(import.meta.dirname, "server.ts")], {
    env: { ...process.env, AGENT_MODEL: process.env.AGENT_MODEL ?? "faux", PORT: String(PORT), DATA_DIR: DATA }, stdio: ["ignore", "pipe", "inherit"],
  });
  await new Promise<void>((ok, fail) => {
    server!.stdout!.on("data", (d) => { if (String(d).includes("durable agent:")) ok(); });
    server!.once("exit", (code) => fail(new Error(`server exited ${code}`)));
  });
}
async function crashServer() {
  const s = server!;
  const exited = new Promise((ok) => s.once("exit", ok));
  s.kill("SIGKILL");
  await exited;
}

// ---------- scenarios ----------
type Clients = { mcp: Awaited<ReturnType<typeof connectMcp>>; a2a: Awaited<ReturnType<typeof connectA2a>> };

async function discovery({ mcp, a2a }: Clients) {
  title("1. Discovery: what does the agent offer?");
  const caps = mcp.capabilities();
  log("mcp", "server/discover extensions:", Object.keys(caps?.extensions ?? {}).join(", "));
  log("mcp", "tools:", (await mcp.tools()).map((t) => t.name).join(", "));
  const { skills } = await mcp.skills.list();
  for (const s of skills) {
    log("mcp", `skill ${s.uri} (${Array.isArray(s.resources) ? s.resources.length : s.resources} file):`, s.frontmatter.description);
    const read = await mcp.skills.read(s, "SKILL.md");
    log("mcp", `  verified=${(read as any).verified ?? "?"}; first line:`, String((read as any).text ?? (read as any).contents?.[0]?.text ?? "").split("\n").find((l) => l.startsWith("#")));
  }
  const card = await a2a.card();
  log("a2a", "agent card:", card.name, "| capabilities:", JSON.stringify({ streaming: card.capabilities?.streaming, pushNotifications: card.capabilities?.pushNotifications }));
  log("a2a", "skills:", card.skills.map((s) => `${s.id} (${s.tags.join(",")})`).join("; "), "| interfaces:", card.supportedInterfaces.map((i) => i.protocolBinding).join(", "));
}

async function longTask({ mcp, a2a }: Clients) {
  title("2. Long-running task with progress");
  const m = await mcp.runTask("durable execution", { onStatus: (s, msg) => log("mcp", `task ${s}`, c.dim + (msg ?? "") + c.off) });
  log("mcp", `=> ${m.status}:`, m.text);
  const a = await a2a.runTask("durable execution", { onStatus: (s, msg) => log("a2a", `status ${s}`, c.dim + (msg ?? "") + c.off) });
  log("a2a", `=> ${a.status}:`, a.text);
}

async function humanInLoop({ mcp, a2a }: Clients) {
  title("3. Human in the loop: the agent asks for approval mid-task");
  const m = await mcp.runTask("pricing page, confirm before publishing", {
    onStatus: (s, msg) => log("mcp", `task ${s}`, c.dim + (msg ?? "") + c.off),
    answer: async (q) => { log("mcp", `input_required -> elicitation "${q}" -> answering via tasks/update: yes`); return "yes"; },
  });
  log("mcp", `=> ${m.status}:`, m.text);
  const a = await a2a.runTask("pricing page, confirm before publishing", {
    onStatus: (s, msg) => log("a2a", `status ${s}`, c.dim + (msg ?? "") + c.off),
    answer: async (q) => { log("a2a", `input-required "${q}" -> follow-up message on same taskId: yes`); return "yes"; },
  });
  log("a2a", `=> ${a.status}:`, a.text);
}

async function cancel({ mcp, a2a }: Clients) {
  title("4. Cancel mid-run");
  const m = await mcp.runTask("something slow", { cancelAfterMs: 700, onStatus: (s, msg) => log("mcp", `task ${s}`, c.dim + (msg ?? "") + c.off) });
  log("mcp", "=> after tasks/cancel:", m.status);
  const a = await a2a.runTask("something slow", { cancelAfterMs: 700, onStatus: (s, msg) => log("a2a", `status ${s}`, c.dim + (msg ?? "") + c.off) });
  log("a2a", "=> after CancelTask:", a.status);
}

async function crashResume(clients: Clients): Promise<Clients> {
  title("5. Crash mid-run (SIGKILL), restart, carry on");
  const { mcp, a2a } = clients;
  const r = await mcp.toolsCall("run_agent", { goal: "crash safety" }) as any;
  const mcpTask = r.result.taskId as string;
  const a2aTask = await a2a.startTask("crash safety");
  await until(async () => ((await mcp.tasksGet(mcpTask)).result?.statusMessage ?? "").includes("step 1"));
  log("mcp", "task", mcpTask.slice(0, 8), "is at", (await mcp.tasksGet(mcpTask)).result.statusMessage);
  log("a2a", "task", a2aTask.slice(0, 8), "is", stateName((await a2a.getTask(a2aTask)).status?.state));
  console.log(`${c.bold}   ** kill -9 server **${c.off}`);
  await crashServer();
  await startServer();
  console.log(`${c.bold}   ** server restarted on the same data **${c.off}`);
  const fresh = { mcp: await connectMcp(`${BASE}/mcp`), a2a: await connectA2a(BASE) };
  const mDone = await until(async () => { const t = (await fresh.mcp.tasksGet(mcpTask)).result; return t?.status === "completed" && t; });
  log("mcp", "tasks/get after restart =>", mDone.status + ":", mDone.result.content[0].text);
  const aDone = await until(async () => { const t = await fresh.a2a.getTask(a2aTask); return stateName(t.status?.state) === "completed" && t; });
  log("a2a", "GetTask after restart =>", stateName(aDone.status?.state) + ":", aDone.artifacts[0]?.parts.map((p: any) => p.content?.value).join(""));
  await mcp.close().catch(() => {});
  return fresh;
}

async function crashWhileWaiting(clients: Clients): Promise<Clients> {
  title("6. Crash while the agent waits for a human, answer after restart");
  const { mcp, a2a } = clients;
  const mcpTask = ((await mcp.toolsCall("run_agent", { goal: "budget, confirm before publishing" })) as any).result.taskId as string;
  const a2aTask = await a2a.startTask("budget, confirm before publishing");
  await until(async () => (await mcp.tasksGet(mcpTask)).result?.status === "input_required");
  await until(async () => stateName((await a2a.getTask(a2aTask)).status?.state) === "input_required");
  log("mcp", "task is input_required");
  log("a2a", "task is input-required");
  console.log(`${c.bold}   ** kill -9 server, restart **${c.off}`);
  await crashServer();
  await startServer();
  const fresh = { mcp: await connectMcp(`${BASE}/mcp`), a2a: await connectA2a(BASE) };
  const pending = (await fresh.mcp.tasksGet(mcpTask)).result;
  const key = Object.keys(pending.inputRequests)[0];
  log("mcp", `after restart still ${pending.status}; tasks/update ${key} = yes`);
  await fresh.mcp.tasksUpdate(mcpTask, { [key]: { action: "accept", content: { answer: "yes" } } });
  const mDone = await until(async () => { const t = (await fresh.mcp.tasksGet(mcpTask)).result; return t?.status === "completed" && t; });
  log("mcp", "=>", mDone.result.content[0].text);
  log("a2a", "after restart still", stateName((await fresh.a2a.getTask(a2aTask)).status?.state), "; follow-up message on the task: yes");
  await fresh.a2a.client.sendMessage((await import("@a2a-js/sdk")).SendMessageRequest.fromJSON({
    message: { messageId: crypto.randomUUID(), role: "ROLE_USER", taskId: a2aTask, parts: [{ text: "yes" }] } }));
  const aDone = await until(async () => { const t = await fresh.a2a.getTask(a2aTask); return stateName(t.status?.state) === "completed" && t; });
  log("a2a", "=>", aDone.artifacts[0]?.parts.map((p: any) => p.content?.value).join(""));
  await mcp.close().catch(() => {});
  return fresh;
}

async function notifications({ mcp, a2a }: Clients) {
  title("7. Hearing about progress without holding the task call open");
  const seen: string[] = [];
  const stop = mcp.streamEvents({}, (method, p) => {
    if (method === "notifications/events/event") seen.push(`${p.data.status}${p.data.statusMessage ? `: ${p.data.statusMessage}` : ""}`);
    else log("mcp", c.dim + method + c.off);
  });
  await wait(200);
  const m = await mcp.runTask("event delivery");
  await wait(300);
  await stop();
  log("mcp", `events/stream delivered ${seen.length} agent.task.updated events; last: ${seen.at(-1)}`);

  const pushes: string[] = [];
  const rx = await pushReceiver(PORT + 1, (ev) => {
    const p = ev.payload;
    if (p?.$case === "statusUpdate") pushes.push(stateName(p.value.status?.state));
  });
  const id = await a2a.startTask("event delivery", { url: rx.url, token: "demo-token" });
  await until(async () => pushes.includes("completed"));
  await rx.close();
  log("a2a", `push webhook received ${pushes.length} status updates for ${id.slice(0, 8)}: ${[...new Set(pushes)].join(" -> ")}`);
  void m;
}

// ---------- main ----------
await startServer();
console.log(`${c.dim}server on ${BASE}, data in ${DATA}${c.off}`);
let clients: Clients = { mcp: await connectMcp(`${BASE}/mcp`), a2a: await connectA2a(BASE) };
const want = (n: string) => only.length === 0 || only.includes(n);
try {
  if (want("discovery")) await discovery(clients);
  if (want("long")) await longTask(clients);
  if (want("input")) await humanInLoop(clients);
  if (want("cancel")) await cancel(clients);
  if (want("crash")) clients = await crashResume(clients);
  if (want("crash-input")) clients = await crashWhileWaiting(clients);
  if (want("events")) await notifications(clients);
} finally {
  await clients.mcp.close().catch(() => {});
  server?.kill("SIGTERM");
}
