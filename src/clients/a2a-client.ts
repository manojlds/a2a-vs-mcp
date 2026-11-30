// A2A client side: Agent Card discovery, streaming, input-required follow-ups, cancel, push webhooks.
import { createServer, type Server } from "node:http";
import { SendMessageRequest, StreamResponse, TaskState, taskStateToJSON, type Task } from "@a2a-js/sdk";
import { ClientFactory } from "@a2a-js/sdk/client";

const text = (parts: any[] | undefined) => (parts ?? []).flatMap((p) => p.content?.$case === "text" ? [p.content.value] : []).join("");
export const stateName = (s: TaskState | undefined) => s === undefined ? "?" : taskStateToJSON(s).replace("TASK_STATE_", "").toLowerCase();

export async function connectA2a(baseUrl: string) {
  const client = await new ClientFactory().createFromUrl(`${baseUrl}/`);
  const message = (t: string, ids: { taskId?: string; contextId?: string } = {}) => SendMessageRequest.fromJSON({
    message: { messageId: crypto.randomUUID(), role: "ROLE_USER", parts: [{ text: t, mediaType: "text/plain" }], ...ids },
  });

  return {
    client,
    card: () => client.getAgentCard(),

    /** Send a goal over SendStreamingMessage; answer input-required with a follow-up on the same task. */
    async runTask(goal: string, hooks: { onStatus?: (state: string, message?: string) => void;
      answer?: (q: string) => Promise<string>; onStart?: (taskId: string) => void; cancelAfterMs?: number } = {}) {
      let task: Task | undefined;
      let artifactText = "";
      let req = message(goal);
      for (;;) {
        let state = "";
        for await (const ev of client.sendMessageStream(req)) {
          const p = ev.payload;
          if (p?.$case === "task") {
            if (!task) {
              hooks.onStart?.(p.value.id);
              if (hooks.cancelAfterMs) setTimeout(() => void client.cancelTask({ tenant: "", id: p.value.id, metadata: undefined }).catch(() => {}), hooks.cancelAfterMs);
            }
            task = p.value;
          } else if (p?.$case === "statusUpdate") {
            state = stateName(p.value.status?.state);
            hooks.onStatus?.(state, text(p.value.status?.message?.parts));
            if (state === "input-required" || state === "input_required") state = "input_required";
            if (task) task.status = p.value.status;
          } else if (p?.$case === "artifactUpdate") artifactText = (p.value.append ? artifactText : "") + text(p.value.artifact?.parts);
        }
        if (task?.status?.state === TaskState.TASK_STATE_INPUT_REQUIRED && hooks.answer) {
          const q = text(task.status.message?.parts);
          req = message(await hooks.answer(q), { taskId: task.id, contextId: task.contextId });
          continue;
        }
        return { taskId: task!.id, status: stateName(task?.status?.state), text: artifactText || undefined };
      }
    },

    getTask: (id: string) => client.getTask({ tenant: "", id, historyLength: 0 }),
    cancel: (id: string) => client.cancelTask({ tenant: "", id, metadata: undefined }),
    /** Start a task without waiting (returnImmediately), for crash/resume and push demos. */
    async startTask(goal: string, push?: { url: string; token: string }) {
      const req = message(goal);
      req.configuration = { acceptedOutputModes: ["text/plain"], returnImmediately: true, historyLength: 0,
        taskPushNotificationConfig: push ? { tenant: "", id: "", taskId: "", url: push.url, token: push.token, authentication: undefined } : undefined } as any;
      const r: any = await client.sendMessage(req);
      return r.id as string;
    },
  };
}

/** A tiny push-notification receiver: what an A2A client stands up to hear about tasks while disconnected. */
export async function pushReceiver(port: number, onPush: (body: StreamResponse, token: string | undefined) => void) {
  const server: Server = createServer((req, res) => {
    let raw = "";
    req.on("data", (c) => (raw += c));
    req.on("end", () => {
      try { onPush(StreamResponse.fromJSON(JSON.parse(raw)), req.headers["x-a2a-notification-token"] as string | undefined); } catch {}
      res.writeHead(200).end();
    });
  });
  await new Promise<void>((ok) => server.listen(port, "127.0.0.1", ok));
  return { url: `http://127.0.0.1:${port}/push`, close: () => new Promise<void>((ok) => server.close(() => ok())) };
}
