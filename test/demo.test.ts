// End-to-end: every scenario against both protocols, offline (faux model), including SIGKILL of the server.
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { promisify } from "node:util";

const run = promisify(execFile);

test("all scenarios pass over MCP and A2A", { timeout: 240_000 }, async () => {
  const { stdout } = await run(process.execPath, ["src/demo.ts"], {
    env: { ...process.env, AGENT_MODEL: "faux", DEMO_PORT: "4420", AGENT_STEP_MS: "250", NO_COLOR: "1" }, maxBuffer: 10 * 1024 * 1024,
  });
  const out = stdout.replace(/\x1b\[[0-9;]*m/g, "");
  const has = (re: RegExp) => assert.match(out, re);
  has(/\[mcp\] server\/discover extensions: .*tasks.*events.*skills/);
  has(/\[mcp\]   verified=true/);
  has(/\[a2a\] agent card: Durable research agent/);
  has(/\[mcp\] => completed: Report on "durable execution"/);
  has(/\[a2a\] => completed: Report on "durable execution"/);
  has(/\[mcp\] => completed: .*Human said: yes\./);
  has(/\[a2a\] => completed: .*Human said: yes\./);
  has(/\[mcp\] => after tasks\/cancel: cancelled/);
  has(/\[a2a\] => after CancelTask: canceled/);
  has(/\[mcp\] tasks\/get after restart => completed/);
  has(/\[a2a\] GetTask after restart => completed/);
  has(/\[mcp\] => Report on "budget.*Human said: yes\./);
  has(/\[a2a\] => Report on "budget.*Human said: yes\./);
  has(/\[mcp\] subscriptions\/listen acknowledged \["[0-9a-f-]+"\]; \d+ notifications\/tasks: working -> .*completed/);
  has(/\[mcp\] run_agent _meta\.ui\.resourceUri = ui:\/\/research\/report\.html; resources\/read -> text\/html;profile=mcp-app/);
  has(/\[a2a\] A2UI processor accepted them: surface report_\w+ with \d+ components/);
  has(/\[mcp\] events\/stream delivered \d+ agent\.task\.updated events; last: completed/);
  has(/\[a2a\] push webhook received \d+ status updates .*completed/);
  for (const side of ["mcp", "a2a"]) {
    has(new RegExp(`\\[${side}\\] orchestrator asks its human: "The research agent asks: Publish`));
    has(new RegExp(`\\[${side}\\] => The research agent says: .*Human said: yes\\.`));
    has(new RegExp(`\\[${side}\\] cancelled the orchestrator -> its delegated task \\w+ is cancel+ed`));
    has(new RegExp(`\\[${side}\\] after restart the orchestrator followed task \\w+ again => The research agent says: Report on "crash safety"`));
  }
  has(/\[mcp\] orchestrator -> research agent: tools\/call, .*subscriptions\/listen, tasks\/update/);
  has(/\[a2a\] orchestrator -> research agent: .*SendMessage, .*SubscribeToTask, .*SendMessage/);
});
