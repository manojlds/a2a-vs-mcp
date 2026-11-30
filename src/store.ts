// Adapter-side bookkeeping (protocol task id -> agent run), in its own SQLite file. pi-durable owns its own file.
import { DatabaseSync } from "node:sqlite";

export function openAdapterDb(path: string) {
  const db = new DatabaseSync(path);
  db.exec(`pragma journal_mode = wal;
    create table if not exists mcp_tasks(
      task_id text primary key, conversation_id integer not null, submission_id integer not null,
      created_at text not null, ttl_ms integer);
    create table if not exists a2a_tasks(
      tenant text not null, owner text not null, id text not null, context_id text not null,
      state text, body text not null, primary key(tenant, owner, id));`);
  return db;
}
export type AdapterDb = DatabaseSync;
