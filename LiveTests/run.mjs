// Runs a command with a local server that seals queries and writes test rows.
// The command gets the server's address, never the secret or the database URL.
//
//   node LiveTests/run.mjs swift test --filter LiveEndpointTests
import { spawn } from "node:child_process";
import { createServer } from "node:http";
import { createRealtime, rawSql } from "@neon/realtime/server";
import pg from "pg";

const { NEON_REALTIME_URL, NEON_REALTIME_SECRET, DATABASE_URL, ...environment } = process.env;
const missing = Object.entries({ NEON_REALTIME_URL, NEON_REALTIME_SECRET, DATABASE_URL })
  .filter(([, value]) => !value)
  .map(([name]) => name);
const [command, ...args] = process.argv.slice(2);
if (missing.length || !command) {
  console.error(missing.length ? `Missing ${missing.join(", ")}` : "Usage: node run.mjs <command> [arguments]");
  process.exit(1);
}

const table = "neon_realtime_swift_live_test";
const db = decodeURIComponent(new URL(DATABASE_URL).pathname.slice(1));
const realtime = createRealtime({ secret: NEON_REALTIME_SECRET, db, debugMode: true });
const pool = new pg.Pool({ connectionString: DATABASE_URL, max: 4 });
// An idle connection that Neon closes must not end the run.
pool.on("error", (error) => console.error("Idle database connection closed:", error.code ?? error.name));

// Every test uses its own scope, so tests and runs never see each other's rows.
const writes = {
  insert: `insert into ${table} (scope, body) values ($1, $2)`,
  update: `update ${table} set body = $2 where scope = $1`,
  delete: `delete from ${table} where scope = $1 and body = $2`,
};
const scopes = new Set();

async function handle(path, { scope, body }) {
  if (typeof scope !== "string" || !scope) return undefined;
  scopes.add(scope);
  if (path === "/seal") {
    return realtime.seal({ query: rawSql(`select id, body from ${table} where scope = $1`, [scope]) });
  }
  const write = Object.hasOwn(writes, path.slice(1)) && writes[path.slice(1)];
  if (!write || typeof body !== "string") return undefined;
  // One statement is one transaction, so this is the ID that Realtime reports.
  const { rows } = await pool.query(`${write} returning pg_current_xact_id()::text as txid`, [scope, body]);
  return rows[0];
}

const server = createServer(async (request, response) => {
  // Browsers send Origin on cross-site POSTs, so web pages can't use this server.
  if (request.method !== "POST" || request.headers.origin) return response.writeHead(404).end();
  try {
    let text = "";
    for await (const chunk of request) text += chunk;
    const result = await handle(request.url, JSON.parse(text));
    if (!result) return response.writeHead(404).end();
    response.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(result));
  } catch (error) {
    console.error(`${request.url} failed:`, error.code ?? error.name);
    response.writeHead(500).end();
  }
});

let exitCode = 1;
try {
  await pool.query(`create table if not exists ${table} (
    id bigint generated always as identity primary key,
    scope text not null,
    body text not null,
    created_at timestamptz not null default now()
  )`);
  // Rows that an interrupted run left behind.
  await pool.query(`delete from ${table} where created_at < now() - interval '1 day'`);
  await new Promise((resolve, reject) => server.once("error", reject).listen(0, "127.0.0.1", resolve));

  const child = spawn(command, args, {
    stdio: "inherit",
    env: {
      ...environment,
      NEON_REALTIME_URL,
      NEON_REALTIME_TEST_SERVER: `http://127.0.0.1:${server.address().port}`,
    },
  });
  exitCode = await new Promise((resolve, reject) => {
    child.once("error", reject);
    child.once("exit", (code) => resolve(code ?? 1));
  });
  // Swift reports success when a filter matches nothing or every test is skipped.
  if (exitCode === 0 && scopes.size === 0) {
    console.error("No live test ran.");
    exitCode = 1;
  }
  await pool.query(`delete from ${table} where scope = any($1)`, [[...scopes]]);
} catch (error) {
  // Connection errors can quote the host, so print only the code.
  console.error("Live test run failed:", error.code ?? error.name);
  exitCode = 1;
} finally {
  server.closeAllConnections();
  server.close();
  await pool.end();
}
process.exitCode = exitCode;
