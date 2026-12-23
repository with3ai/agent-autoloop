// Failure modes: single-card lookup leaks without owner key or misses a decided card;
// cards-only state view accepts unknown views or skips card updates;
// aggregate cache serves stale totals/spending/source counts after runs/events change or fixtureClear;
// SQLite cache_size pragma fails to apply or triggers an unnecessary projection rebuild.
import assert from "node:assert/strict";
import type { AddressInfo } from "node:net";
import { spawnSync } from "node:child_process";
import { after, before, test } from "node:test";
import { performance } from "node:perf_hooks";
import { setup } from "./helpers.ts";

setup("state-cache");
const { serve } = await import("../host/http.ts");
const hub = await import("../host/runtime.ts");

const keys = {
  app: hub.addKey("source", "app"),
  w1: hub.addKey("worker", "w1"),
  chat: hub.addKey("channel", "chat"),
  owner: hub.addKey("owner", "owner"),
};

const server = serve(0, "127.0.0.1", { commit: "p1test" });
let base = "";

before(async () => {
  await new Promise((resolve) => server.once("listening", resolve));
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

after(() => {
  server.closeAllConnections();
  server.close();
  hub.db.close();
});

async function call(path: string, { key, body }: { key?: string; body?: unknown } = {}) {
  const response = await fetch(base + path, {
    method: body === undefined ? "GET" : "POST",
    headers: { ...(key && { authorization: `Bearer ${key}` }), "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  return { status: response.status, json: (await response.json()) as any };
}

test("SQLite cache_size defaults to 32 MiB (-32768 KiB) without mutating runtime format", () => {
  const row = hub.db.prepare("PRAGMA cache_size").get() as { cache_size: number };
  assert.equal(row.cache_size, -32768);
});

test("GET /v1/cards/:id enforces owner auth and returns PK card view immediately", async () => {
  const created = hub.createCard({
    key: "single-card-check",
    kind: "ask",
    title: "@春玲 单卡直查测试",
    text: "请确认",
    options: ["同意", "暂缓"],
  });
  const cardId = created.card as number;

  for (const key of [undefined, keys.app, keys.w1, keys.chat]) {
    assert.equal((await call(`/v1/cards/${cardId}`, { key })).status, 401);
  }
  const missing = await call("/v1/cards/999999", { key: keys.owner });
  assert.equal(missing.status, 404);
  assert.equal(missing.json.error, "没有这张卡片");

  const one = await call(`/v1/cards/${cardId}`, { key: keys.owner });
  assert.equal(one.status, 200);
  assert.equal(one.json.card.id, cardId);
  assert.equal(one.json.card.title, "@春玲 单卡直查测试");
  assert.deepEqual(one.json.card.options, ["同意", "暂缓"]);
  assert.equal(one.json.card.state, "open");

  const answered = await call(`/v1/cards/${cardId}/answer`, { key: keys.owner, body: { text: "测试通过" } });
  assert.equal(answered.status, 200);
  assert.equal(answered.json.changed, true);

  const afterAnswer = await call(`/v1/cards/${cardId}`, { key: keys.owner });
  assert.equal(afterAnswer.status, 200);
  assert.equal(afterAnswer.json.card.state, "decided");
  assert.equal(afterAnswer.json.card.answer, "测试通过");
});

test("GET /v1/state?view=cards returns only cards without runs or totals and validates view", async () => {
  assert.equal((await call("/v1/state?view=cards")).status, 401);
  assert.equal((await call("/v1/state?view=cards", { key: keys.w1 })).status, 401);
  assert.equal((await call("/v1/state?view=unknown", { key: keys.owner })).status, 400);

  const created = hub.createCard({
    key: "cards-view-check",
    kind: "ask",
    title: "@波总 轻量视图测试",
    text: "只查卡片",
    options: ["是", "否"],
  });

  const view = await call("/v1/state?before=1&view=cards", { key: keys.owner });
  assert.equal(view.status, 200);
  assert.ok(Array.isArray(view.json.cards));
  assert.ok(Array.isArray(view.json.recentCards));
  assert.equal(view.json.runs, undefined);
  assert.equal(view.json.totals, undefined);
  assert.equal(view.json.spending, undefined);
  assert.equal(view.json.sources, undefined);
  assert.ok(view.json.cards.some((c: any) => c.id === created.card && c.state === "open"));

  await call(`/v1/cards/${created.card}/answer`, { key: keys.owner, body: { choice: 0 } });
  const updated = await call("/v1/state?view=cards", { key: keys.owner });
  assert.equal(updated.status, 200);
  assert.ok(!updated.json.cards.some((c: any) => c.id === created.card));
  assert.ok(updated.json.recentCards.some((c: any) => c.id === created.card && c.state === "decided"));
});

test("external event then local card write refreshes aggregate state", () => {
  const writerCode = `const h = await import(${JSON.stringify(new URL("../host/runtime.ts", import.meta.url).href)}); h.ingest("app", { id: "external", type: "feedback.new", subject: "external" }); h.db.close();`;
  const script = `
    const runtime = await import(${JSON.stringify(new URL("../host/runtime.ts", import.meta.url).href)});
    const key = runtime.addKey("owner", "owner");
    runtime.ingest("app", { id: "seed", type: "feedback.new", subject: "seed" });
    const { makeHandler } = await import(${JSON.stringify(new URL("../host/server.ts", import.meta.url).href)});
    const app = makeHandler();
    const state = async () => (await app.handle(new Request("http://localhost/v1/state?before=1", { headers: { authorization: "Bearer " + key } }))).json();
    const before = await state();
    const { spawnSync } = await import("node:child_process");
    const write = spawnSync(process.execPath, ["--disable-warning=ExperimentalWarning", "--input-type=module", "-e", ${JSON.stringify(writerCode)}], { env: process.env, encoding: "utf8" });
    assert.equal(write.status, 0, write.stderr);
    runtime.createCard({ key: "local", kind: "ask", title: "local", text: "local", options: ["OK"] });
    const after = await state();
    const fresh = runtime.stateOf();
    assert.equal(after.sources.find(x => x.id === "app").events, fresh.sources.find(x => x.id === "app").events);
    assert.equal(after.totals.queued, fresh.totals.queued);
    app.close(); runtime.db.close();
  `;
  const child = spawnSync(
    process.execPath,
    [
      "--disable-warning=ExperimentalWarning",
      "--input-type=module",
      "-e",
      `import assert from "node:assert/strict"; ${script}`,
    ],
    {
      env: {
        ...process.env,
        AGENT_AUTOLOOP_HOME: `${process.env.AGENT_AUTOLOOP_HOME}/external-event`,
        AGENT_AUTOLOOP_RULES: process.env.AGENT_AUTOLOOP_RULES,
      },
      encoding: "utf8",
    },
  );
  assert.equal(child.status, 0, child.stderr);
});

test("external CLI run change then local card write refreshes queued totals", () => {
  const script = `
    import { copyFileSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
    const home = process.env.AGENT_AUTOLOOP_HOME;
    mkdirSync(home, { recursive: true });
    const rulesPath = home + "/rules.json";
    copyFileSync(${JSON.stringify(new URL("./rules.fixture.json", import.meta.url).pathname)}, rulesPath);
    const runtime = await import(${JSON.stringify(new URL("../host/runtime.ts", import.meta.url).href)});
    const key = runtime.addKey("owner", "owner");
    runtime.ingest("app", { id: "seed", type: "feedback.new", subject: "seed" });
    const { makeHandler } = await import(${JSON.stringify(new URL("../host/server.ts", import.meta.url).href)});
    const app = makeHandler();
    const state = async () => (await app.handle(new Request("http://localhost/v1/state?before=1", { headers: { authorization: "Bearer " + key } }))).json();
    const before = await state();
    const rules = JSON.parse(readFileSync(rulesPath, "utf8")); rules.rules = []; writeFileSync(rulesPath, JSON.stringify(rules));
    const cli = await import("node:child_process");
    const result = cli.spawnSync(process.execPath, ["--disable-warning=ExperimentalWarning", ${JSON.stringify(new URL("../bin/agent-autoloop.ts", import.meta.url).pathname)}, "check"], { env: process.env, encoding: "utf8" });
    assert.equal(result.status, 0, result.stderr);
    runtime.createCard({ key: "local", kind: "ask", title: "local", text: "local", options: ["OK"] });
    const after = await state();
    const fresh = runtime.stateOf();
    assert.equal(before.totals.queued, 1);
    assert.equal(after.totals.queued, fresh.totals.queued);
    assert.equal(after.totals.queued, 0);
    app.close(); runtime.db.close();
  `;
  const child = spawnSync(
    process.execPath,
    [
      "--disable-warning=ExperimentalWarning",
      "--input-type=module",
      "-e",
      `import assert from "node:assert/strict"; ${script}`,
    ],
    {
      env: {
        ...process.env,
        AGENT_AUTOLOOP_HOME: `${process.env.AGENT_AUTOLOOP_HOME}/external-cli`,
        AGENT_AUTOLOOP_RULES: `${process.env.AGENT_AUTOLOOP_HOME}/external-cli/rules.json`,
      },
      encoding: "utf8",
    },
  );
  assert.equal(child.status, 0, child.stderr);
});

test("full /v1/state caches heavy aggregates across reads and invalidates on run/event changes", async () => {
  const first = await call("/v1/state", { key: keys.owner });
  assert.equal(first.status, 200);
  const second = await call("/v1/state", { key: keys.owner });
  assert.equal(second.status, 200);
  assert.deepEqual(second.json.totals, first.json.totals);
  assert.deepEqual(second.json.spending, first.json.spending);
  assert.deepEqual(second.json.sources, first.json.sources);

  const beforeEvents = first.json.sources.find((s: any) => s.id === "app").events as number;
  const beforeDone = first.json.totals.done as number;
  const beforeToday = first.json.spending.today.rounds as number;

  const ingested = await call("/v1/events", {
    key: keys.app,
    body: { id: "cache-inv-1", type: "feedback.new", subject: "cache" },
  });
  assert.equal(ingested.status, 200);

  const afterIngest = await call("/v1/state", { key: keys.owner });
  assert.equal(afterIngest.json.sources.find((s: any) => s.id === "app").events, beforeEvents + 1);
  assert.equal(afterIngest.json.totals.queued, first.json.totals.queued + 1);

  const claimed = await call("/v1/work?claim=cache-c1&wait=0", { key: keys.w1 });
  assert.equal(claimed.status, 200);
  const job = claimed.json.job;
  assert.ok(job);
  const done = await call(`/v1/runs/${job.run}/result`, {
    key: job.token,
    body: { outcome: "done", summary: "ok", usage: { input: 100, output: 50, cost: 0.02 } },
  });
  assert.equal(done.status, 200);

  const afterDone = await call("/v1/state", { key: keys.owner });
  assert.equal(afterDone.json.totals.done, beforeDone + 1);
  assert.equal(afterDone.json.spending.today.rounds, beforeToday + 1);
});

test("on-demand card endpoints and cached /v1/state stay fast with 5,000 synthetic runs", async () => {
  const insert = hub.db.prepare("INSERT OR REPLACE INTO projections VALUES ('runs', ?, ?)");
  const finished = new Date().toISOString();
  hub.db.exec("BEGIN");
  for (let i = 10_000; i < 15_000; i++) {
    insert.run(
      String(i),
      JSON.stringify({
        id: i,
        rule: "意见",
        agent: "a1",
        grp: "g",
        lane: "",
        state: "done",
        attempts: 0,
        not_before: finished,
        created_at: finished,
        claimed_at: finished,
        finished_at: finished,
        usage: JSON.stringify({ input: 10, output: 5, cost: 0.001 }),
      }),
    );
  }
  hub.db.exec("COMMIT");
  // Trigger runs version bump via a real hub mutation so the cache sees the synthetic runs.
  const created = hub.createCard({
    key: "bench-card",
    kind: "ask",
    title: "@春玲 性能测试卡",
    text: "快不快",
    options: ["快"],
  });
  await call("/v1/events", { key: keys.app, body: { id: "bench-bump", type: "feedback.new", subject: "bench" } });

  const tCard0 = performance.now();
  const single = await call(`/v1/cards/${created.card}`, { key: keys.owner });
  const tCard = performance.now() - tCard0;
  assert.equal(single.status, 200);
  assert.ok(tCard < 100, `single card lookup took ${tCard.toFixed(1)}ms`);

  const tCards0 = performance.now();
  const cardsOnly = await call("/v1/state?view=cards", { key: keys.owner });
  const tCards = performance.now() - tCards0;
  assert.equal(cardsOnly.status, 200);
  assert.ok(tCards < 100, `cards-only state took ${tCards.toFixed(1)}ms`);

  // Prime full state cache once, then verify subsequent calls hit cache quickly.
  const cold = await call("/v1/state?before=1", { key: keys.owner });
  assert.equal(cold.status, 200);
  assert.ok(cold.json.totals.done >= 5000);

  const tHit0 = performance.now();
  const warm = await call("/v1/state?before=1", { key: keys.owner });
  const tHit = performance.now() - tHit0;
  assert.equal(warm.status, 200);
  assert.equal(warm.json.totals.done, cold.json.totals.done);
  assert.ok(tHit < 100, `cached /v1/state?before=1 took ${tHit.toFixed(1)}ms`);
});
