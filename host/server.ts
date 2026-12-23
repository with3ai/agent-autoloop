// What the kernel's doors need from this machine: the clock, a timer for the next deadline, long polls to wake, the
// rules file to watch, the log as a stream and the webhook plugins.
import { watch } from "node:fs";
import { dirname } from "node:path";
import type { SQLInputValue } from "node:sqlite";
import { RULES_FILE } from "./home.ts";
import { loadPlugin } from "./plugins.ts";
import * as hub from "./runtime.ts";
import { dayStart } from "../kernel/cron.ts";
import { AuthError, NotFound } from "../kernel/errors.ts";
import { iso, statement, type Row } from "../kernel/evolve.ts";
import { createHandler } from "../kernel/http.ts";
import { configuration } from "../kernel/query.ts";
import {
  cardsStateOf,
  countsOf,
  sourceEventCount,
  spendingOf,
  stateOf,
  type Spending,
  type StateView,
} from "../kernel/state.ts";

/** Past this setTimeout fires at once. */
const LONGEST_TIMER = 2147483647;
const DEFAULT_SQLITE_CACHE_KB = 32_768;
const MIN_SQLITE_CACHE_KB = 2_048;
const MAX_SQLITE_CACHE_KB = 262_144;
const SPENDING_BUCKET_MS = 10_000;

function sqliteCacheKb() {
  const raw = process.env.AGENT_AUTOLOOP_SQLITE_CACHE_KB;
  if (!raw) return DEFAULT_SQLITE_CACHE_KB;
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < MIN_SQLITE_CACHE_KB || parsed > MAX_SQLITE_CACHE_KB) {
    return DEFAULT_SQLITE_CACHE_KB;
  }
  return parsed;
}

function logStream(after: number, signal: AbortSignal, key: string) {
  let cursor = after;
  let unsubscribe = () => {};
  let stop = () => {};
  const detach = () => {
    unsubscribe();
    signal.removeEventListener("abort", stop);
  };
  let send = () => {};
  let stopped = false;
  return new ReadableStream({
    start(controller) {
      stop = () => {
        if (stopped) return;
        stopped = true;
        detach();
        controller.close();
      };
      send = () => {
        if (stopped) return;
        if (!hub.whose("owner", key)) return stop();
        if (controller.desiredSize! <= 0) return;
        for (const fact of hub.logAfter(cursor, 1)) {
          cursor = fact.seq;
          const message = `id: ${fact.seq}\nevent: fact\ndata: ${JSON.stringify(fact)}\n\n`;
          controller.enqueue(new TextEncoder().encode(message));
        }
      };
      unsubscribe = hub.onChange(send);
      signal.addEventListener("abort", stop, { once: true });
      if (signal.aborted) stop();
    },
    pull() {
      send();
    },
    cancel() {
      stopped = true;
      detach();
    },
  });
}

async function adaptWebhook(source: string, headers: Headers, body: string) {
  const adapter = hub.rules.sources[source]?.adapter;
  if (!adapter || !/^[a-z][a-z0-9-]*$/.test(adapter)) throw new NotFound("这个来源不收 Webhook");
  const translate = await loadPlugin(adapter, "source");
  const secret = process.env[`AGENT_AUTOLOOP_SECRET_${source.toUpperCase().replaceAll("-", "_")}`] ?? "";
  try {
    const events = translate({ headers: Object.fromEntries(headers), body, secret });
    return Array.isArray(events) ? events : [];
  } catch {
    throw new AuthError("验签没过");
  }
}

export function makeHandler(commit = "dev") {
  // Set SQLite page cache here (not in runtime.ts) so projection_meta.format stays unchanged on upgrade.
  hub.db.exec(`PRAGMA cache_size = -${sqliteCacheKb()}`);
  let timer: NodeJS.Timeout | undefined;
  let closed = false;
  const allCached = <T>(sql: string, params: SQLInputValue[] = []) =>
    statement(hub.db, sql)
      .all(...params)
      .map((row) => ({ ...row }) as T);
  const hasCollection = (collection: "runs" | "events") =>
    statement(hub.db, "SELECT 1 FROM projections WHERE collection=? LIMIT 1").get(collection) ? 1 : 0;
  let knownSeq = hub.getView().seq;
  let runsVer = 0;
  let eventsVer = 0;
  let countsCache: { key: string; value: Row[] } | null = null;
  let spendingCache: { key: string; value: { today: Spending; week: Spending } } | null = null;
  let sourceEventsCache: { key: string; counts: Map<string, number> } | null = null;
  const readState = (now: number, before?: number, viewMode?: StateView) => {
    const latest = hub.getView();
    if (latest.seq !== knownSeq) {
      knownSeq = latest.seq;
      runsVer++;
      eventsVer++;
    }
    const rules = configuration(latest);
    if (viewMode === "cards") return cardsStateOf(now, rules, { all: allCached, view: hub.view });
    const runsKey = `${runsVer}:${hasCollection("runs")}`;
    const eventsKey = `${eventsVer}:${hasCollection("events")}`;
    return stateOf(now, before, rules, {
      all: allCached,
      view: hub.view,
      unrouted: hub.unrouted,
      counts: (dayIso) => {
        const key = `${runsKey}:${dayIso}`;
        if (countsCache?.key === key) return countsCache.value;
        const value = countsOf(allCached, dayIso);
        countsCache = { key, value };
        return value;
      },
      spending: (at, timezone) => {
        const key = `${runsKey}:${iso(dayStart(at, timezone))}:${Math.floor(at / SPENDING_BUCKET_MS)}`;
        if (spendingCache?.key === key) return spendingCache.value;
        const value = spendingOf(allCached, at, timezone);
        spendingCache = { key, value };
        return value;
      },
      sourceEvents: (id) => {
        if (sourceEventsCache?.key !== eventsKey) sourceEventsCache = { key: eventsKey, counts: new Map() };
        const cached = sourceEventsCache.counts.get(id);
        if (cached !== undefined) return cached;
        const count = sourceEventCount(allCached, id);
        sourceEventsCache.counts.set(id, count);
        return count;
      },
    });
  };
  const waiting = new Set<{ until: number; done: () => void }>();
  const wake = () => {
    for (const waiter of [...waiting]) waiter.done();
  };
  const arm = () => {
    clearTimeout(timer);
    if (closed) return;
    const due = hub.one<{ at: number }>(
      "SELECT MIN(json_extract(data, '$.at')) AS at FROM projections WHERE collection='due'",
    );
    const next = Math.min(due?.at ?? Infinity, ...[...waiting].map((waiter) => waiter.until));
    if (!Number.isFinite(next)) return;
    const delay = Math.max(0, Math.min(LONGEST_TIMER, next - Date.now()));
    timer = setTimeout(() => {
      hub.tick();
      wake();
      arm();
    }, delay);
  };
  const unlisten = hub.onChange((type, facts) => {
    for (const fact of facts) {
      if (fact.seq > knownSeq + 1) {
        runsVer++;
        eventsVer++;
      }
      knownSeq = Math.max(knownSeq, fact.seq);
      if (fact.changes.some((change) => change.table === "runs")) runsVer++;
      if (fact.changes.some((change) => change.table === "events")) eventsVer++;
    }
    // Being seen wakes nobody, unless it changed a card.
    const justSeen = type === "heartbeat" || type === "channelSeen";
    if (!justSeen || facts.some((fact) => fact.changes.some((change) => change.table === "cards"))) wake();
    arm();
  });
  const watcher = watch(dirname(RULES_FILE), (_event, file) => {
    if (file !== RULES_FILE.split("/").at(-1)) return;
    hub.tick();
    arm();
  });
  const handle = createHandler({
    commit,
    now: Date.now,
    view: hub.getView,
    environment: hub.environment,
    dispatch: hub.execute,
    state: readState,
    why: hub.why,
    card: hub.cardByToken,
    wait(until, signal) {
      return new Promise((resolve) => {
        const waiter = {
          until,
          done() {
            waiting.delete(waiter);
            signal.removeEventListener("abort", waiter.done);
            resolve();
          },
        };
        waiting.add(waiter);
        signal.addEventListener("abort", waiter.done, { once: true });
        if (signal.aborted) waiter.done();
        arm();
      });
    },
    stream: logStream,
    adapt: adaptWebhook,
  });
  hub.tick();
  arm();
  return {
    handle,
    close() {
      closed = true;
      clearTimeout(timer);
      watcher.close();
      unlisten();
      wake();
    },
  };
}
