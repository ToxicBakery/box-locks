// Unit tests for plugins/hostpulse/watcher/box-locks.js using Node test runner.

import test from "node:test";
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";
import { resolve } from "node:path";

const pluginUrl = pathToFileURL(resolve("plugins/hostpulse/watcher/box-locks.js")).href;
const plugin = await import(pluginUrl);

class FakeNode {
  constructor(tagName) {
    this.tagName = tagName;
    this.className = "";
    this.textContent = "";
    this.style = {};
    this.attrs = new Map();
    this.children = [];
    this.listeners = new Map();
  }
  append(...nodes) {
    for (const n of nodes) this.children.push(n);
  }
  replaceChildren(...nodes) {
    this.children = [...nodes];
  }
  setAttribute(k, v) {
    this.attrs.set(k, String(v));
  }
  addEventListener(type, fn) {
    if (!this.listeners.has(type)) this.listeners.set(type, []);
    this.listeners.get(type).push(fn);
  }
  dispatch(type, ev = {}) {
    for (const fn of this.listeners.get(type) || []) fn(ev);
  }
}

function collectText(node) {
  let out = node.textContent || "";
  for (const child of node.children) {
    const t = collectText(child);
    if (t) out += (out ? " " : "") + t;
  }
  return out;
}

function findAll(node, pred, acc = []) {
  if (pred(node)) acc.push(node);
  for (const child of node.children) findAll(child, pred, acc);
  return acc;
}

function makeCtx(overrides = {}) {
  const tipCalls = [];
  let hideCalls = 0;

  const el = (tagName, cls, text) => {
    const node = new FakeNode(tagName);
    if (cls) node.className = cls;
    if (text != null) node.textContent = String(text);
    return node;
  };
  const badge = (text, tone) => el("span", `hp-badge hp-${tone || "muted"}`, text);
  const meter = (pct, tone) => {
    const m = el("div", "meter");
    const fill = el("i");
    fill.style.width = `${Math.max(0, Math.min(100, Number(pct) || 0))}%`;
    fill.datasetTone = tone || "accent";
    m.append(fill);
    return m;
  };
  const showTip = (x, y, rows) => tipCalls.push({ x, y, rows });
  const hideTip = () => {
    hideCalls += 1;
  };

  const ctx = {
    host: "workstation",
    meta: { name: "workstation" },
    sample: {},
    samples: [],
    offline: false,
    now: 1_766_269_000_000,
    colors: {
      cpu: "#257de0",
      good: "#0aac23",
      warning: "#fbb315",
      critical: "#dc3c3d",
    },
    state: {},
    ui: { el, badge, meter, showTip, hideTip },
    fmt: {
      ago: (ms) => {
        const s = Math.round(ms / 1000);
        if (s < 60) return `${s}s`;
        if (s < 3600) return `${Math.floor(s / 60)}m ${s % 60}s`;
        return `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
      },
    },
    ...overrides,
  };

  return {
    ctx,
    tipCalls,
    getHideCalls: () => hideCalls,
  };
}

test("exports plugin metadata", () => {
  assert.equal(plugin.tag, "box-locks");
  assert.equal(plugin.title, "Box Locks");
  assert.equal(typeof plugin.order, "number");
  assert.equal(typeof plugin.render, "function");
  assert.equal(typeof plugin.destroy, "function");
});

test("renders idle shared box clearly", () => {
  const container = new FakeNode("div");
  const { ctx } = makeCtx();
  plugin.render(
    container,
    {
      v: 1,
      box: "worker-01",
      class: "worker",
      tags: ["gpu"],
      mode: "shared",
      exclusive: false,
      slots_total: 2,
      slots_used: 0,
      slots_free: 2,
      queued: 0,
      slots: [
        { id: 1, state: "free" },
        { id: 2, state: "free" },
      ],
      updated_ms: ctx.now,
    },
    ctx,
  );

  const text = collectText(container);
  assert.match(text, /\bshared\b/);
  assert.match(text, /gpu/);
  assert.match(text, /0\/2 idle/);
  assert.match(text, /All 2 slots free/);
  const freeSegs = findAll(container, (n) => n.className.includes("bl-seg-free"));
  assert.equal(freeSegs.length, 2);
});

test("renders exclusive box with collapsed slot row and tooltip", () => {
  const container = new FakeNode("div");
  const { ctx, tipCalls, getHideCalls } = makeCtx();
  const now = ctx.now;
  plugin.render(
    container,
    {
      v: 1,
      box: "workstation",
      class: "workstation",
      mode: "shared",
      exclusive: true,
      allow_io: true,
      slots_total: 4,
      slots_used: 4,
      slots_free: 0,
      light_running: 1,
      queued: 2,
      queued_exclusive: 1,
      slots: [1, 2, 3, 4].map((id) => ({
        id,
        state: "busy",
        kind: "exclusive",
        job: "q700",
        agent: "agy-1",
        label: "bench-run",
        started_ms: now - 300_000,
        est_s: 1800,
        ends_ms: now + 1_500_000,
      })),
      next_queue: [
        {
          id: "q701",
          kind: "exclusive",
          agent: "cc-2",
          label: "bench-2",
          est_s: 900,
          eta_ms: now + 1_500_000,
          pinned: true,
        },
      ],
      updated_ms: now,
    },
    ctx,
  );

  const text = collectText(container);
  assert.match(text, /EXCLUSIVE/);
  assert.match(text, /I\/O open/);
  assert.match(text, /Exclusive \(4\/4\)/);
  assert.match(text, /2 queued \(1 excl\)/);
  assert.match(text, /1 light/);
  assert.match(text, /slots 1-4/);
  assert.match(text, /q700 · bench-run/);
  assert.match(text, /q701/);

  const exclSegs = findAll(container, (n) => n.className.includes("bl-seg-exclusive"));
  assert.equal(exclSegs.length, 4);

  const jobRows = findAll(container, (n) => n.className === "bl-job-row");
  assert.equal(jobRows.length, 1);

  jobRows[0].dispatch("mousemove", { clientX: 100, clientY: 200 });
  assert.equal(tipCalls.length, 1);
  const tipRows = tipCalls[0].rows;
  assert.ok(tipRows.some((r) => r[1] === "Light and copy I/O" && r[2] === "permitted"));

  // Destroying while tooltip is active hides the tooltip cleanly.
  plugin.destroy(container, { host: "workstation", state: ctx.state });
  assert.equal(getHideCalls(), 1);
});

test("renders overrun, drain notice, stale warning, and fallback meter safely", () => {
  const container = new FakeNode("div");
  const { ctx } = makeCtx();
  const now = ctx.now;
  plugin.render(
    container,
    {
      v: 1,
      box: "worker-02",
      mode: "drain",
      drained: false,
      mode_note: "<script>alert(1)</script> maintenance",
      mode_until_ms: now + 600_000,
      exclusive: false,
      slots_total: 2,
      slots_used: 1,
      slots_free: 1,
      slots: [
        {
          id: 1,
          state: "busy",
          kind: "shared",
          job: "q800",
          label: "long-job",
          started_ms: now - 4_200_000,
          est_s: 3600,
          ends_ms: now + 300_000,
          overrun: true,
        },
        { id: 2, state: "free" },
      ],
      updated_ms: now - 300_000,
    },
    ctx,
  );

  const text = collectText(container);
  assert.match(text, /Drain mode — new jobs are refused/);
  assert.match(text, /\+10m 0s over/);
  assert.match(text, /Box state is stale/);
  assert.equal(findAll(container, (n) => n.tagName === "script").length, 0);
  assert.equal(findAll(container, (n) => n.className.includes("bl-seg-overrun")).length, 1);

  // Fallback meter when slots array is absent.
  const c2 = new FakeNode("div");
  plugin.render(
    c2,
    {
      v: 1,
      box: "big",
      mode: "shared",
      exclusive: false,
      slots_total: 16,
      slots_used: 8,
      slots_free: 8,
      updated_ms: now,
    },
    ctx,
  );
  assert.equal(findAll(c2, (n) => n.className === "meter").length, 1);
});

test("renders light command stats, pressure badges, and per-agent tooltip", () => {
  const container = new FakeNode("div");
  const { ctx, tipCalls } = makeCtx();
  const now = ctx.now;
  plugin.render(
    container,
    {
      v: 1,
      box: "workstation",
      class: "workstation",
      mode: "shared",
      exclusive: false,
      slots_total: 4,
      slots_used: 0,
      slots_free: 4,
      light_running: 1,
      light_max: 4,
      light: {
        active: 1,
        max: 4,
        timeout_s: 60,
        recent: 34,
        rate_limit: 20,
        rate_window_s: 600,
        stats_window_s: 3600,
        agents: [
          { agent: "agent-1", count: 20, last_ms: now - 5_000 },
          { agent: "agent-2", count: 14, last_ms: now - 30_000 },
        ],
        waited: 3,
        wait_max_ms: 1800,
        saturated: 2,
        rate_refused: 4,
        timeouts: 1,
      },
      slots: [1, 2, 3, 4].map((id) => ({ id, state: "free" })),
      updated_ms: now,
    },
    ctx,
  );

  const text = collectText(container);
  assert.match(text, /Light/);
  assert.match(text, /rate limited/);
  assert.match(text, /1\/4 slots · 34 in 10m · peak 20\/20/);
  assert.match(text, /4 rate refused/);
  assert.match(text, /1 timeout/);
  assert.match(text, /3 waited \(max 1\.8s\)/);
  assert.match(text, /2x full/);

  const lightBoxes = findAll(container, (n) => n.className === "bl-light-box");
  assert.equal(lightBoxes.length, 1);
  lightBoxes[0].dispatch("mousemove", { clientX: 50, clientY: 60 });
  assert.equal(tipCalls.length, 1);
  const rows = tipCalls[0].rows;
  assert.ok(rows.some((r) => r[1] === "agent-1" && r[2].includes("20/20 (100%)")));
  assert.ok(rows.some((r) => r[1] === "Rate refusals (1h)" && r[2] === "4"));
  assert.ok(rows.some((r) => r[1] === "Slot waits (1h)" && r[2].includes("1.8s")));
});

test("renders 8-character project names on slots and queue rows with full names in tooltips", () => {
  const container = new FakeNode("div");
  const { ctx, tipCalls } = makeCtx();
  const now = ctx.now;
  plugin.render(
    container,
    {
      v: 1,
      box: "workstation",
      mode: "shared",
      exclusive: false,
      slots_total: 2,
      slots_used: 2,
      slots_free: 0,
      queued: 1,
      slots: [
        {
          id: 1,
          state: "busy",
          kind: "shared",
          job: "q901",
          project: "box-locks",
          agent: "agy-1",
          label: "build",
          started_ms: now - 60_000,
          est_s: 600,
          ends_ms: now + 540_000,
        },
        {
          id: 2,
          state: "busy",
          kind: "shared",
          job: "q902",
          project: "blaze",
          agent: "agy-2",
          started_ms: now - 30_000,
          est_s: 600,
          ends_ms: now + 570_000,
        },
      ],
      next_queue: [
        {
          id: "q903",
          kind: "shared",
          project: "injection-molding",
          agent: "agy-3",
          est_s: 900,
          eta_ms: now + 540_000,
        },
      ],
      updated_ms: now,
    },
    ctx,
  );

  const jobRows = findAll(container, (n) => n.className === "bl-job-row");
  assert.equal(jobRows.length, 2);
  const row1Text = collectText(jobRows[0]);
  const row2Text = collectText(jobRows[1]);
  assert.match(row1Text, /box-loc… · build/);
  assert.doesNotMatch(row1Text, /q901/);
  assert.match(row2Text, /blaze/);
  assert.doesNotMatch(row2Text, /q902/);
  assert.doesNotMatch(row2Text, /agy-2/);

  const queueRows = findAll(container, (n) => n.className === "bl-queue-row");
  assert.equal(queueRows.length, 1);
  const qText = collectText(queueRows[0]);
  assert.match(qText, /injecti…/);
  assert.doesNotMatch(qText, /q903/);

  jobRows[0].dispatch("mousemove", { clientX: 10, clientY: 20 });
  assert.ok(tipCalls[0].rows.some((r) => r[2] === "q901 (shared)"));
  assert.ok(tipCalls[0].rows.some((r) => r[1] === "Project" && r[2] === "box-locks"));

  queueRows[0].dispatch("mousemove", { clientX: 30, clientY: 40 });
  assert.ok(tipCalls[1].rows.some((r) => r[1] === "q903"));
  assert.ok(tipCalls[1].rows.some((r) => r[1] === "Project" && r[2] === "injection-molding"));
});

test("renders multi-slot shared queue badge as shared(N)", () => {
  const container = new FakeNode("div");
  const { ctx } = makeCtx();
  const now = ctx.now;
  plugin.render(
    container,
    {
      v: 1,
      box: "workstation",
      class: "workstation",
      mode: "shared",
      exclusive: false,
      slots_total: 4,
      slots_used: 2,
      slots_free: 2,
      queued: 1,
      slots: [
        { id: 1, state: "free" },
        { id: 2, state: "free" },
      ],
      next_queue: [
        {
          id: "q910",
          kind: "shared",
          slots: 3,
          project: "bigbuild",
          est_s: 600,
          eta_ms: now + 60_000,
        },
      ],
      updated_ms: now,
    },
    ctx,
  );
  const queueRows = findAll(container, (n) => n.className === "bl-queue-row");
  assert.equal(queueRows.length, 1);
  assert.match(collectText(queueRows[0]), /shared\(3\)/);
});
