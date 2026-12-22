// Hostpulse watcher plugin for box-locks (tag: "box-locks").
// Copy box-locks.js and box-locks.css into the watcher --plugin-dir folder.

export const tag = "box-locks";
export const title = "Box Locks";
export const order = 10;

const STALE_AFTER_MS = 120_000;
const PROJECT_MAX_CHARS = 8;

function fmtProject(name) {
  if (typeof name !== "string") return "";
  const trimmed = name.trim();
  if (!trimmed) return "";
  const chars = Array.from(trimmed);
  if (chars.length <= PROJECT_MAX_CHARS) return trimmed;
  return `${chars.slice(0, PROJECT_MAX_CHARS - 1).join("")}…`;
}

function modePresentation(data) {
  const mode = typeof data.mode === "string" && data.mode ? data.mode : "unknown";
  if (mode === "drain" && data.drained === true) {
    return { text: "drained", tone: "good" };
  }
  if (mode === "shared") return { text: "shared", tone: "good" };
  if (mode === "exclusive-only") return { text: "exclusive-only", tone: "warning" };
  if (mode === "drain") return { text: "drain", tone: "warning" };
  if (mode === "hold") return { text: "hold", tone: "warning" };
  if (mode === "off") return { text: "off", tone: "critical" };
  return { text: mode, tone: "muted" };
}

function fmtClock(ms) {
  if (typeof ms !== "number" || !Number.isFinite(ms)) return null;
  const d = new Date(ms);
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  return `${hh}:${mm}`;
}

function fmtDurSec(sec) {
  if (typeof sec !== "number" || !Number.isFinite(sec) || sec <= 0) return "0s";
  const total = Math.round(sec);
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  if (h > 0 && m > 0) return `${h}h${m}m`;
  if (h > 0) return `${h}h`;
  if (m > 0) return `${m}m`;
  return `${s}s`;
}

function fmtWaitMs(ms) {
  if (typeof ms !== "number" || !Number.isFinite(ms) || ms <= 0) return "0ms";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  return `${(ms / 1000).toFixed(1)}s`;
}

function fmtSlotRange(ids) {
  const sorted = [...ids].sort((a, b) => a - b);
  if (sorted.length === 0) return "slot ?";
  if (sorted.length === 1) return `#${sorted[0]}`;
  const first = sorted[0];
  const last = sorted[sorted.length - 1];
  const contiguous =
    sorted.length === last - first + 1 && sorted.every((n, i) => n === first + i);
  if (contiguous) return `slots ${first}-${last}`;
  return `slots ${sorted.join(",")}`;
}

function overrunMs(slot, now) {
  if (!slot || slot.state !== "busy") return 0;
  if (typeof slot.started_ms === "number" && typeof slot.est_s === "number" && slot.est_s > 0) {
    const diff = now - (slot.started_ms + slot.est_s * 1000);
    if (diff > 0) return diff;
  }
  return slot.overrun ? 1 : 0;
}

function isOverrun(slot, now) {
  return overrunMs(slot, now) > 0;
}

function groupBusySlots(slots) {
  const groups = [];
  const byJob = new Map();

  for (const slot of slots) {
    if (!slot || slot.state !== "busy") continue;
    const id = typeof slot.id === "number" ? slot.id : null;
    const key =
      typeof slot.job === "string" && slot.job
        ? `job:${slot.job}`
        : slot.kind === "exclusive"
          ? `excl:${slot.agent || ""}:${slot.label || ""}:${slot.started_ms || ""}`
          : null;

    if (key && byJob.has(key)) {
      const grp = byJob.get(key);
      if (id != null) grp.ids.push(id);
      continue;
    }

    const grp = {
      ids: id != null ? [id] : [],
      slot,
    };
    groups.push(grp);
    if (key) byJob.set(key, grp);
  }

  for (const g of groups) g.ids.sort((a, b) => a - b);
  groups.sort((a, b) => (a.ids[0] ?? 0) - (b.ids[0] ?? 0));
  return groups;
}

function buildSlotTipRows(ids, slot, data, ctx) {
  const now = typeof ctx.now === "number" ? ctx.now : Date.now();
  const slotLabel = fmtSlotRange(ids);
  if (!slot || slot.state !== "busy") {
    return [[ctx.colors.good, slotLabel, "free"]];
  }

  const over = overrunMs(slot, now);
  const isExcl = slot.kind === "exclusive";
  const dotColor = over > 0 ? ctx.colors.critical : isExcl ? ctx.colors.warning : ctx.colors.cpu;
  const kindText = typeof slot.kind === "string" && slot.kind ? slot.kind : "busy";
  const rows = [[dotColor, slotLabel, slot.job ? `${slot.job} (${kindText})` : kindText]];

  if (slot.project) rows.push([null, "Project", String(slot.project)]);
  if (slot.agent) rows.push([null, "Agent", String(slot.agent)]);
  if (slot.label) rows.push([null, "Label", String(slot.label)]);
  if (typeof slot.started_ms === "number") {
    const startClock = fmtClock(slot.started_ms);
    const elapsed = now > slot.started_ms ? ` (${ctx.fmt.ago(now - slot.started_ms)} ago)` : "";
    rows.push([null, "Started", `${startClock || ""}${elapsed}`.trim()]);
  }
  if (typeof slot.est_s === "number" && slot.est_s > 0 && !slot.approx) {
    rows.push([null, "Estimate", fmtDurSec(slot.est_s)]);
  }
  if (typeof slot.ends_ms === "number") {
    const tilde = slot.approx ? "~" : "";
    rows.push([null, "Ends", `${tilde}${fmtClock(slot.ends_ms) || ""}`]);
  }
  if (over > 1000) {
    rows.push([ctx.colors.critical, "Over estimate", `+${ctx.fmt.ago(over)}`]);
  } else if (slot.overrun) {
    rows.push([ctx.colors.critical, "Over estimate", "yes"]);
  }
  if (isExcl) {
    rows.push([null, "Light and copy I/O", data.allow_io ? "permitted" : "blocked"]);
  }
  if (slot.foreign) {
    rows.push([null, "Source", "foreign lock"]);
  }
  return rows;
}

function buildQueueTipRows(item, ctx) {
  const isExcl = item.kind === "exclusive";
  const color = isExcl ? ctx.colors.warning : ctx.colors.cpu;
  const rows = [[color, String(item.id || "queued"), String(item.kind || "shared")]];
  if (item.project) rows.push([null, "Project", String(item.project)]);
  if (item.agent) rows.push([null, "Agent", String(item.agent)]);
  if (item.label) rows.push([null, "Label", String(item.label)]);
  if (typeof item.est_s === "number" && item.est_s > 0) {
    rows.push([null, "Estimate", fmtDurSec(item.est_s)]);
  }
  if (typeof item.eta_ms === "number") {
    const tilde = item.approx ? "~" : "";
    rows.push([null, "ETA", `${tilde}${fmtClock(item.eta_ms) || ""}`]);
  } else {
    rows.push([null, "ETA", "unknown"]);
  }
  if (item.pinned) rows.push([null, "Target", "pinned"]);
  if (item.reason) rows.push([ctx.colors.warning, "Blocked", String(item.reason)]);
  return rows;
}

function normalizeLight(data) {
  const raw = data && typeof data.light === "object" && data.light ? data.light : null;
  const active = Math.max(
    0,
    Number(raw && raw.active != null ? raw.active : data.light_running) || 0,
  );
  const max = Math.max(0, Number(raw && raw.max != null ? raw.max : data.light_max) || 0);
  const recent = Math.max(0, Number(raw && raw.recent) || 0);
  const rateLimit =
    raw && typeof raw.rate_limit === "number" && raw.rate_limit > 0
      ? Math.round(raw.rate_limit)
      : null;
  const rateWindowS =
    raw && typeof raw.rate_window_s === "number" && raw.rate_window_s > 0
      ? Math.round(raw.rate_window_s)
      : null;
  const timeoutS =
    raw && typeof raw.timeout_s === "number" && raw.timeout_s > 0
      ? Math.round(raw.timeout_s)
      : null;
  const statsWindowS =
    raw && typeof raw.stats_window_s === "number" && raw.stats_window_s > 0
      ? Math.round(raw.stats_window_s)
      : 3600;
  const agents = raw && Array.isArray(raw.agents) ? raw.agents.filter((a) => a && a.agent) : [];
  const waited = Math.max(0, Number(raw && raw.waited) || 0);
  const waitMaxMs = Math.max(0, Number(raw && raw.wait_max_ms) || 0);
  const saturated = Math.max(0, Number(raw && raw.saturated) || 0);
  const busyRefused = Math.max(0, Number(raw && raw.busy_refused) || 0);
  const rateRefused = Math.max(0, Number(raw && raw.rate_refused) || 0);
  const exclRefused = Math.max(0, Number(raw && raw.excl_refused) || 0);
  const timeouts = Math.max(0, Number(raw && raw.timeouts) || 0);
  const topAgentCount = agents.reduce((acc, a) => Math.max(acc, Number(a.count) || 0), 0);

  return {
    present: raw != null || max > 0 || active > 0,
    active,
    max,
    recent,
    rateLimit,
    rateWindowS,
    timeoutS,
    statsWindowS,
    agents,
    topAgentCount,
    waited,
    waitMaxMs,
    saturated,
    busyRefused,
    rateRefused,
    exclRefused,
    timeouts,
  };
}

function buildLightTipRows(light, ctx) {
  const now = typeof ctx.now === "number" ? ctx.now : Date.now();
  const rows = [[ctx.colors.cpu, "Light slots", `${light.active} / ${light.max}`]];
  if (light.timeoutS) {
    rows.push([null, "Timeout limit", fmtDurSec(light.timeoutS)]);
  }
  if (light.rateLimit && light.rateWindowS) {
    rows.push([
      null,
      "Rate limit",
      `${light.rateLimit} / ${fmtDurSec(light.rateWindowS)} per agent`,
    ]);
    rows.push([null, `Total (${fmtDurSec(light.rateWindowS)})`, String(light.recent)]);
  } else {
    rows.push([null, "Rate limit", "disabled"]);
  }

  for (const a of light.agents) {
    const cnt = Math.max(0, Number(a.count) || 0);
    const pct = light.rateLimit ? Math.round((cnt / light.rateLimit) * 100) : null;
    const color =
      pct != null && pct >= 95
        ? ctx.colors.critical
        : pct != null && pct >= 75
          ? ctx.colors.warning
          : ctx.colors.cpu;
    const lastText =
      typeof a.last_ms === "number" && now >= a.last_ms
        ? ` · ${ctx.fmt.ago(now - a.last_ms)} ago`
        : "";
    const val = light.rateLimit ? `${cnt}/${light.rateLimit} (${pct}%)${lastText}` : `${cnt}${lastText}`;
    rows.push([color, String(a.agent), val]);
  }

  const win = fmtDurSec(light.statsWindowS);
  if (light.rateRefused > 0) {
    rows.push([ctx.colors.critical, `Rate refusals (${win})`, String(light.rateRefused)]);
  }
  if (light.busyRefused > 0) {
    rows.push([ctx.colors.critical, `Busy refusals (${win})`, String(light.busyRefused)]);
  }
  if (light.timeouts > 0) {
    rows.push([ctx.colors.critical, `Timeouts (${win})`, String(light.timeouts)]);
  }
  if (light.waited > 0) {
    rows.push([
      ctx.colors.warning,
      `Slot waits (${win})`,
      `${light.waited} (max ${fmtWaitMs(light.waitMaxMs)})`,
    ]);
  }
  if (light.saturated > 0) {
    rows.push([ctx.colors.warning, `Times full (${win})`, String(light.saturated)]);
  }
  if (light.exclRefused > 0) {
    rows.push([null, `Exclusive blocks (${win})`, String(light.exclRefused)]);
  }
  return rows;
}

function attachTip(node, getRows, ctx) {
  node.addEventListener("mousemove", (ev) => {
    ctx.state.tipActive = true;
    ctx.state.hideTip = ctx.ui.hideTip;
    ctx.ui.showTip(ev.clientX, ev.clientY, getRows());
  });
  node.addEventListener("mouseleave", () => {
    ctx.state.tipActive = false;
    ctx.ui.hideTip();
  });
}

function formatUsageSummary(slotsUsed, slotsTotal, exclusive, queued, queuedExcl, light, copies) {
  const parts = [];
  if (exclusive) {
    parts.push(`Exclusive (${slotsUsed}/${slotsTotal})`);
  } else if (slotsUsed === 0) {
    parts.push(`0/${slotsTotal} idle`);
  } else {
    parts.push(`${slotsUsed}/${slotsTotal} slots`);
  }
  if (queued > 0) {
    parts.push(queuedExcl > 0 ? `${queued} queued (${queuedExcl} excl)` : `${queued} queued`);
  }
  if (light > 0) parts.push(`${light} light`);
  if (copies > 0) parts.push(copies === 1 ? "1 copy" : `${copies} copies`);
  return parts.join(" · ");
}

export function render(container, rawData, ctx) {
  const { el, badge, meter } = ctx.ui;
  const data = rawData && typeof rawData === "object" ? rawData : {};
  const now = typeof ctx.now === "number" ? ctx.now : Date.now();

  const slots = Array.isArray(data.slots) ? data.slots : [];
  const slotsTotal =
    typeof data.slots_total === "number" && Number.isFinite(data.slots_total)
      ? Math.max(0, Math.round(data.slots_total))
      : slots.length;
  const slotsUsed =
    typeof data.slots_used === "number" && Number.isFinite(data.slots_used)
      ? Math.max(0, Math.round(data.slots_used))
      : slots.filter((s) => s && s.state === "busy").length;
  const exclusive =
    data.exclusive === true || slots.some((s) => s && s.state === "busy" && s.kind === "exclusive");
  const queued = Math.max(0, Number(data.queued) || 0);
  const queuedExcl = Math.max(0, Number(data.queued_exclusive) || 0);
  const light = Math.max(0, Number(data.light_running) || 0);
  const copies = Math.max(0, Number(data.copies_running) || 0);

  const root = el("div", "bl-root");

  // 1. Header row: mode, exclusive badge, class/tags, and slot usage counts.
  const head = el("div", "bl-head");
  const mp = modePresentation(data);
  head.append(badge(mp.text, mp.tone));

  if (exclusive) {
    head.append(badge("EXCLUSIVE", "warning"));
    if (data.allow_io) {
      head.append(badge("I/O open", "accent"));
    }
  }
  if (typeof data.class === "string" && data.class && data.class !== data.box) {
    head.append(el("span", "muted", data.class));
  }
  if (Array.isArray(data.tags)) {
    for (const t of data.tags) {
      if (t != null && String(t)) head.append(badge(String(t), "accent"));
    }
  }

  const summaryText = formatUsageSummary(
    slotsUsed,
    slotsTotal,
    exclusive,
    queued,
    queuedExcl,
    light,
    copies,
  );
  head.append(el("span", "muted bl-counts", summaryText));
  root.append(head);

  // 2. Maintenance or owner mode notice when present.
  const noticeParts = [];
  let noticeTone = "muted";
  if (data.mode === "drain") {
    if (data.drained === true) {
      noticeParts.push("Drained (idle) — ready for maintenance");
      noticeTone = "good";
    } else {
      noticeParts.push("Drain mode — new jobs are refused");
      noticeTone = "warning";
    }
  } else if (data.mode === "hold") {
    noticeTone = "warning";
  } else if (data.mode === "off") {
    noticeTone = "critical";
  }
  if (typeof data.mode_until_ms === "number" && Number.isFinite(data.mode_until_ms)) {
    const untilClock = fmtClock(data.mode_until_ms);
    if (untilClock) {
      const passed = data.mode_until_ms <= now ? " (time passed)" : "";
      noticeParts.push(`until ${untilClock}${passed}`);
    }
  }
  if (typeof data.mode_note === "string" && data.mode_note.trim()) {
    noticeParts.push(data.mode_note.trim());
  }
  if (noticeParts.length > 0) {
    root.append(el("div", `bl-notice bl-notice-${noticeTone}`, noticeParts.join(" · ")));
  }

  // 3. Segmented slot bar (or fallback meter when per-slot array is absent).
  if (slots.length > 0) {
    const bar = el("div", "bl-slot-bar");
    bar.style.gridTemplateColumns = `repeat(${slots.length}, minmax(0, 1fr))`;
    bar.setAttribute(
      "aria-label",
      exclusive
        ? `Exclusive lock on ${slotsUsed} of ${slotsTotal} slots`
        : `${slotsUsed} of ${slotsTotal} slots busy`,
    );

    for (const slot of slots) {
      const busy = slot && slot.state === "busy";
      const over = busy && isOverrun(slot, now);
      const isExclSlot = busy && (slot.kind === "exclusive" || exclusive);
      const cls = !busy
        ? "bl-seg bl-seg-free"
        : over
          ? "bl-seg bl-seg-overrun"
          : isExclSlot
            ? "bl-seg bl-seg-exclusive"
            : "bl-seg bl-seg-shared";
      const seg = el("span", cls);
      const slotId = typeof slot?.id === "number" ? slot.id : 0;
      attachTip(seg, () => buildSlotTipRows([slotId], slot, data, ctx), ctx);
      bar.append(seg);
    }
    root.append(bar);
  } else if (slotsTotal > 0) {
    const pct = (slotsUsed / slotsTotal) * 100;
    const tone = exclusive ? "warning" : pct >= 100 ? "warning" : "accent";
    root.append(meter(pct, tone));
  }

  // 4. Active job rows (grouped by job so an exclusive lock shows as one row).
  const groups = groupBusySlots(slots);
  if (groups.length > 0) {
    const jobsList = el("div", "bl-jobs");
    for (const grp of groups) {
      const s = grp.slot;
      const isExclJob = s.kind === "exclusive";
      const over = overrunMs(s, now);
      const row = el("div", "bl-job-row");

      row.append(el("span", "hp-mono muted", fmtSlotRange(grp.ids)));
      row.append(
        badge(
          isExclJob ? "exclusive" : s.kind === "legacy" ? "legacy" : "shared",
          over > 0 ? "critical" : isExclJob ? "warning" : "accent",
        ),
      );

      const proj = fmtProject(s.project);
      const primary = proj || s.job;
      const detail = s.label || (!proj ? s.agent : "");
      const labelParts = [primary, detail].filter(Boolean);
      const text = labelParts.length > 0 ? labelParts.join(" · ") : "active job";
      row.append(el("span", "bl-job-text", text));

      if (over > 1000) {
        row.append(el("span", "hp-mono bl-job-end bl-overrun-text", `+${ctx.fmt.ago(over)} over`));
      } else if (typeof s.ends_ms === "number") {
        const tilde = s.approx ? "~" : "";
        const clock = fmtClock(s.ends_ms);
        if (clock) {
          row.append(el("span", "hp-mono muted bl-job-end", `ends ${tilde}${clock}`));
        }
      }

      attachTip(row, () => buildSlotTipRows(grp.ids, s, data, ctx), ctx);
      jobsList.append(row);
    }
    root.append(jobsList);
  } else if (slotsUsed === 0) {
    const idleText =
      slotsTotal > 0 ? `All ${slotsTotal} slots free` : "No slots configured";
    root.append(el("div", "muted bl-idle", idleText));
  }

  // 5. Light command concurrency, rate usage, and pressure signals.
  const lightStats = normalizeLight(data);
  if (lightStats.present) {
    const lightBox = el("div", "bl-light-box");
    const lightHead = el("div", "bl-light-head");
    lightHead.append(el("span", "muted", "Light"));

    const ratePct =
      lightStats.rateLimit && lightStats.topAgentCount > 0
        ? (lightStats.topAgentCount / lightStats.rateLimit) * 100
        : 0;
    const concPct = lightStats.max > 0 ? (lightStats.active / lightStats.max) * 100 : 0;
    const utilPct = Math.max(ratePct, concPct);

    if (lightStats.rateRefused > 0) {
      lightHead.append(badge("rate limited", "critical"));
    } else if (lightStats.busyRefused > 0) {
      lightHead.append(badge("slots refused", "critical"));
    } else if (lightStats.timeouts > 0) {
      lightHead.append(badge("timeouts", "critical"));
    } else if (
      ratePct >= 80 ||
      lightStats.waited > 0 ||
      lightStats.saturated > 0 ||
      (lightStats.max > 0 && lightStats.active >= lightStats.max)
    ) {
      lightHead.append(badge("high load", "warning"));
    } else if (lightStats.active > 0) {
      lightHead.append(badge(`${lightStats.active}/${lightStats.max} active`, "accent"));
    }

    const statParts = [`${lightStats.active}/${lightStats.max} slots`];
    if (lightStats.rateWindowS) {
      statParts.push(`${lightStats.recent} in ${fmtDurSec(lightStats.rateWindowS)}`);
    } else {
      statParts.push("rate off");
    }
    if (lightStats.rateLimit && lightStats.topAgentCount > 0) {
      statParts.push(`peak ${lightStats.topAgentCount}/${lightStats.rateLimit}`);
    }
    lightHead.append(el("span", "muted bl-counts", statParts.join(" · ")));
    lightBox.append(lightHead);

    if (utilPct > 0) {
      const mTone =
        utilPct >= 95 || lightStats.rateRefused > 0 || lightStats.busyRefused > 0
          ? "critical"
          : utilPct >= 75 || lightStats.waited > 0 || lightStats.saturated > 0
            ? "warning"
            : "accent";
      lightBox.append(meter(utilPct, mTone));
    }

    const alerts = [];
    if (lightStats.rateRefused > 0) {
      alerts.push(badge(`${lightStats.rateRefused} rate refused`, "critical"));
    }
    if (lightStats.busyRefused > 0) {
      alerts.push(badge(`${lightStats.busyRefused} busy refused`, "critical"));
    }
    if (lightStats.timeouts > 0) {
      const lbl = lightStats.timeouts === 1 ? "1 timeout" : `${lightStats.timeouts} timeouts`;
      alerts.push(badge(lbl, "critical"));
    }
    if (lightStats.waited > 0) {
      alerts.push(
        badge(`${lightStats.waited} waited (max ${fmtWaitMs(lightStats.waitMaxMs)})`, "warning"),
      );
    }
    if (lightStats.saturated > 0) {
      alerts.push(badge(`${lightStats.saturated}x full`, "warning"));
    }
    if (lightStats.exclRefused > 0) {
      alerts.push(badge(`${lightStats.exclRefused} excl blocked`, "muted"));
    }
    if (alerts.length > 0) {
      const alertRow = el("div", "bl-light-alerts");
      alertRow.append(...alerts);
      lightBox.append(alertRow);
    }

    attachTip(lightBox, () => buildLightTipRows(lightStats, ctx), ctx);
    root.append(lightBox);
  }

  // 6. Upcoming queued requests on this box.
  const nextQueue = Array.isArray(data.next_queue) ? data.next_queue : [];
  if (nextQueue.length > 0) {
    const qBox = el("div", "bl-queue-box");
    const qHeader =
      queued > nextQueue.length
        ? `Queue (${queued}, next ${nextQueue.length})`
        : `Queue (${queued || nextQueue.length})`;
    qBox.append(el("div", "bl-queue-title", qHeader));

    const qList = el("div", "bl-queue-list");
    for (const item of nextQueue) {
      if (!item || typeof item !== "object") continue;
      const row = el("div", "bl-queue-row");
      const qProj = fmtProject(item.project);
      row.append(el("span", "hp-mono muted", qProj || String(item.id || "?")));
      const qKind =
        item.kind === "shared" && typeof item.slots === "number" && item.slots > 1
          ? `shared(${item.slots})`
          : String(item.kind || "shared");
      row.append(
        badge(
          qKind,
          item.kind === "exclusive" ? "warning" : "muted",
        ),
      );

      const desc = [item.label || (!qProj ? item.agent : ""), fmtDurSec(item.est_s)]
        .filter(Boolean)
        .join(" · ");
      row.append(el("span", "bl-queue-text muted", desc));

      const etaText =
        typeof item.eta_ms === "number"
          ? `ETA ${item.approx ? "~" : ""}${fmtClock(item.eta_ms) || ""}`
          : "ETA ?";
      row.append(el("span", "hp-mono muted bl-queue-eta", etaText));

      attachTip(row, () => buildQueueTipRows(item, ctx), ctx);
      qList.append(row);
    }
    qBox.append(qList);
    root.append(qBox);
  }

  // 6. Stale publisher check (shown only while the host itself is live).
  if (
    !ctx.offline &&
    typeof data.updated_ms === "number" &&
    Number.isFinite(data.updated_ms) &&
    now - data.updated_ms > STALE_AFTER_MS
  ) {
    root.append(
      el("div", "bl-stale", `Box state is stale (${ctx.fmt.ago(now - data.updated_ms)} old)`),
    );
  }

  container.replaceChildren(root);
}

export function destroy(_container, ctx) {
  if (ctx && ctx.state && ctx.state.tipActive && typeof ctx.state.hideTip === "function") {
    ctx.state.tipActive = false;
    ctx.state.hideTip();
  }
}
