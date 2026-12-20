// Hostpulse watcher plugin for box-locks (tag: "box-locks").
// Copy box-locks.js and box-locks.css into the watcher --plugin-dir folder.

export const tag = "box-locks";
export const title = "Box Locks";
export const order = 10;

const STALE_AFTER_MS = 120_000;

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

      const labelParts = [s.job, s.label || s.agent].filter(Boolean);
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

  // 5. Upcoming queued requests on this box.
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
      row.append(el("span", "hp-mono muted", String(item.id || "?")));
      row.append(
        badge(
          String(item.kind || "shared"),
          item.kind === "exclusive" ? "warning" : "muted",
        ),
      );

      const desc = [item.label || item.agent, fmtDurSec(item.est_s)].filter(Boolean).join(" · ");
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
