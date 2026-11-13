import type { JobSummaryHistoryEntry } from "../types";

function formatTime(ms: number): string {
  return new Date(ms).toLocaleTimeString("en-US", {
    hour: "2-digit",
    minute: "2-digit",
  });
}

export interface CountPoint {
  time: number;
  label: string;
  pending: number;
  running: number;
}

// Number of tasks that completed during the one grid step ending at `time`.
export interface RatePoint {
  time: number;
  label: string;
  completedSuccess: number;
  completedError: number;
  failed: number;
}

const MIN_STEP_MS = 5_000;
const MAX_SAMPLES = 1000;
const ACTIVE_STATES = new Set(["claimed", "running", "writing"]);

interface Snapshot {
  time: number;
  pending: number;
  running: number;
  success: number;
  error: number;
  failed: number;
}

function toSnapshot(h: JobSummaryHistoryEntry): Snapshot {
  const s: Snapshot = {
    time: new Date(h.timestamp).getTime(),
    pending: 0,
    running: 0,
    success: 0,
    error: 0,
    failed: 0,
  };
  for (const tc of h.tasks) {
    if (tc.state === "pending") s.pending += tc.count;
    else if (ACTIVE_STATES.has(tc.state)) s.running += tc.count;
    else if (tc.state === "success") s.success += tc.count;
    else if (tc.state === "error") s.error += tc.count;
    else if (tc.state === "failed" || tc.state === "killed")
      s.failed += tc.count;
  }
  return s;
}

const round2 = (x: number) => Math.round(x * 100) / 100;

// Derives CountPoint/RatePoint series from JobSummaryHistory snapshots,
// resampled onto a uniform grid (5s, or range/1000 if larger). Snapshots are
// written at irregular intervals, so each grid time uses the most recent
// snapshot at or before it. Each rate point is the difference in cumulative
// completed counts between consecutive grid times (tasks completed in that
// step), so completions show up in the step in which a snapshot first saw them.
export function computeTimeSeriesFromHistory(
  history: JobSummaryHistoryEntry[]
): { counts: CountPoint[]; rates: RatePoint[] } {
  if (history.length === 0) return { counts: [], rates: [] };

  const snaps = history.map(toSnapshot).sort((a, b) => a.time - b.time);
  const start = snaps[0].time;
  const end = snaps[snaps.length - 1].time;
  // At least 5s per step, and coarser for long ranges so there are at most
  // ~MAX_SAMPLES points.
  const stepMs = Math.max(MIN_STEP_MS, (end - start) / MAX_SAMPLES);

  const counts: CountPoint[] = [];
  const rates: RatePoint[] = [];

  let idx = 0; // last snapshot with time <= t
  let prev: { success: number; error: number; failed: number } | null = null;

  for (let t = start; ; t += stepMs) {
    const tt = Math.min(t, end);
    while (idx + 1 < snaps.length && snaps[idx + 1].time <= tt) idx++;
    const a = snaps[idx];

    counts.push({
      time: tt,
      label: formatTime(tt),
      pending: a.pending,
      running: a.running,
    });

    const cum = { success: a.success, error: a.error, failed: a.failed };
    if (prev) {
      rates.push({
        time: tt,
        label: formatTime(tt),
        completedSuccess: round2(Math.max(0, cum.success - prev.success)),
        completedError: round2(Math.max(0, cum.error - prev.error)),
        failed: round2(Math.max(0, cum.failed - prev.failed)),
      });
    }
    prev = cum;

    if (t >= end) break;
  }

  return { counts, rates };
}
