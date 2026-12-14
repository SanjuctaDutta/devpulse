"""Stage 5: sliding windows, spike/severity rules, baseline and cooldown.

How an alert is decided, per (repo, area):
  1. Bug reports are counted in 15-minute windows that slide every 5 minutes.
  2. "Normal" (the baseline) is a moving average of past counts for that key,
     learned as the stream runs. Spike windows are kept out of the baseline so
     one incident doesn't make the next one look normal.
  3. SPIKE fires when count >= spike_ratio x baseline AND count >= min_reports.
  4. SEVERITY fires immediately for any post labelled "security".
  5. COOLDOWN: within 30 minutes of an alert for the same key, further triggers
     update the existing incident instead of raising a new alarm.

The Beam pipeline uses exactly these functions, so the behaviour is tested here.
"""

from dataclasses import dataclass, field

from core.schema import to_iso


@dataclass(frozen=True)
class AlertConfig:
    window_size_s: int = 15 * 60
    window_period_s: int = 5 * 60
    spike_ratio: float = 3.0
    min_reports: int = 10
    cooldown_s: int = 30 * 60
    baseline_alpha: float = 0.2      # weight of the newest window in the moving average
    initial_baseline: float = 1.0    # assumed "normal" for a key we have never seen
    min_baseline: float = 1.0        # floor, so a quiet key never has a baseline of 0


@dataclass
class KeyState:
    """What the pipeline remembers per (repo, area) between windows."""
    baseline: float = 1.0
    windows_seen: int = 0
    last_alert_ts: float = None
    open_alert_id: str = None
    reports_in_incident: int = 0


@dataclass
class AlertDecision:
    status: str                      # "new" | "update" | "none"
    rule: str = None                 # "spike" | "severity"
    alert_id: str = None
    count: int = 0
    baseline: float = 0.0
    details: dict = field(default_factory=dict)


def sliding_window_starts(ts, size_s, period_s):
    """Start times of every sliding window that contains timestamp `ts` (seconds).

    With size 15 min and period 5 min, each event belongs to 3 windows.
    This mirrors Beam's SlidingWindows so the local runner behaves the same.
    """
    last_start = ts - (ts % period_s)
    starts = []
    start = last_start
    while start > ts - size_s:
        starts.append(start)
        start -= period_s
    return sorted(starts)


def alert_id_for(repo, area, ts):
    return f"{repo}|{area}|{int(ts)}"


def _open_or_update(state, config, repo, area, rule, ts, count):
    """Shared cooldown logic for both rules."""
    in_cooldown = (
        state.last_alert_ts is not None and ts - state.last_alert_ts < config.cooldown_s
    )
    if in_cooldown:
        state.reports_in_incident = max(state.reports_in_incident, count)
        return AlertDecision("update", rule, state.open_alert_id, count, state.baseline)
    state.last_alert_ts = ts
    state.open_alert_id = alert_id_for(repo, area, ts)
    state.reports_in_incident = count
    return AlertDecision("new", rule, state.open_alert_id, count, state.baseline)


def evaluate_window(state, config, repo, area, window_end_ts, count):
    """Apply the SPIKE rule to one window's count. Mutates and returns state."""
    baseline = max(state.baseline, config.min_baseline)
    is_spike = count >= config.min_reports and count >= config.spike_ratio * baseline
    if is_spike:
        decision = _open_or_update(state, config, repo, area, "spike", window_end_ts, count)
        decision.baseline = baseline
    else:
        # Only normal windows teach the baseline (exponential moving average).
        if state.windows_seen == 0:
            state.baseline = max(float(count), config.min_baseline)
        else:
            state.baseline = max(
                config.baseline_alpha * count + (1 - config.baseline_alpha) * state.baseline,
                config.min_baseline,
            )
        state.windows_seen += 1
        decision = AlertDecision("none", count=count, baseline=baseline)
    return state, decision


def evaluate_severity(state, config, repo, enriched_row, event_ts):
    """Apply the SEVERITY rule to one enriched post."""
    if enriched_row.get("type") != "security":
        return state, AlertDecision("none")
    decision = _open_or_update(state, config, repo, "security", "severity", event_ts, 1)
    decision.details = {"summary": enriched_row.get("summary", "")}
    return state, decision


def new_state(config):
    return KeyState(baseline=config.initial_baseline)


def alert_row(decision, repo, area, window_start_ts, window_end_ts, summaries):
    """Row for the BigQuery `alerts` table (one row per new alert or update)."""
    return {
        "alert_id": decision.alert_id,
        "status": decision.status,
        "rule": decision.rule,
        "repo_name": repo,
        "area": area,
        "window_start": to_iso(window_start_ts),
        "window_end": to_iso(window_end_ts),
        "report_count": decision.count,
        "baseline": round(decision.baseline, 2),
        "top_summaries": summaries[:5],
    }
