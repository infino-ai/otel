#!/usr/bin/env python3
"""e2e_check: multi-point loss accounting for the infino-otel pipeline.

The historical "57k metrics lost" bug was measured as ``expected - infino
count`` and the expected figure assumed a fixed rows-per-record expansion —
so the "loss" could have been a wrong *expectation*, not real loss. This tool
removes the assumption: it counts records at **every boundary** of the e2e
path and reconciles them, so any shortfall is localized to a specific hop.

Pipeline and the counters read at each hop (all read live, no daemon changes):

    telemetrygen --OTLP--> collector --JetStream--> NATS --pull--> daemon --append--> Infino

  * collector  (otelcol internal telemetry, Prometheus ``:8888``)
        otelcol_receiver_accepted_{log_records|metric_data_points|spans}
        otelcol_exporter_sent_{log_records|metric_data_points|spans}
        otelcol_*_refused_*  (drop counters)
  * daemon     (infino-otel Prometheus, ``:8080``)
        infino_otel_rows_received_total{signal}         rows decoded off the wire
        infino_otel_infino_rows_appended_total{signal}  rows durably appended
        infino_otel_messages_received_total / _acked_total
        infino_otel_decode_errors_total / infino_errors_total
        infino_otel_pending_messages / nats_backlog / nats_ack_pending (gauges)
  * Infino     (ground truth)   SELECT COUNT(*) FROM <table>
  * NATS       (debug only)     stream state + per-durable ack_floor/delivered

The isolation chain, per signal (our generator is 1 source-unit -> 1 row for
all three signals, so the units line up; a deviation is reported as
``expansion``):

    intended >= otelcol_accepted >= otelcol_sent ~ rows_received
             >= rows_appended >= infino_count

A strict gap at each arrow tells us where the rows went:
    intended > accepted        generator/OTLP delivered fewer than asked
    accepted > sent            collector dropped (batch overflow / refused)
    sent > rows_received       lost between NATS export and decode (or unit mismatch)
    rows_received > rows_appended   OUR BUG: decoded but not appended (acked w/o append)
    rows_appended > infino_count    INFINO BUG: appended (200) but not persisted

Subcommands:
    snapshot [--json]                read all counters now; print table or JSON
    wait-drain --timeout S           poll until backlog+pending == 0 for each signal
    reconcile --baseline J --post J  compare two snapshots; print the isolation
              [--intended signal=N]  chain and a PASS/WARN/FAIL verdict per signal
    dump [--signals ...]             comprehensive debug snapshot (incl. NATS state)

Runs INSIDE the infino-otel container, where it can reach:
    daemon      http://127.0.0.1:8080/metrics   ($DAEMON_METRICS_URL)
    collector   http://collector:8888/metrics   ($COLLECTOR_METRICS_URL)
    NATS        $NATS_URL (default nats://nats)
    Infino      $INFINO_URL / $INFINO_KEY / $INFINO_DATABASE (same as the daemon)

Exit codes: 0 on success (and, for reconcile, when every requested signal is
PASS or WARN); 1 on a hard error or a reconcile FAIL.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import time
import urllib.request

# ---------------------------------------------------------------------------
# Signal -> counter-name map
# ---------------------------------------------------------------------------

# Daemon Prometheus counters are labelled {signal=...}; the collector's
# internal metrics are one counter per signal *type* (no signal label).
SIGNALS = {
    "logs": {
        "recv": "otelcol_receiver_accepted_log_records",
        "sent": "otelcol_exporter_sent_log_records",
        "refused_recv": "otelcol_receiver_refused_log_records",
        "refused_sent": "otelcol_exporter_refused_log_records",
        "table_env": "LOGS_TABLE",
        "table_default": "otel_logs",
    },
    "metrics": {
        # NOTE: otelcol counts metric *points*, not "data points" (verified
        # against the live collector at :8888; the name is version-dependent).
        "recv": "otelcol_receiver_accepted_metric_points",
        "sent": "otelcol_exporter_sent_metric_points",
        "refused_recv": "otelcol_receiver_refused_metric_points",
        "refused_sent": "otelcol_exporter_refused_metric_points",
        "table_env": "METRICS_TABLE",
        "table_default": "otel_metrics",
    },
    "traces": {
        "recv": "otelcol_receiver_accepted_spans",
        "sent": "otelcol_exporter_sent_spans",
        "refused_recv": "otelcol_receiver_refused_spans",
        "refused_sent": "otelcol_exporter_refused_spans",
        "table_env": "TRACES_TABLE",
        "table_default": "otel_traces",
    },
}

# Daemon Prometheus metric names (labelled {signal=...}).
DAEMON_METRICS = {
    "rows_received": "infino_otel_rows_received_total",
    "rows_appended": "infino_otel_infino_rows_appended_total",
    "messages_received": "infino_otel_messages_received_total",
    "messages_acked": "infino_otel_messages_acked_total",
    "decode_errors": "infino_otel_decode_errors_total",
    "infino_errors": "infino_otel_infino_errors_total",  # {signal, type}
    "pending": "infino_otel_pending_messages",
    "backlog": "infino_otel_nats_backlog",
    "ack_pending": "infino_otel_nats_ack_pending",
}

DAEMON_URL = os.environ.get("DAEMON_METRICS_URL", "http://127.0.0.1:8080/metrics")
COLLECTOR_URL = os.environ.get("COLLECTOR_METRICS_URL", "http://collector:8888/metrics")
REQUEST_TIMEOUT = 5.0


# ---------------------------------------------------------------------------
# Prometheus text parsing (stdlib only)
# ---------------------------------------------------------------------------

def _fetch(url: str) -> str:
    with urllib.request.urlopen(url, timeout=REQUEST_TIMEOUT) as r:
        return r.read().decode("utf-8", errors="replace")


def _iter_samples(text: str, name: str):
    """Yield (labels_dict, value) for every sample line of metric ``name``.

    The metric name is matched at a ``{``/space boundary so a shorter name is
    never a false prefix of a longer one.
    """
    for line in text.splitlines():
        if not line or line[0] == "#":
            continue
        if line.startswith(name + "{"):
            # rest starts immediately AFTER the '{', so the labels are
            # rest[:brace] (rest[1:brace] would drop the first label char,
            # turning signal="..." into ignal="...").
            rest = line[len(name) + 1:]
            brace = rest.find("}")
            if brace < 0:
                continue
            labels = {}
            for pair in rest[:brace].split(","):
                if "=" in pair:
                    k, v = pair.split("=", 1)
                    labels[k.strip()] = v.strip().strip('"')
            tail = rest[brace + 1:].strip().split()
            if not tail:
                continue
            try:
                yield labels, float(tail[0])
            except ValueError:
                continue
        elif line.startswith(name + " ") or line == name:
            parts = line.split()
            if len(parts) >= 2:
                try:
                    yield {}, float(parts[1])
                except ValueError:
                    continue


def by_signal(text: str, name: str) -> dict[str, float]:
    """Sum the metric per ``signal`` label (any other labels are folded in)."""
    out = {s: 0.0 for s in SIGNALS}
    for labels, val in _iter_samples(text, name):
        s = labels.get("signal")
        if s in out:
            out[s] += val
    return out


def scalar(text: str, name: str) -> float:
    """Sum every sample of the metric (across any labels)."""
    return sum(v for _, v in _iter_samples(text, name))


# ---------------------------------------------------------------------------
# Per-source readers
# ---------------------------------------------------------------------------

def connect_uri(url: str, database: str | None) -> str:
    """Same rule as config.Config.infino_connect_uri."""
    if database:
        from urllib.parse import urlparse

        parsed = urlparse(url)
        if not parsed.path or parsed.path == "/":
            return f"{url.rstrip('/')}/{database}"
    return url


def infino_counts() -> tuple[dict, str | None]:
    """COUNT(*) per signal table, keyed by signal name.

    Returns ({signal: count_or_None}, error_or_None). ``None`` count means the
    table does not exist yet.
    """
    url = os.environ.get("INFINO_URL")
    if not url:
        return {}, "INFINO_URL not set"
    try:
        import infino

        db = infino.connect(
            connect_uri(url, os.environ.get("INFINO_DATABASE")),
            api_key=os.environ.get("INFINO_KEY") or None,
        )
        existing = set(db.list_tables())
        out = {}
        for sig, spec in SIGNALS.items():
            table = os.environ.get(spec["table_env"], spec["table_default"])
            if table in existing:
                out[sig] = int(
                    db.query_sql(f"SELECT COUNT(*) AS c FROM {table}").to_pydict()["c"][0]
                )
            else:
                out[sig] = None
        return out, None
    except Exception as e:  # noqa: BLE001 - report any connect/query failure
        return {}, str(e)


def nats_state() -> tuple[dict, str | None]:
    """Stream state + per-durable consumer state (debug only)."""
    import asyncio

    import nats

    url = os.environ.get("NATS_URL", "nats://nats")

    async def run() -> dict:
        nc = await nats.connect(url)
        js = nc.jetstream()
        out: dict = {"stream": None, "consumers": {}}
        try:
            si = await js.stream_info("otel-stream")
            st = si.state
            out["stream"] = {
                "msg_count": getattr(st, "msg_count", None),
                "bytes": getattr(st, "bytes", None),
                "first_seq": st.first_seq,
                "last_seq": st.last_seq,
            }
        except Exception as e:  # noqa: BLE001
            out["stream_error"] = str(e)
        for sig in SIGNALS:
            durable = f"infino-otel-{sig}"
            try:
                ci = await js.consumer_info("otel-stream", durable)
                out["consumers"][sig] = {
                    "ack_floor": ci.ack_floor.stream_seq if ci.ack_floor else None,
                    "delivered": ci.delivered.stream_seq if ci.delivered else None,
                    "num_pending": ci.num_pending,
                    "num_ack_pending": ci.num_ack_pending,
                    "max_deliver": ci.config.max_deliver,
                }
            except Exception as e:  # noqa: BLE001
                out["consumers"][sig] = {"error": str(e)}
        await nc.close()
        return out

    try:
        return asyncio.run(run()), None
    except Exception as e:  # noqa: BLE001
        return {}, str(e)


def take_snapshot(with_nats: bool = False) -> dict:
    snap: dict = {"ts": time.time()}

    try:
        dtext = _fetch(DAEMON_URL)
        snap["daemon"] = {k: by_signal(dtext, v) for k, v in DAEMON_METRICS.items()}
    except Exception as e:  # noqa: BLE001
        snap["daemon"] = None
        snap["daemon_error"] = str(e)

    try:
        ctext = _fetch(COLLECTOR_URL)
        snap["collector"] = {
            sig: {
                "accepted": scalar(ctext, spec["recv"]),
                "sent": scalar(ctext, spec["sent"]),
                "refused_recv": scalar(ctext, spec["refused_recv"]),
                "refused_sent": scalar(ctext, spec["refused_sent"]),
            }
            for sig, spec in SIGNALS.items()
        }
    except Exception as e:  # noqa: BLE001
        snap["collector"] = None
        snap["collector_error"] = str(e)

    counts, err = infino_counts()
    snap["infino"] = counts
    if err:
        snap["infino_error"] = err

    if with_nats:
        state, nerr = nats_state()
        snap["nats"] = state
        if nerr:
            snap["nats_error"] = nerr
    return snap


# ---------------------------------------------------------------------------
# Formatting
# ---------------------------------------------------------------------------

def _fmt(v) -> str:
    if v is None:
        return "-"
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    if isinstance(v, int):
        if abs(v) >= 1_000_000:
            return f"{v / 1_000_000:.3f}M"
        if abs(v) >= 1_000:
            return f"{v / 1_000:.1f}k"
    return str(v)


def _sig_col(snap: dict) -> bool:
    return bool(snap.get("collector")) and bool(snap.get("daemon"))


def print_snapshot(snap: dict, signals: list[str]) -> None:
    ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(snap["ts"]))
    print(f"snapshot @ {ts}")
    d = snap.get("daemon")
    c = snap.get("collector")
    i = snap.get("infino", {})
    if not d:
        print(f"  daemon: ERROR {snap.get('daemon_error')}")
    if not c:
        print(f"  collector: ERROR {snap.get('collector_error')}")
    if snap.get("infino_error"):
        print(f"  infino: ERROR {snap['infino_error']}")

    rows = [
        ("otelcol accepted", lambda s: c[s]["accepted"] if c else None),
        ("otelcol sent", lambda s: c[s]["sent"] if c else None),
        ("rows_received", lambda s: d["rows_received"][s] if d else None),
        ("rows_appended", lambda s: d["rows_appended"][s] if d else None),
        ("infino count", lambda s: i.get(s)),
        ("pending", lambda s: d["pending"][s] if d else None),
        ("backlog", lambda s: d["backlog"][s] if d else None),
        ("ack_pending", lambda s: d["ack_pending"][s] if d else None),
    ]
    hdr = f"{'metric':<18}" + "".join(f"{s:>16}" for s in signals)
    print("  " + hdr)
    print("  " + "-" * len(hdr))
    for label, fn in rows:
        print("  " + f"{label:<18}" + "".join(f"{_fmt(fn(s)):>16}" for s in signals))
    if snap.get("nats"):
        _print_nats(snap["nats"], signals)


def _print_nats(nats: dict, signals: list[str]) -> None:
    print("  nats stream: " + json.dumps(nats.get("stream") or nats.get("stream_error")))
    for s in signals:
        print(f"  nats {s}: " + json.dumps(nats.get("consumers", {}).get(s)))


# ---------------------------------------------------------------------------
# wait-drain
# ---------------------------------------------------------------------------

def _baseline_sent(baseline: dict | None) -> dict[str, float | None]:
    """Per-signal ``otelcol sent`` from a baseline snapshot (None if absent)."""
    out: dict[str, float | None] = {}
    o = (baseline or {}).get("collector") or {}
    for s in SIGNALS:
        out[s] = (o.get(s) or {}).get("sent")
    return out


def wait_drain(
    signals: list[str],
    timeout_s: float,
    interval_s: float = 0.5,
    baseline: dict | None = None,
) -> bool:
    """Poll until the collector has published the new load AND every requested
    signal is fully drained (settled).

    A signal is **settled** when all of the following hold:

      * **published** -- ``sent >= baseline_sent + 1`` when a baseline is given
        (the new load actually reached NATS); otherwise ``rows_received > 0``.
        This is the guard against the premature all-zero drain: right after a
        daemon restart the counters start at 0, and before the collector's
        batch processor flushes its first burst the pipeline looks drained
        (backlog=0, pending=0, appended>=received) even though nothing has
        arrived yet. It also defeats the cumulative-counter trap where a prior
        iteration's rows already make ``rows_received > 0`` before the new load
        is published.
      * **stable** -- ``sent`` unchanged across two consecutive polls, i.e. the
        collector's batch processor has flushed its final batch and no more
        waves are coming.
      * **drained** -- ``backlog == 0`` and ``pending == 0`` (nothing left in
        the stream or in-flight) and ``rows_appended >= rows_received`` (every
        decoded row durably appended; the daemon's own gauges do not reflect
        rows still in the batcher awaiting the idle-flush, so this clause is
        load-bearing).

    Returns True on settle, False on timeout.
    """
    base_sent = _baseline_sent(baseline)
    deadline = time.time() + timeout_s
    need = 2  # consecutive polls a stable sent reading must hold
    last_sent: dict[str, float | None] = {s: None for s in signals}
    stable = {s: 0 for s in signals}
    last = None
    while True:
        try:
            snap = take_snapshot()
        except Exception as e:  # noqa: BLE001
            snap = {}
            print(f"  {time.strftime('%H:%M:%S')} snapshot error: {e}", flush=True)
        d = snap.get("daemon")
        o = snap.get("collector") or {}
        if d:
            detail = {}
            ok = True
            for s in signals:
                b = d["backlog"].get(s, 0)
                p = d["pending"].get(s, 0)
                rr = d["rows_received"].get(s, 0)
                ra = d["rows_appended"].get(s, 0)
                sent = (o.get(s) or {}).get("sent")
                # Track sent stability (the collector finishing its publish).
                if sent is None:
                    stable[s] = 0
                else:
                    if last_sent[s] is not None and sent != last_sent[s]:
                        stable[s] = 0
                    else:
                        stable[s] = min(stable[s] + 1, need)
                    last_sent[s] = sent
                bs = base_sent.get(s)
                published = (rr > 0) if bs is None else (sent is not None and sent >= bs + 1)
                settled = (
                    stable[s] >= need
                    and published
                    and b == 0 and p == 0 and ra >= rr
                )
                if not settled:
                    ok = False
                detail[s] = (
                    f"sent={sent} backlog={b} pending={p} appended/recv={ra}/{rr} "
                    f"[stable {stable[s]}/{need}, published={published}]"
                )
            last = detail
            if ok:
                print(f"  {time.strftime('%H:%M:%S')} DRAINED "
                      f"({'; '.join(f'{s}:{detail[s]}' for s in signals)})", flush=True)
                return True
            print(f"  {time.strftime('%H:%M:%S')} not drained: "
                  f"({'; '.join(f'{s}:{detail[s]}' for s in signals)})", flush=True)
        if time.time() > deadline:
            print(f"  TIMEOUT waiting for drain; last state: {last}", flush=True)
            return False
        time.sleep(interval_s)


# ---------------------------------------------------------------------------
# reconcile
# ---------------------------------------------------------------------------

def _get(snap: dict, kind: str, sig: str, key: str | None = None):
    node = snap.get(kind)
    if node is None:
        return None
    if kind == "daemon":
        # daemon snapshot is {metric: {signal: val}} (metric-first), unlike the
        # collector/infino {signal: ...} shape, so the levels are (key, sig).
        metric = node.get(key)
        if metric is None:
            return None
        return metric.get(sig)
    if key is None:
        return node.get(sig)
    snode = node.get(sig)
    if snode is None:
        return None
    return snode.get(key)


def _delta(b: dict, p: dict, kind: str, sig: str, key: str | None = None):
    bv = _get(b, kind, sig, key)
    pv = _get(p, kind, sig, key)
    if bv is None or pv is None:
        return None
    return pv - bv


def reconcile_one(b: dict, p: dict, sig: str, intended: int | None):
    """Compute the isolation chain for one signal. Returns a dict of values.

    Negative deltas mean the source *reset* (process restarted) during the
    window; those are reported as 'reset' rather than treated as loss.
    """
    accepted = _delta(b, p, "collector", sig, "accepted")
    sent = _delta(b, p, "collector", sig, "sent")
    refused_recv = _delta(b, p, "collector", sig, "refused_recv")
    refused_sent = _delta(b, p, "collector", sig, "refused_sent")
    rows_received = _delta(b, p, "daemon", sig, "rows_received")
    rows_appended = _delta(b, p, "daemon", sig, "rows_appended")
    decode_errors = _delta(b, p, "daemon", sig, "decode_errors")
    infino = _delta(b, p, "infino", sig)

    # Gaps (<0 = rows missing at that hop). None = unknown / reset upstream.
    def gap(lo, hi):
        if lo is None or hi is None:
            return None
        return hi - lo

    expansion = (rows_received / sent) if (sent and rows_received is not None) else None

    g = {
        "generator": gap(intended, accepted),
        "collector": gap(accepted, sent),
        "nats_daemon": gap(sent, rows_received),
        "ours": gap(rows_received, rows_appended),
        "infino": gap(rows_appended, infino),
        "expansion": expansion,
    }

    # Detect resets (a cumulative counter that went backwards).
    resets = []
    for label, v in (
        ("otelcol_accepted", accepted), ("otelcol_sent", sent),
        ("rows_received", rows_received), ("rows_appended", rows_appended),
        ("infino_count", infino),
    ):
        if v is not None and v < 0:
            resets.append(label)

    problems = []
    if resets:
        problems.append(f"RESET (counter went backwards): {', '.join(resets)}")
    if g["ours"] is not None and g["ours"] < 0:
        problems.append(
            f"OUR-SIDE BUG: rows_appended {g['ours']:.0f} < rows_received "
            f"(decoded rows not durably appended)"
        )
    if g["infino"] is not None and g["infino"] < 0:
        problems.append(
            f"INFINO BUG: infino_count {g['infino']:.0f} < rows_appended "
            f"(appended on a 200 but not persisted)"
        )
    if g["collector"] is not None and g["collector"] < 0:
        problems.append(
            f"COLLECTOR DROP: sent {g['collector']:.0f} < accepted "
            f"(refused_recv={_fmt(refused_recv)} refused_sent={_fmt(refused_sent)})"
        )
    if g["nats_daemon"] is not None and g["nats_daemon"] < 0:
        problems.append(
            f"NATS->DECODE LOSS: rows_received {g['nats_daemon']:.0f} < sent "
            f"(decode_errors={_fmt(decode_errors)} expansion={_fmt(expansion)})"
        )
    if g["generator"] is not None and g["generator"] < 0:
        problems.append(
            f"GENERATOR: accepted {g['generator']:.0f} < intended "
            f"(telemetrygen delivered fewer; expected != real, or lossy gen)"
        )

    if not problems:
        verdict = "PASS"
    elif any("BUG" in x or "DROP" in x or "LOSS" in x or "RESET" in x for x in problems):
        verdict = "FAIL"
    else:
        verdict = "WARN"
    return {
        "sig": sig, "intended": intended,
        "accepted": accepted, "sent": sent, "rows_received": rows_received,
        "rows_appended": rows_appended, "infino": infino,
        "decode_errors": decode_errors, "refused_recv": refused_recv,
        "refused_sent": refused_sent, "gaps": g, "verdict": verdict,
        "problems": problems,
    }


def print_reconcile(results: list[dict]) -> None:
    any_fail = False
    for r in results:
        any_fail = any_fail or r["verdict"] == "FAIL"
        print(f"\n=== {r['sig']}  [intended={_fmt(r['intended'])}]  => {r['verdict']}")
        hdr = f"{'boundary':<24}{'value':>16}"
        print("  " + hdr)
        for label, v in (
            ("otelcol accepted", r["accepted"]),
            ("otelcol sent", r["sent"]),
            ("rows_received", r["rows_received"]),
            ("rows_appended", r["rows_appended"]),
            ("infino count", r["infino"]),
        ):
            print(f"  {label:<24}{_fmt(v):>16}")
        g = r["gaps"]
        exp = f"{g['expansion']:.3f}" if g["expansion"] is not None else "-"
        print(f"  {'measured expansion':<24}{exp:>16}   (rows_received / otelcol sent)")
        for label, key in (
            ("gap intended->accepted", "generator"),
            ("gap accepted->sent", "collector"),
            ("gap sent->rows_received", "nats_daemon"),
            ("gap rows_received->rows_appended", "ours"),
            ("gap rows_appended->infino", "infino"),
        ):
            v = g[key]
            cell = "-" if v is None else (f"{v:+.0f}" if v != 0 else "ok")
            flag = "   <-- LOSS" if (v is not None and v < 0) else ""
            print(f"  {label:<24}{cell:>16}{flag}")
        for prob in r["problems"]:
            print(f"  !! {prob}")
    print()
    return any_fail


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _signals_from_args(args) -> list[str]:
    sigs = args.signals or ["logs", "metrics", "traces"]
    bad = [s for s in sigs if s not in SIGNALS]
    if bad:
        raise SystemExit(f"unknown signal(s): {bad} (choose from {list(SIGNALS)})")
    return sigs


def cmd_snapshot(args) -> int:
    snap = take_snapshot(with_nats=args.nats)
    sigs = _signals_from_args(args)
    if args.json:
        out = json.dumps(snap, indent=2)
        if args.out:
            # Write inside the container so the host orchestrator can feed it
            # back to `reconcile --baseline @<this file>` without argv issues.
            with open(args.out, "w") as f:
                f.write(out + "\n")
            print(f"wrote snapshot to {args.out}")
        else:
            print(out)
    else:
        print_snapshot(snap, sigs)
    return 0


def cmd_wait_drain(args) -> int:
    sigs = _signals_from_args(args)
    baseline = None
    if getattr(args, "baseline", None):
        try:
            baseline = json.loads(args.baseline)
        except json.JSONDecodeError as e:
            raise SystemExit(f"--baseline must be JSON (from 'snapshot --json'): {e}")
    ok = wait_drain(sigs, args.timeout, args.interval, baseline=baseline)
    return 0 if ok else 1


def cmd_reconcile(args) -> int:
    try:
        b = json.loads(args.baseline)
        p = json.loads(args.post)
    except json.JSONDecodeError as e:
        raise SystemExit(f"baseline/post must be JSON (from 'snapshot --json'): {e}")
    intended = {}
    if args.intended:
        for kv in args.intended:
            if "=" not in kv:
                raise SystemExit(f"--intended expects signal=N, got {kv!r}")
            s, n = kv.split("=", 1)
            if s not in SIGNALS:
                raise SystemExit(f"--intended unknown signal {s!r}")
            try:
                intended[s] = int(n)
            except ValueError:
                raise SystemExit(f"--intended {kv!r}: N must be an integer")
    sigs = [s for s in _signals_from_args(args) if s in b.get("daemon") or True]
    results = [reconcile_one(b, p, s, intended.get(s)) for s in sigs]
    any_fail = print_reconcile(results)
    return 1 if any_fail else 0


def cmd_dump(args) -> int:
    sigs = _signals_from_args(args)
    snap = take_snapshot(with_nats=True)
    print(f"# debug dump @ {time.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    print(json.dumps(snap, indent=2))
    print_snapshot(snap, sigs)
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        prog="e2e_check",
        description="Multi-point loss accounting for the infino-otel e2e pipeline.",
    )
    sub = ap.add_subparsers(dest="cmd", required=True)

    def add_signal_args(p):
        p.add_argument("--signals", nargs="+", choices=list(SIGNALS),
                       help="signals to show (default: all)")

    p = sub.add_parser("snapshot", help="read all counters now")
    add_signal_args(p)
    p.add_argument("--json", action="store_true", help="emit machine-readable JSON")
    p.add_argument("--nats", action="store_true", help="include NATS stream state (slow)")
    p.add_argument("--out", help="with --json, write the JSON to this file "
                               "(inside the container) and print only a note")
    p.set_defaults(fn=cmd_snapshot)

    p = sub.add_parser(
        "wait-drain",
        help="poll until the collector published the new load and the signal is drained",
    )
    add_signal_args(p)
    p.add_argument("--timeout", type=float, required=True, help="max seconds to wait")
    p.add_argument("--interval", type=float, default=0.5, help="poll interval (s)")
    p.add_argument("--baseline", help="baseline JSON (string or @file); its otelcol "
                   "sent values gate the drain (see wait_drain)")
    p.set_defaults(fn=cmd_wait_drain)

    p = sub.add_parser("reconcile", help="compare two snapshots (isolation chain)")
    add_signal_args(p)
    p.add_argument("--baseline", required=True, help="baseline JSON (string or @file)")
    p.add_argument("--post", required=True, help="post JSON (string or @file)")
    p.add_argument("--intended", nargs="+",
                   help="generator sanity: signal=N e.g. --intended metrics=1000000")
    p.set_defaults(fn=cmd_reconcile)

    p = sub.add_parser("dump", help="comprehensive debug snapshot (incl. NATS)")
    add_signal_args(p)
    p.set_defaults(fn=cmd_dump)

    args = ap.parse_args(argv)

    # Allow `@file` for big JSON args so the orchestrator can pass them.
    _file_attrs = {"reconcile": ("baseline", "post"), "wait-drain": ("baseline",)}
    for attr in _file_attrs.get(args.cmd, ()):
        v = getattr(args, attr)
        if v and v.startswith("@"):
            with open(v[1:]) as f:
                setattr(args, attr, f.read())
    return args.fn(args)


if __name__ == "__main__":
    raise SystemExit(main())
