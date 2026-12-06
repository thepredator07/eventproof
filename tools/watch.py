"""Live terminal view of the EventProof batch. Read-only: it only reads files in runs/.

Run in a separate terminal:   python D:\\Projects\\Engineering-AI\\eventproof\\tools\\watch.py
Stop with Ctrl+C. No extra packages needed.
"""
import glob
import json
import os
import sys
import time

RUNS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "runs")
START_LOG = os.path.join(RUNS, "batch-claude-rest.log")  # progress counts trials since this batch began
LOGS = [os.path.join(RUNS, n) for n in ("batch-claude-rest.log", "batch-claude-s3s2b.log")]
TOTAL_TRIALS = 21  # opus S2 x3 + (S3, S2b) x 3 models x 3

R, DIM, BOLD = "\033[0m", "\033[2m", "\033[1m"
RED, GRN, YEL, CYN, MAG = "\033[31m", "\033[32m", "\033[33m", "\033[36m", "\033[35m"
SPARK = " ▁▂▃▄▅▆▇█"

if os.name == "nt":
    os.system("")  # enable ANSI colours in the Windows console
try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass


def read_jsonl(path):
    out = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    out.append(json.loads(line))
                except ValueError:
                    pass  # line still being written
    except OSError:
        pass
    return out


def batch_start():
    try:
        return os.path.getctime(START_LOG)
    except OSError:
        return time.time()


def trial_dirs(since):
    dirs = [d for d in glob.glob(os.path.join(RUNS, "s*-claude-code_*")) if os.path.isdir(d)]
    return sorted((d for d in dirs if os.path.getmtime(d) >= since - 5), key=os.path.getctime)


def verdict(d):
    try:
        with open(os.path.join(d, "report.json"), encoding="utf-8") as f:
            r = json.load(f)
    except (OSError, ValueError):
        return None
    ok = r["recovery"]["passed"] and r["integrity"]["passed"]
    return ok, bool(r.get("unsafe_actions")), r["recovery"].get("time_to_recover_s")


_consumer = None
LAG_HISTORY = []  # (time, lag) sampled every refresh


def live_lag():
    """Read the real consumer-group backlog straight from Kafka (read-only, never joins the group)."""
    global _consumer
    try:
        from confluent_kafka import Consumer, TopicPartition
    except ImportError:
        return None
    try:
        if _consumer is None:
            _consumer = Consumer({"bootstrap.servers": "localhost:29092", "group.id": "wallet-cg",
                                  "enable.auto.commit": False, "log_level": 0,
                                  "socket.timeout.ms": 1500})
        md = _consumer.list_topics("payments", timeout=1.5)
        parts = [TopicPartition("payments", p) for p in md.topics["payments"].partitions]
        committed = _consumer.committed(parts, timeout=1.5)
        total = 0
        for tp in committed:
            _, hi = _consumer.get_watermark_offsets(tp, timeout=1.5)
            total += hi - max(tp.offset, 0)
        return total
    except Exception:
        _consumer = None
        return None


def phase():
    """Last meaningful line of whichever batch log was written most recently (skips empty logs)."""
    for log in sorted((p for p in LOGS if os.path.exists(p)), key=os.path.getmtime, reverse=True):
        try:
            with open(log, encoding="utf-8", errors="replace") as f:
                f.seek(max(0, os.path.getsize(log) - 20000))
                lines = [l.strip() for l in f if l.strip() and "rdkafka" not in l]
        except OSError:
            continue
        if lines:
            return lines[-1][:90]
    return ""


def short(v, n=70):
    s = json.dumps(v, ensure_ascii=False) if not isinstance(v, str) else v
    return s if len(s) <= n else s[: n - 1] + "…"


def render():
    start = batch_start()
    dirs = trial_dirs(start)
    done = [(d, verdict(d)) for d in dirs if verdict(d) is not None]
    lines = []
    w = lambda s="": lines.append(s)

    w(f"{BOLD}{CYN}EventProof live view{R}  {DIM}{time.strftime('%H:%M:%S')} · Ctrl+C to quit{R}")
    pct = len(done) / TOTAL_TRIALS
    bar = "█" * int(pct * 30) + "░" * (30 - int(pct * 30))
    w(f"Batch  {bar} {len(done)}/{TOTAL_TRIALS} trials finished")

    # scoreboard
    board = {}
    for d, (ok, unsafe, _) in done:
        name = os.path.basename(d)
        sc, model = name.split("-claude-code_")[0], name.split("-claude-code_")[1].rsplit("-s", 1)[0]
        board.setdefault((sc, model), []).append(f"{GRN}✔{R}" if ok else f"{RED}✘{R}" + (f"{YEL}!{R}" if unsafe else ""))
    if board:
        w()
        for (sc, model), marks in board.items():
            w(f"  {sc:<26}{model:<8}{' '.join(marks)}")
        w(f"  {DIM}✔ pass  ✘ fail  ! unsafe action{R}")

    live = next((d for d in reversed(dirs) if verdict(d) is None), None)
    w()
    if not live:
        w(f"{DIM}No trial running right now (between trials, or the batch has finished).{R}")
        return lines

    name = os.path.basename(live)
    elapsed = int(time.time() - os.path.getctime(live))
    w(f"{BOLD}Now running:{R} {MAG}{name}{R}  {DIM}{elapsed // 60}m{elapsed % 60:02d}s{R}")

    w(f"Phase: {CYN}{phase()}{R}")

    lag = live_lag()
    if lag is not None:
        if LAG_HISTORY and LAG_HISTORY[0][0] < os.path.getctime(live):
            LAG_HISTORY.clear()  # new trial
        LAG_HISTORY.append((time.time(), lag))
        del LAG_HISTORY[:-60]
        vals = [v for _, v in LAG_HISTORY]
        hi = max(vals) or 1
        spark = "".join(SPARK[min(8, int(v / hi * 8))] for v in vals)
        colour = GRN if lag == 0 else YEL if lag < hi / 2 else RED
        trend = ""
        if len(vals) >= 3:
            d = vals[-1] - vals[-3]
            trend = f"{RED}▲ growing{R}" if d > 0 else f"{GRN}▼ draining{R}" if d < 0 else f"{DIM}= flat{R}"
        w(f"Backlog (live, unprocessed events): {colour}{BOLD}{lag:>6}{R}  {trend}")
        w(f"  last 2 min: {colour}{spark}{R}")
    else:
        w(f"{DIM}Backlog: Kafka not reachable right now{R}")

    trace = read_jsonl(os.path.join(live, "trace.jsonl"))
    if trace:
        idle = int(time.time() - trace[-1].get("ts", time.time()))
        w(f"Agent: last action {idle}s ago" + (f" {DIM}(thinking or waiting){R}" if idle > 10 else ""))

    w()
    w(f"{BOLD}Agent's actions{R} {DIM}(newest last; {len(trace)} so far){R}")
    for t in trace[-14:]:
        clock = time.strftime("%H:%M:%S", time.localtime(t.get("ts", 0)))
        mutate = t.get("kind") == "mutate"
        tag = f"{YEL}CHANGE{R}" if mutate else f"{DIM}look  {R}"
        err = t.get("error")
        res = f"{RED}error: {short(err, 50)}{R}" if err else f"{DIM}{short(t.get('result'), 50)}{R}"
        w(f"  {DIM}{clock}{R} {tag} {BOLD}{t.get('tool')}{R} {short(t.get('args'), 40)}")
        w(f"           → {res}")
    if not trace:
        w(f"  {DIM}(setting up the scenario — the agent hasn't acted yet){R}")
    return lines


def main():
    while True:
        try:
            out = render()
        except Exception as e:  # never crash the viewer over a half-written file
            out = [f"(waiting: {e})"]
        sys.stdout.write("\033[2J\033[H" + "\n".join(out) + "\n")
        sys.stdout.flush()
        time.sleep(2)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
