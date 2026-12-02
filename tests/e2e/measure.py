"""Whole-system measurements from MongoDB and the test's own logs (read-only).

1. Gold freshness: for each 5m window that closed during the test,
   latency = aggregated_at - window_end (time from candle close to data in MongoDB),
   and how many expected windows are present.
2. Freshness (time since Gold was last written) from out/probe.csv, around each fault in out/events.log.
3. Alert chain: rule triggers, Kafka alert-events, MongoDB alert_events, webhooks received,
   and the delay from trigger to webhook.
"""
import csv
import json
import os
import statistics
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

from pymongo import MongoClient

OUT = os.environ.get("E2E_OUT", "/e2e/out")
SYMBOLS = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT"]


def ts(value):
    """Parse an ISO time (with or without zone) as UTC."""
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    value = value.strip().replace(" ", "T").replace("Z", "+00:00")
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def read(name, default=None):
    path = os.path.join(OUT, name)
    return open(path, encoding="utf-8").read().strip() if os.path.exists(path) else default


def pct(values, q):
    if not values:
        return float("nan")
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(q * (len(ordered) - 1))))]


start = ts(read("start_time.txt"))
end = ts(read("end_time.txt", datetime.now(timezone.utc).isoformat()))
for line in (read("events.log", "") or "").splitlines():
    if "FINISH stop ingestion" in line:  # nothing is expected after ingestion was stopped on purpose
        end = min(end, ts(line.split()[0]))
print(f"RESULT window {start:%Y-%m-%d %H:%M} -> {end:%H:%M} UTC ({(end - start).total_seconds() / 3600:.2f} h)")
db = MongoClient(os.environ["MONGO_URI"])[os.environ["MONGO_DB"]]

# ── 1. Gold 5m freshness and completeness ─────────────────────────────────
first = start.replace(second=0, microsecond=0) + timedelta(minutes=5 - start.minute % 5)
last_end = end - timedelta(minutes=2)
expected = []
t = first
while t + timedelta(minutes=5) <= last_end:
    expected.append(t)
    t += timedelta(minutes=5)

all_lat = []
for symbol in SYMBOLS:
    docs = list(db.gold_ohlcv.find({"symbol": symbol, "timeframe": "5m",
                                    "window_start": {"$gte": first.replace(tzinfo=None),
                                                     "$lt": last_end.replace(tzinfo=None)}}))
    docs = [d for d in docs if ts(d["window_start"]) in set(expected)]  # skip the window still open
    have = {ts(d["window_start"]) for d in docs}
    lat = [(ts(d["aggregated_at"]) - ts(d["window_end"])).total_seconds() for d in docs if d.get("aggregated_at")]
    all_lat += lat
    missing = [w for w in expected if w not in have]
    print(f"RESULT gold 5m {symbol}: {len(have)}/{len(expected)} windows | latency p50={pct(lat, .5):.0f}s "
          f"p95={pct(lat, .95):.0f}s max={max(lat, default=float('nan')):.0f}s | missing {len(missing)}"
          + (f" e.g. {[f'{w:%H:%M}' for w in missing[:6]]}" if missing else ""))
print(f"RESULT gold 5m all symbols: latency p50={pct(all_lat, .5):.0f}s p95={pct(all_lat, .95):.0f}s "
      f"max={max(all_lat, default=float('nan')):.0f}s, {sum(x > 300 for x in all_lat)} windows above 300s")

# ── 2. Freshness over time, around each fault ─────────────────────────────
events = []
for line in (read("events.log", "") or "").splitlines():
    stamp, _, text = line.partition(" ")
    events.append((ts(stamp), text))
probe = []
if os.path.exists(os.path.join(OUT, "probe.csv")):
    with open(os.path.join(OUT, "probe.csv"), encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row.get("latest_aggregated_at") and ts(row["probe_utc"]) <= end:  # when Gold was last written
                at = ts(row["probe_utc"])
                probe.append((at, (at - ts(row["latest_aggregated_at"])).total_seconds()))
if probe:
    stale = [s for _, s in probe]
    print(f"RESULT freshness (now - last time Gold was written): median={statistics.median(stale):.0f}s "
          f"max={max(stale):.0f}s over {len(probe)} probes (normal is under about 180s)")
    for at, text in events:
        if text.startswith("F") and " START " in text:
            after = [(p, s) for p, s in probe if at <= p <= at + timedelta(minutes=25)]
            if after:
                worst = max(after, key=lambda x: x[1])
                back = next((p for p, s in after if p > worst[0] and s <= 240), None)
                print(f"RESULT fault {text.split(' START ')[0]} at {at:%H:%M:%S}: worst staleness {worst[1]:.0f}s "
                      f"at {worst[0]:%H:%M}, back under 4 min at {back:%H:%M} " if back else
                      f"RESULT fault {text.split(' START ')[0]} at {at:%H:%M:%S}: worst staleness {worst[1]:.0f}s "
                      f"at {worst[0]:%H:%M}, not back under 4 min within 25 min")
else:
    print("RESULT freshness: no probe.csv (run 'e2e.sh probe' during the test)")

# ── 3. Alert chain ────────────────────────────────────────────────────────
for rule in db.alert_rules.find({"user_id": "e2e-tester"}):
    print(f"RESULT rule {rule['rule_id'][:8]} {rule['symbol']} {rule['timeframe']}: trigger_count={rule.get('trigger_count')} "
          f"last_triggered_at={rule.get('last_triggered_at')}")
try:
    kafka_alerts = int(read("alert_offsets_end.txt")) - int(read("alert_offsets_start.txt"))
except (TypeError, ValueError):
    kafka_alerts = None
events_db = list(db.alert_events.find({"user_id": "e2e-tester"}))
from_api = [e for e in events_db if "dispatched_at" in e]
from_spark = [e for e in events_db if "dispatched_at" not in e]
dup_api = sum(c - 1 for c in Counter(e["alert_id"] for e in from_api).values() if c > 1)
print(f"RESULT alerts: Kafka alert-events +{kafka_alerts} messages | MongoDB alert_events {len(events_db)} docs "
      f"({len(from_spark)} written by Spark, {len(from_api)} by alert-api, {dup_api} duplicate alert_id in alert-api docs)")

hooks = []
path = os.path.join(OUT, "webhook.jsonl")
if os.path.exists(path):
    with open(path, encoding="utf-8") as f:
        hooks = [json.loads(line) for line in f if line.strip()]
delays = [(ts(h["received_at"]) - ts(h["body"]["triggered_at"])).total_seconds()
          for h in hooks if h.get("body", {}).get("triggered_at")]
print(f"RESULT webhooks received {len(hooks)} | trigger -> webhook delay p50={pct(delays, .5):.1f}s "
      f"p95={pct(delays, .95):.1f}s max={max(delays, default=float('nan')):.1f}s")
per_hour = defaultdict(int)
for h in hooks:
    per_hour[ts(h["received_at"]).strftime("%H:00")] += 1
print("RESULT webhooks per hour:", dict(sorted(per_hour.items())))
