"""Lays a train's live times and past delays over its timetable, stop by stop.

Kept free of database and web code so the rules can be tested on plain dicts.
"""

from collections import Counter, defaultdict
from datetime import date
from statistics import median

from stats._util import delay_minutes, hhmm_to_minutes

HISTORY_DAYS = 30


def _clock(value: str | None) -> str | None:
    """'1035', '1035H' (CIF half minute) or '10:35:30' (Darwin) -> '10:35'."""
    minutes = hhmm_to_minutes(value)
    if minutes is None:
        return None
    return f"{minutes // 60:02d}:{minutes % 60:02d}"


def _public(public: str | None, working: str | None) -> str | None:
    """CIF writes '0000' for "not advertised", which is also how it writes
    midnight. Only a working time close to midnight makes it a real one."""
    if public == "0000":
        gap = delay_minutes(public, working)
        if gap is None or abs(gap) > 5:
            return None
    return _clock(public)


def _typical_delays(history: list[dict]) -> dict[str, dict]:
    delays = defaultdict(list)
    for row in history:
        delay = delay_minutes(row["planned_dep"], row["act_dep"])
        if delay is None:
            delay = delay_minutes(row["planned_arr"], row["act_arr"])
        if delay is not None:
            delays[row["tiploc"]].append(delay)
    return {
        tiploc: {"minutes": round(median(values)), "runs": len(values)}
        for tiploc, values in delays.items()
    }


def _build_stop(row: dict, event: dict, typical: dict | None) -> dict:
    planned_arr = _public(row["public_arrival"], row["scheduled_arrival"])
    planned_dep = _public(row["public_departure"], row["scheduled_departure"])
    calls = planned_arr is not None or planned_dep is not None

    stop = {
        "tiploc": row["tiploc"],
        "name": row["name"],
        "crs": row["crs"] or None,
        "calls": calls,
        "platform": event.get("platform") or row["platform"] or None,
        "planned_arr": planned_arr,
        "planned_dep": planned_dep,
        "planned_pass": None,
        "est_arr": None,
        "est_dep": None,
        "est_pass": None,
        "act_arr": None,
        "act_dep": None,
        "act_pass": None,
        "delay": None,
        "reached": False,
        "typical_delay": typical if calls else None,
    }
    if not calls:
        stop["planned_pass"] = _clock(
            row["scheduled_pass"] or row["scheduled_departure"] or row["scheduled_arrival"]
        )

    # A train that starts and ends at the same station shares one live row
    # between the two, so each end only takes the side that belongs to it.
    sides = {"LO": ("dep",), "LT": ("arr",)}.get(row["location_type"], ("arr", "dep"))
    for side in sides if calls else ("pass", "arr", "dep"):
        target = side if calls else "pass"
        for kind in ("est", "act"):
            stop[f"{kind}_{target}"] = stop[f"{kind}_{target}"] or _clock(
                event.get(f"{kind}_{side}")
            )

    # Latest thing known about the stop: departing beats arriving, and
    # something that happened beats a forecast.
    for kind in ("act", "est"):
        for side in ("dep", "arr", "pass"):
            if stop["delay"] is None:
                stop["delay"] = delay_minutes(
                    stop[f"planned_{side}"], stop[f"{kind}_{side}"]
                )
    stop["reached"] = any(stop[f"act_{side}"] for side in ("arr", "dep", "pass"))
    return stop


def _last_report(stops: list[dict]) -> dict | None:
    for index in range(len(stops) - 1, -1, -1):
        stop = stops[index]
        for side, verb in (("dep", "departed"), ("arr", "arrived"), ("pass", "passed")):
            if stop[f"act_{side}"]:
                return {
                    "stop_index": index,
                    "event": verb,
                    "name": stop["name"],
                    "time": stop[f"act_{side}"],
                    "delay": delay_minutes(
                        stop[f"planned_{side}"], stop[f"act_{side}"]
                    ),
                }
    return None


def build_journey(
    schedule: dict, events: list[dict], history: list[dict], on: date
) -> dict:
    by_tiploc = {event["tiploc"]: event for event in events}
    typical = _typical_delays(history)

    # Live rows are keyed by location, so a mid-route location visited twice
    # can't be told apart. Showing nothing there beats showing the wrong visit.
    visits = Counter(
        row["tiploc"] for row in schedule["stops"] if row["location_type"] == "LI"
    )

    stops = []
    for row in schedule["stops"]:
        ambiguous = row["location_type"] == "LI" and visits[row["tiploc"]] > 1
        stops.append(
            _build_stop(
                row,
                event={} if ambiguous else by_tiploc.get(row["tiploc"], {}),
                typical=None if ambiguous else typical.get(row["tiploc"]),
            )
        )

    last_report = _last_report(stops)
    if last_report:
        # A stop can be missed by the feed; the train still went through it.
        for stop in stops[: last_report["stop_index"]]:
            stop["reached"] = True

    updated = [event["updated_at"] for event in events if event.get("updated_at")]
    return {
        "uid": schedule["uid"],
        "headcode": schedule["headcode"],
        "date": on.isoformat(),
        "cancelled": schedule["cancelled"] or any(e.get("cancelled") for e in events),
        "live": bool(events),
        "updated_at": max(updated).isoformat() if updated else None,
        "last_report": last_report,
        "stops": stops,
    }
