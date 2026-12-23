from datetime import date, datetime, timezone

from services.journey import build_journey

DAY = date(2026, 3, 27)


def row(kind, tiploc, arr="", dep="", passing="", public=True):
    return {
        "location_type": kind, "tiploc": tiploc, "name": tiploc, "crs": "",
        "scheduled_arrival": arr, "scheduled_departure": dep,
        "scheduled_pass": passing, "platform": "",
        "public_arrival": arr[:4] if arr and public else "0000",
        "public_departure": dep[:4] if dep and public else "0000",
    }


def event(tiploc, **times):
    return {"tiploc": tiploc, "updated_at": datetime(2026, 3, 27, tzinfo=timezone.utc), **times}


ROUTE = [
    row("LO", "HOME", dep="1000"),
    row("LI", "JUNCTN", passing="1010H"),
    row("LI", "MIDDLE", arr="1020", dep="1021"),
    row("LT", "END", arr="1040"),
]


def build(events=(), history=(), stops=ROUTE, cancelled=False):
    schedule = {"uid": "A1", "headcode": "2A01", "cancelled": cancelled, "stops": stops}
    return build_journey(schedule, list(events), list(history), DAY)


def test_no_live_data_is_not_reported_as_on_time():
    journey = build()
    assert journey["live"] is False
    assert journey["last_report"] is None
    assert [s["delay"] for s in journey["stops"]] == [None] * 4


def test_passing_point_places_the_train_and_marks_earlier_stops_reached():
    journey = build([event("JUNCTN", act_pass="10:16"), event("END", est_arr="10:42")])
    assert journey["last_report"] == {
        "stop_index": 1, "event": "passed", "name": "JUNCTN", "time": "10:16", "delay": 6,
    }
    assert [s["reached"] for s in journey["stops"]] == [True, True, False, False]
    assert journey["stops"][3]["delay"] == 2


def test_actual_time_beats_forecast():
    middle = build([event("MIDDLE", est_dep="10:21", act_dep="10:29")])["stops"][2]
    assert middle["delay"] == 8


def test_typical_delay_is_the_median_of_earlier_runs():
    history = [
        {"tiploc": "END", "planned_arr": "10:40", "planned_dep": None, "act_arr": t, "act_dep": None}
        for t in ("10:41", "10:44", "11:40")
    ]
    assert build(history=history)["stops"][3]["typical_delay"] == {"minutes": 4, "runs": 3}


def test_unadvertised_stop_is_not_a_call_but_midnight_is():
    stops = [
        row("LO", "DEPOT", dep="2340", public=False),
        row("LI", "MIDNGHT", arr="2359H", dep="0000"),
        row("LT", "END", arr="0010"),
    ]
    built = build([event("END", est_arr="00:12")], stops=stops)["stops"]
    assert built[0]["calls"] is False
    assert built[1]["planned_dep"] == "00:00"
    assert built[2]["delay"] == 2


def test_circular_route_keeps_each_end_separate():
    stops = [row("LO", "LOOP", dep="1000"), row("LT", "LOOP", arr="1100")]
    first, last = build([event("LOOP", act_dep="10:03", est_arr="11:01")], stops=stops)["stops"]
    assert (first["act_dep"], first["est_arr"], first["reached"]) == ("10:03", None, True)
    assert (last["est_arr"], last["act_dep"], last["reached"]) == ("11:01", None, False)


def test_mid_route_repeat_visit_shows_no_live_times():
    stops = [row("LO", "HOME", dep="1000"), row("LI", "TWICE", arr="1010", dep="1011"),
             row("LI", "TWICE", arr="1030", dep="1031"), row("LT", "END", arr="1040")]
    built = build([event("TWICE", act_dep="10:12")], stops=stops)["stops"]
    assert built[1]["act_dep"] is None and built[2]["act_dep"] is None
