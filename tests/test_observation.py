import json

from services.models import Watchlist
from services.observation import MessageParser


class Message:
    def __init__(self, location, uid="W02610", rid="202603278702610"):
        ts = {"rid": rid, "uid": uid, "ssd": "2026-03-27", "Location": location}
        self._value = json.dumps({"bytes": json.dumps({"uR": {"updateOrigin": "TD", "TS": ts}})})

    def value(self):
        return self._value


# Captured from the live feed on 2026-03-27
REAL_PASS = {"tpl": "LEDBRNJ", "wtp": "10:35:30", "pass": {"et": "10:46", "src": "TD"}}


def test_real_passing_message():
    [location] = MessageParser().parse_message(Message(REAL_PASS)).location
    assert location.planned_pass == "10:35:30"
    assert location.passing.est == "10:46"
    assert location.passing.act is None


def test_arrival_and_departure_are_read_separately():
    [location] = MessageParser().parse_message(Message([
        {"tpl": "SURBITN", "pta": "10:00", "ptd": "10:01", "arr": {"at": "10:04"}, "dep": {"et": "10:05"}},
    ])).location
    assert (location.arrival.act, location.departure.est) == ("10:04", "10:05")


def test_train_is_followed_beyond_the_watched_station():
    watchlist = Watchlist(watched_tiplocs={"SURBITN"})
    assert not watchlist.matches(Message(REAL_PASS))
    assert watchlist.matches(Message({"tpl": "SURBITN"}))
    assert watchlist.matches(Message(REAL_PASS))
    assert not watchlist.matches(Message(REAL_PASS, uid="X1", rid="other"))
