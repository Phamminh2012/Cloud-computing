"""Run: python -m processor.test_normalize"""
from processor.normalize import normalize_information, normalize_status, to_bool, to_utc_iso

ENV = {"system_id": "velov-lyon", "city_id": "lyon", "country": "FR", "timezone": "Europe/Paris",
       "ingested_at": "2026-10-09T04:20:00Z"}


def test_v1_status_renames_and_bools():
    payload = {"last_updated": 1791519571, "data": {"stations": [
        {"station_id": 7, "num_bikes_available": 2, "num_docks_available": 3, "num_bikes_disabled": 1,
         "is_renting": 1, "is_returning": 0, "is_installed": 1, "last_reported": 1791519571}]}}
    [row] = normalize_status({**ENV, "payload": payload}, {"7": 6})
    assert row["station_id"] == "7" and row["num_vehicles_available"] == 2 and row["num_vehicles_disabled"] == 1
    assert row["is_renting"] is True and row["is_returning"] is False and row["capacity"] == 6
    assert row["event_time_utc"] == "2026-10-09T04:19:31Z"


def test_v3_status_and_information():
    payload = {"last_updated": "2026-10-09T04:19:31Z", "data": {"stations": [
        {"station_id": "1024", "num_vehicles_available": 5, "num_docks_available": 11, "is_renting": True,
         "is_returning": True, "is_installed": True, "last_reported": "2026-10-09T06:19:31+02:00"}]}}
    [row] = normalize_status({**ENV, "payload": payload}, {})
    assert row["event_time_utc"] == "2026-10-09T04:19:31Z" and row["capacity"] is None
    info = {"last_updated": "x", "data": {"stations": [
        {"station_id": "1024", "name": [{"text": "ROUVILLE", "language": "fr"}], "lat": 45.7, "lon": 4.8, "capacity": 17}]}}
    [st] = normalize_information({**ENV, "payload": info})
    assert st["name"] == "ROUVILLE" and st["capacity"] == 17


def test_bad_values_pass_through_for_processor_to_reject():
    assert to_utc_iso("not a time") == "not a time"
    assert to_bool("yes") == "yes" and to_bool(1.0) == 1.0


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
    print("ok")
