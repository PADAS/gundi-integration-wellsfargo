"""Tests for the 3D Tracking API client.

The answers are the shapes the v1 connector read and the API probe of 2026-12-15 saw
(cdip-integrations/wellsfargo/plan.md section 0, "Things to verify"), and the ones v1 crashed on (section 2).
"""
import traceback
from datetime import datetime, timezone

import httpx
import pytest
import respx

from app.actions import client
from app.actions.client import (
    Session,
    WellsFargoApiError,
    WellsFargoAuthError,
    WellsFargoBadResponse,
    WellsFargoConnectionError,
    WellsFargoRateLimited,
    WellsFargoRequestRejected,
    WellsFargoSessionExpired,
)

ENDPOINT = "https://api.3dtracking.example.test/api/v1.0/"
LOGIN_URL = f"{ENDPOINT}Authentication/UserAuthenticate"
POSITIONS_URL = f"{ENDPOINT}Units/LatestPositionsList"
PASSWORD = "PW-s3cret-77"
SESSION = Session(user_id_guid="GUID-xyz-999", session_id="SESSION-abc-123")
SECRETS = (PASSWORD, SESSION.user_id_guid, SESSION.session_id)
SINCE = datetime(2026, 12, 11, 11, 30, tzinfo=timezone.utc)
OK = {"Result": "ok", "ErrorCode": None, "Message": None}


def error_status(code, message):
    return {"Status": {"Result": "Error", "ErrorCode": code, "Message": message}, "Result": None}


def unit(uid="1001", name="KBX 123A", gps="2026-12-11T11:50:00", lat=-1.29, lon=36.82, readings=(), **position):
    return {"Uid": uid, "Name": name, "Imei": "imei",
            "Position": {"Latitude": lat, "Longitude": lon, "GPSTimeUtc": gps, "GPSTimeLocal": "2026-12-11T14:50:00",
                         "Speed": 42.5, "Address": "Mombasa Rd", "Odometer": 12345.6, "EngineStatus": "On",
                         "Heading": 90, "Ignition": "On", **position},
            "SensorReadings": list(readings)}


def leaks(error: BaseException) -> list:
    """The secrets, and request URLs, that show in an error's text or its full traceback (chained causes too)."""
    text = str(error) + "".join(traceback.format_exception(type(error), error, error.__traceback__))
    return [secret for secret in (*SECRETS, "UserAuthenticate?", "LatestPositionsList?") if secret in text]


# Login

@pytest.mark.asyncio
async def test_login_sends_the_credentials_in_the_query_and_reads_the_session():
    with respx.mock:
        route = respx.get(LOGIN_URL).mock(return_value=httpx.Response(200, json={
            "Status": OK, "Result": {"UserIdGuid": "GUID-xyz-999", "SessionId": "SESSION-abc-123"}}))
        session = await client.login(ENDPOINT, "fleet1", PASSWORD)
    assert session == SESSION
    request = route.calls.last.request
    assert request.method == "GET"  # the API refuses a POST (404): parity with v1
    assert dict(request.url.params) == {"username": "fleet1", "password": PASSWORD}


@pytest.mark.asyncio
async def test_an_endpoint_without_a_trailing_slash_still_reaches_the_api():
    with respx.mock:
        route = respx.get(LOGIN_URL).mock(return_value=httpx.Response(200, json={
            "Status": OK, "Result": {"UserIdGuid": "g", "SessionId": "s"}}))
        await client.login(ENDPOINT.rstrip("/"), "fleet1", PASSWORD)
    assert route.called


def test_a_session_never_shows_its_ids():
    assert not [secret for secret in SECRETS if secret in repr(SESSION) or secret in str(SESSION)]


@pytest.mark.asyncio
async def test_a_refused_login_is_an_auth_error_naming_the_apis_reason():
    with respx.mock:
        respx.get(LOGIN_URL).mock(
            return_value=httpx.Response(200, json=error_status(10, "error.InvalidUserOrPassword")))
        with pytest.raises(WellsFargoAuthError) as error:
            await client.login(ENDPOINT, "fleet1", PASSWORD)
    assert error.value.error_code == "10" and error.value.message == "error.InvalidUserOrPassword"
    assert "error.InvalidUserOrPassword" in str(error.value) and "Check the username and password" in str(error.value)
    assert not leaks(error.value)


@pytest.mark.asyncio
async def test_too_many_requests_at_login_is_rate_limiting_not_a_refusal():
    with respx.mock:
        respx.get(LOGIN_URL).mock(return_value=httpx.Response(200, json=error_status(7, "Too many requests, wait")))
        with pytest.raises(WellsFargoRateLimited):
            await client.login(ENDPOINT, "fleet1", PASSWORD)


@pytest.mark.asyncio
@pytest.mark.parametrize("result", [None, {}, {"UserIdGuid": "g"}, {"UserIdGuid": "g", "SessionId": " "}, "x"])
async def test_an_accepted_login_without_a_session_is_a_bad_response(result):
    with respx.mock:
        respx.get(LOGIN_URL).mock(return_value=httpx.Response(200, json={"Status": OK, "Result": result}))
        with pytest.raises(WellsFargoBadResponse, match="no session"):
            await client.login(ENDPOINT, "fleet1", PASSWORD)


# HTTP failures, for both requests

@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 404, 500, 503])
async def test_an_http_error_status_is_a_rejected_request(status):
    with respx.mock:
        respx.get(LOGIN_URL).mock(return_value=httpx.Response(status, text=f"oops {PASSWORD}"))
        with pytest.raises(WellsFargoRequestRejected) as error:
            await client.login(ENDPOINT, "fleet1", PASSWORD)
    assert error.value.status_code == status
    assert not leaks(error.value)


@pytest.mark.asyncio
async def test_http_429_is_rate_limiting():
    with respx.mock:
        respx.get(POSITIONS_URL).mock(return_value=httpx.Response(429))
        with pytest.raises(WellsFargoRateLimited) as error:
            await client.get_latest_positions(ENDPOINT, SESSION, SINCE)
    assert error.value.status_code == 429


@pytest.mark.asyncio
@pytest.mark.parametrize("body, reason", [
    (b"<html>maintenance</html>", "not JSON"),
    (b"", "not JSON"),
    (b"null", "not JSON"),
    (b'{"Result": []}', "no Status"),  # v1 crashed (KeyError)
    (b'{"Status": "ok", "Result": []}', "no Status"),
    (b"[]", "no Status"),
])
async def test_an_unreadable_answer_is_a_bad_response(body, reason):
    with respx.mock:
        respx.get(POSITIONS_URL).mock(return_value=httpx.Response(200, content=body))
        with pytest.raises(WellsFargoBadResponse, match=reason):
            await client.get_latest_positions(ENDPOINT, SESSION, SINCE)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [
    httpx.ConnectError("connection refused"), httpx.ConnectTimeout("timed out"), httpx.ReadTimeout("timed out"),
    httpx.RemoteProtocolError("closed"),
])
async def test_a_connection_failure_carries_no_url_or_secret(failure):
    with respx.mock:
        respx.get(POSITIONS_URL).mock(side_effect=failure)
        with pytest.raises(WellsFargoConnectionError) as error:
            await client.get_latest_positions(ENDPOINT, SESSION, SINCE)
    assert error.value.error_type == type(failure).__name__
    assert error.value.__cause__ is None and error.value.__context__ is None
    assert not leaks(error.value)


@pytest.mark.asyncio
async def test_a_login_connection_failure_carries_no_password():
    """v1 logged these with the URL, password included (plan.md section 0, "v1 may have logged passwords")."""
    with respx.mock:
        respx.get(LOGIN_URL).mock(side_effect=httpx.ConnectError(f"failed {LOGIN_URL}?password={PASSWORD}"))
        with pytest.raises(WellsFargoConnectionError) as error:
            await client.login(ENDPOINT, "fleet1", PASSWORD)
    assert not leaks(error.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("endpoint", ["https:///api/", "ftp://api.example.test/api/"])
async def test_an_unusable_url_is_a_connection_error_marked_invalid(endpoint):
    with pytest.raises(WellsFargoConnectionError) as error:
        await client.login(endpoint, "fleet1", PASSWORD)
    assert error.value.invalid_url
    assert not leaks(error.value)


@pytest.mark.asyncio
async def test_an_error_status_carries_no_secret_in_its_traceback():
    with respx.mock:
        respx.get(POSITIONS_URL).mock(return_value=httpx.Response(200, json=error_status(3, "error.Something")))
        with pytest.raises(WellsFargoApiError) as error:
            await client.get_latest_positions(ENDPOINT, SESSION, SINCE)
    assert not leaks(error.value)


# Latest positions

@pytest.mark.asyncio
async def test_latest_positions_sends_the_session_and_the_time_as_v1_formatted_it():
    with respx.mock:
        route = respx.get(POSITIONS_URL).mock(return_value=httpx.Response(200, json={"Status": OK, "Result": []}))
        units = await client.get_latest_positions(ENDPOINT, SESSION, SINCE)
    assert units == []
    assert dict(route.calls.last.request.url.params) == {
        "UserIdGuid": "GUID-xyz-999", "SessionId": "SESSION-abc-123", "LastDateReceivedUtc": "11 Dec 2026 11:30:00"}


def test_the_time_is_formatted_in_utc_without_the_locale():
    eat = timezone(__import__("datetime").timedelta(hours=3))
    assert client.format_since(datetime(2026, 1, 2, 3, 4, 5, tzinfo=eat)) == "02 Jan 2026 00:04:05"
    assert client.format_since(datetime(2026, 5, 9, 23, 0, 0, tzinfo=timezone.utc)) == "09 May 2026 23:00:00"


@pytest.mark.asyncio
async def test_an_expired_session_is_its_own_error():
    with respx.mock:
        respx.get(POSITIONS_URL).mock(return_value=httpx.Response(200, json=error_status(50018,
                                                                                         "error.UserSessionExpired")))
        with pytest.raises(WellsFargoSessionExpired) as error:
            await client.get_latest_positions(ENDPOINT, SESSION, SINCE)
    assert error.value.error_code == "50018"


@pytest.mark.asyncio
@pytest.mark.parametrize("code, message", [(None, "error.UserSessionExpired"), (50018, None)])
async def test_either_sign_of_an_expired_session_is_enough(code, message):
    with respx.mock:
        respx.get(POSITIONS_URL).mock(return_value=httpx.Response(200, json=error_status(code, message)))
        with pytest.raises(WellsFargoSessionExpired):
            await client.get_latest_positions(ENDPOINT, SESSION, SINCE)


@pytest.mark.asyncio
async def test_too_many_requests_is_rate_limiting():
    with respx.mock:
        respx.get(POSITIONS_URL).mock(return_value=httpx.Response(200, json=error_status(9, "Too many requests")))
        with pytest.raises(WellsFargoRateLimited) as error:
            await client.get_latest_positions(ENDPOINT, SESSION, SINCE)
    assert error.value.status_code is None and error.value.message == "Too many requests"


@pytest.mark.asyncio
@pytest.mark.parametrize("code, message", [(1, "error.InvalidDate"), (3, None), (None, None)])
async def test_any_other_error_status_is_an_api_error_naming_it(code, message):
    """v1 carried on as if nothing came back (and crashed on a null Message)."""
    with respx.mock:
        respx.get(POSITIONS_URL).mock(return_value=httpx.Response(200, json=error_status(code, message)))
        with pytest.raises(WellsFargoApiError) as error:
            await client.get_latest_positions(ENDPOINT, SESSION, SINCE)
    assert type(error.value) is WellsFargoApiError
    if code is not None:
        assert f"error code {code}" in str(error.value)


@pytest.mark.asyncio
async def test_no_result_is_no_units():
    with respx.mock:
        respx.get(POSITIONS_URL).mock(return_value=httpx.Response(200, json={"Status": OK, "Result": None}))
        assert await client.get_latest_positions(ENDPOINT, SESSION, SINCE) == []


@pytest.mark.asyncio
async def test_a_result_that_isnt_a_list_is_a_bad_response():
    with respx.mock:
        respx.get(POSITIONS_URL).mock(return_value=httpx.Response(200, json={"Status": OK, "Result": {"a": 1}}))
        with pytest.raises(WellsFargoBadResponse, match="list"):
            await client.get_latest_positions(ENDPOINT, SESSION, SINCE)


@pytest.mark.asyncio
async def test_units_are_read_as_v1_read_them():
    readings = [{"Name": "Fuel", "Value": "40", "MeasurementSign": "%", "SensorType": 1},
                {"Name": "Temp", "Value": "21.5", "MeasurementSign": "°C"}]
    with respx.mock:
        respx.get(POSITIONS_URL).mock(return_value=httpx.Response(200, json={
            "Status": OK, "Result": [unit(readings=readings)]}))
        units = await client.get_latest_positions(ENDPOINT, SESSION, SINCE)
    [read] = units
    assert read.uid == "1001" and read.name == "KBX 123A"
    assert read.recorded_at == datetime(2026, 12, 11, 11, 50, tzinfo=timezone.utc)
    assert read.timestamp_ms == int(read.recorded_at.timestamp() * 1000)
    assert (read.latitude, read.longitude) == (-1.29, 36.82)
    # The four Position fields v1 sent, with the API's types, then each reading as "{Value}{MeasurementSign}".
    assert read.additional == {"Speed": 42.5, "Address": "Mombasa Rd", "Odometer": 12345.6, "EngineStatus": "On",
                               "Fuel": "40%", "Temp": "21.5°C"}


# Parsing the units: what v1 crashed on is skipped and counted

def test_a_numeric_uid_is_text():
    [read] = client.parse_units([unit(uid=1001)])
    assert read.uid == "1001"


def test_a_unit_without_a_name_has_none():
    [read] = client.parse_units([unit(name=None)])
    assert read.name is None


@pytest.mark.parametrize("readings, expected, skipped", [
    ([{"Name": "Ign", "Value": "True"}], {"Ign": "True"}, 0),  # v1 wrote "TrueNone"
    ([{"Name": "Ign", "Value": "True", "MeasurementSign": None}], {"Ign": "True"}, 0),
    ([{"Name": "Volt", "Value": "12", "MeasurementSign": ""}], {"Volt": "12"}, 0),
    ([{"Value": "12", "MeasurementSign": "V"}], {}, 1),  # v1 crashed (TypeError)
    ([{"Name": "", "Value": "12"}], {}, 1),
    ([{"Name": "Volt", "Value": None}], {}, 1),
    (["junk", None], {}, 2),
    ([{"Name": "Speed", "Value": "50", "MeasurementSign": "km/h"}], {"Speed": "50km/h"}, 0),  # overwrites, as v1
])
def test_sensor_readings(readings, expected, skipped):
    units = client.parse_units([unit(readings=readings)])
    base = {"Speed": 42.5, "Address": "Mombasa Rd", "Odometer": 12345.6, "EngineStatus": "On"}
    assert units[0].additional == {**base, **expected}
    assert units.readings_skipped == skipped


@pytest.mark.parametrize("readings", [None, "x", {}])
def test_sensor_readings_that_arent_a_list_are_none(readings):
    """v1 crashed on null SensorReadings (TypeError)."""
    raw = unit()
    raw["SensorReadings"] = readings
    assert len(client.parse_units([raw])) == 1


@pytest.mark.parametrize("gps, expected", [
    ("2026-12-11T11:50:00", datetime(2026, 12, 11, 11, 50, tzinfo=timezone.utc)),
    ("2026-12-11T11:50:00.5", datetime(2026, 12, 11, 11, 50, 0, 500000, tzinfo=timezone.utc)),
    ("2026-12-11T11:50:00.12", datetime(2026, 12, 11, 11, 50, 0, 120000, tzinfo=timezone.utc)),
    ("2026-12-11T11:50:00Z", datetime(2026, 12, 11, 11, 50, tzinfo=timezone.utc)),
    ("2026-12-11T14:50:00+03:00", datetime(2026, 12, 11, 11, 50, tzinfo=timezone.utc)),
    ("2026-12-11T09:50:00.123-02:00", datetime(2026, 12, 11, 11, 50, 0, 123000, tzinfo=timezone.utc)),
])
def test_gps_times_v1_crashed_on_are_read(gps, expected):
    assert client.parse_units([unit(gps=gps)])[0].recorded_at == expected


@pytest.mark.parametrize("change", [
    {"gps": None}, {"gps": ""}, {"gps": "yesterday"}, {"gps": "0001-01-01T00:00:00+01:00"},
    {"gps": "9999-12-31T23:59:59-01:00"}, {"gps": "2026-13-01T00:00:00"}, {"gps": 1765454400},
    {"lat": None}, {"lon": None}, {"lat": "x"}, {"lat": True}, {"lat": float("nan")},
])
def test_a_unit_with_an_unusable_position_is_counted_not_raised(change):
    units = client.parse_units([unit(**change), unit(uid="1002")])
    assert [read.uid for read in units] == ["1002"]
    assert units.unreadable == 1 and units.sample and "1001" in units.sample


@pytest.mark.parametrize("position", [None, "x", []])
def test_a_unit_without_a_position_is_counted(position):
    """v1 crashed on a null Position (AttributeError)."""
    raw = unit()
    raw["Position"] = position
    units = client.parse_units([raw])
    assert units == [] and units.unreadable == 1


@pytest.mark.parametrize("uid", [None, "", "  ", True])
def test_a_unit_without_a_uid_is_counted_apart(uid):
    """v1 sent it with no device id."""
    units = client.parse_units([unit(uid=uid)])
    assert units == [] and units.no_uid == 1 and units.unreadable == 0


def test_an_entry_that_isnt_an_object_is_unreadable():
    units = client.parse_units(["x", None, 3])
    assert units == [] and units.unreadable == 3


def test_coordinates_as_text_are_read():
    [read] = client.parse_units([unit(lat="-1.5", lon="36.5")])
    assert (read.latitude, read.longitude) == (-1.5, 36.5)
