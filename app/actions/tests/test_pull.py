"""Tests for the Pull Observations action.

Scenarios follow cdip-integrations/wellsfargo/wellsfargo_v2_migration.feature. A fake 3D Tracking API (below)
serves units the way the API probe of 2026-12-15 saw it: each unit's latest position only, filtered by GPS time.
"""
import json
import logging
import traceback
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
import respx
import stamina
from gundi_client_v2.errors import GundiAPIError

from app.actions import handlers
from app.actions.configurations import PullObservationsConfig
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
)
from app.services.retry_policies import is_retryable_failure

HOST = "https://api.3dtracking.example.test"
ENDPOINT = f"{HOST}/api/v1.0/"
PASSWORD = "PW-s3cret-77"
AUTH = {"endpoint": ENDPOINT, "username": "fleet1", "password": PASSWORD}
NOW = 1796990400.0  # 2026-12-11T12:00:00Z
MINUTE = 60
DAY = 24 * 3600


def gps(epoch_s):
    return time_text(epoch_s, "%Y-%m-%dT%H:%M:%S")


def time_text(epoch_s, fmt):
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc).strftime(fmt)


def iso(epoch_s):
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc).isoformat()


# Fakes

class Fake3DTracking:
    """The 3D Tracking API as v1 and the probe used it, with failures tests can switch on."""

    def __init__(self):
        self.units = {}  # uid -> the unit as the API serves it
        self.raw = None  # a list served as Result, as it is, instead of the units
        self.logins = 0
        self.login_answers = []  # (status, Status dict) per login, the last repeating; default ok
        self.position_answers = []  # httpx.Response, exception or Status dict per request, the last repeating
        self.sessions = set()
        self.requests = []  # LastDateReceivedUtc of every positions request
        self.now = NOW
        self.clock = 0.0
        self.on_positions = None

    def add(self, uid, at, lat=-1.29, lon=36.82, name=None, readings=()):
        self.units[uid] = {
            "Uid": uid, "Name": name if name is not None else f"Truck {uid}", "Imei": "imei",
            "Position": {"Latitude": lat, "Longitude": lon, "GPSTimeUtc": gps(at), "Speed": 40.0,
                         "Address": "Mombasa Rd", "Odometer": 100.5, "EngineStatus": "On", "Heading": 90},
            "SensorReadings": list(readings)}

    @staticmethod
    def _next(answers):
        if not answers:
            return None
        return answers.pop(0) if len(answers) > 1 else answers[0]

    def handle(self, request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        if request.url.path.endswith("/Authentication/UserAuthenticate"):
            self.logins += 1
            answer = self._next(self.login_answers)
            if isinstance(answer, Exception):
                raise answer
            if isinstance(answer, httpx.Response):
                return answer
            if answer is not None:
                return httpx.Response(200, json={"Status": answer, "Result": None})
            if (params["username"], params["password"]) != (AUTH["username"], AUTH["password"]):
                return httpx.Response(200, json={"Status": {"Result": "Error", "ErrorCode": 10,
                                                            "Message": "error.InvalidUserOrPassword"}})
            session = f"SESSION-{self.logins}"
            self.sessions.add(session)
            return httpx.Response(200, json={"Status": {"Result": "ok"},
                                             "Result": {"UserIdGuid": "GUID-xyz-999", "SessionId": session}})
        assert request.url.path.endswith("/Units/LatestPositionsList"), request.url.path
        assert params["UserIdGuid"] == "GUID-xyz-999"
        self.requests.append(params["LastDateReceivedUtc"])
        if self.on_positions:
            self.on_positions()
        answer = self._next(self.position_answers)
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, httpx.Response):
            return answer
        if answer is not None:
            return httpx.Response(200, json={"Status": answer, "Result": None})
        if params["SessionId"] not in self.sessions:
            return httpx.Response(200, json={"Status": {"Result": "Error", "ErrorCode": 50018,
                                                        "Message": "error.UserSessionExpired"}})
        since = datetime.strptime(params["LastDateReceivedUtc"], "%d %b %Y %H:%M:%S").replace(tzinfo=timezone.utc)
        if self.raw is not None:
            result = self.raw
        else:
            result = [unit for unit in self.units.values()
                      if datetime.strptime(unit["Position"]["GPSTimeUtc"], "%Y-%m-%dT%H:%M:%S").replace(
                          tzinfo=timezone.utc) >= since]
        return httpx.Response(200, json={"Status": {"Result": "ok"}, "Result": result})

    def expire_sessions(self):
        self.sessions.clear()


class InMemoryState:
    def __init__(self):
        self.values = {}
        self.ttls = {}

    async def get_state(self, integration_id, action_id, source_id="no-source"):
        return json.loads(json.dumps(self.values.get((integration_id, action_id, source_id), {})))

    async def set_state(self, integration_id, action_id, state, source_id="no-source"):
        self.values[(integration_id, action_id, source_id)] = json.loads(json.dumps(state))

    async def set_if_absent(self, integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        key = (integration_id, action_id, source_id)
        if key in self.values:
            return False
        self.values[key] = 1
        self.ttls[key] = ttl_seconds
        return True

    async def delete_state(self, integration_id, action_id, source_id="no-source"):
        self.values.pop((integration_id, action_id, source_id), None)

    def get(self, integration, source_id, action_id="pull_observations"):
        return self.values.get((str(integration.id), action_id, source_id))

    def put(self, integration, source_id, value, action_id="pull_observations"):
        self.values[(str(integration.id), action_id, source_id)] = value

    def expire_reports(self):
        """What Redis does when the report keys' TTL runs out."""
        self.values = {k: v for k, v in self.values.items() if not k[2].startswith("__reported__")}


# Fixtures

@pytest.fixture(autouse=True)
def no_retry_waits():
    stamina.set_testing(True, attempts=3)
    yield
    stamina.set_testing(False)


@pytest.fixture
def api(mocker):
    fake = Fake3DTracking()
    mocker.patch.object(handlers, "_clock", side_effect=lambda: fake.clock)
    mocker.patch.object(handlers, "_now", side_effect=lambda: fake.now)
    with respx.mock(base_url=HOST, assert_all_called=False) as mock:
        mock.route().mock(side_effect=fake.handle)
        yield fake


@pytest.fixture
def state(mocker):
    store = InMemoryState()
    mocker.patch.object(handlers, "state_manager", store)
    return store


@pytest.fixture
def sent(mocker):
    return mocker.patch.object(handlers, "send_observations_to_gundi", new_callable=AsyncMock, return_value={})


@pytest.fixture
def warnings(mocker):
    return mocker.patch.object(handlers, "log_action_activity", new_callable=AsyncMock)


@pytest.fixture(autouse=True)
def activity(mocker):
    return mocker.patch("app.services.activity_logger.publish_event", new_callable=AsyncMock)


@pytest.fixture
def integration():
    return SimpleNamespace(id=uuid.uuid4(), base_url="",
                           configurations=[SimpleNamespace(action=SimpleNamespace(value="auth"), data=AUTH)])


async def pull(integration, **config):
    return await handlers.action_pull_observations(integration=integration,
                                                   action_config=PullObservationsConfig(**config))


def observations(sent):
    return [o for call in sent.call_args_list for o in call.kwargs["observations"]]


def sent_units(sent):
    return [o["source"] for o in observations(sent)]


def titles(warnings):
    return [call.kwargs["title"] for call in warnings.call_args_list]


def gundi_error(status):
    return GundiAPIError(status_code=status, detail=f"HTTP {status}")


def refuse(*uids, status=400):
    """A Gundi that refuses any request holding a position of one of `uids`."""
    async def send(observations, integration_id):
        if any(o["source"] in uids for o in observations):
            raise gundi_error(status)
        return {}
    return send


# The observation and the first run

@pytest.mark.asyncio
async def test_first_run_sends_a_position_as_v1_shaped_it(api, state, sent, warnings, integration):
    api.add("1001", NOW - 10 * MINUTE, name="KBX 123A",
            readings=[{"Name": "Fuel", "Value": "40", "MeasurementSign": "%"}])

    result = await pull(integration)

    assert observations(sent) == [{
        "source": "1001",
        "source_name": "KBX 123A",
        # v1 got its subject type from Gundi v1's device-group settings; v2 sends the connection's, truck by default.
        "subject_type": "truck",
        "type": "tracking-device",
        "recorded_at": iso(NOW - 10 * MINUTE),
        "location": {"lat": -1.29, "lon": 36.82},
        "additional": {"Speed": 40.0, "Address": "Mombasa Rd", "Odometer": 100.5, "EngineStatus": "On",
                       "Fuel": "40%"},
    }]
    # The first run asks for 7 days back, as v1, in v1's format.
    assert api.requests == [time_text(NOW - 7 * DAY, "%d %b %Y %H:%M:%S")]
    assert result["observations_sent"] == 1 and result["units"] == 1
    assert sent.call_args.kwargs["integration_id"] == str(integration.id)
    assert warnings.call_count == 0


@pytest.mark.asyncio
async def test_the_connections_subject_type_is_sent(api, state, sent, warnings, integration):
    api.add("1001", NOW - MINUTE)
    await pull(integration, subject_type="Car")
    assert observations(sent)[0]["subject_type"] == "car"


@pytest.mark.asyncio
async def test_a_unit_without_a_name_is_named_by_its_uid(api, state, sent, warnings, integration):
    api.add("1001", NOW - MINUTE, name="")
    await pull(integration)
    assert observations(sent)[0]["source_name"] == "1001"


@pytest.mark.asyncio
async def test_the_lookback_setting_sets_how_far_the_first_run_reads(api, state, sent, warnings, integration):
    api.add("old", NOW - 3 * DAY)
    api.add("new", NOW - MINUTE)
    await pull(integration, initial_lookback_days=2)
    assert api.requests == [time_text(NOW - 2 * DAY, "%d %b %Y %H:%M:%S")]
    assert sent_units(sent) == ["new"]


@pytest.mark.asyncio
async def test_nothing_new_sends_nothing(api, state, sent, warnings, integration):
    result = await pull(integration)
    assert sent.call_count == 0 and result["observations_sent"] == 0
    assert state.get(integration, handlers.REQUEST_SOURCE_ID) == {"requested_at": NOW}


# Later runs: the request cursor and the unit cursors

@pytest.mark.asyncio
async def test_a_later_run_asks_from_the_last_request_less_30_minutes(api, state, sent, warnings, integration):
    api.add("1001", NOW - MINUTE)
    await pull(integration)
    api.now = NOW + 3 * MINUTE
    await pull(integration)
    assert api.requests[1] == time_text(NOW - 30 * MINUTE, "%d %b %Y %H:%M:%S")


@pytest.mark.asyncio
async def test_the_overlap_sends_nothing_twice(api, state, sent, warnings, integration):
    api.add("1001", NOW - MINUTE)
    await pull(integration)
    api.now = NOW + 3 * MINUTE
    result = await pull(integration)
    assert sent_units(sent) == ["1001"]
    assert result["dropped"]["at_or_before_cursor"] == 1


@pytest.mark.asyncio
async def test_a_units_new_position_is_sent_next_run(api, state, sent, warnings, integration):
    api.add("1001", NOW - MINUTE)
    api.add("1002", NOW - 2 * MINUTE)
    await pull(integration)
    api.now = NOW + 3 * MINUTE
    api.add("1001", NOW + 2 * MINUTE, lat=-1.3)
    await pull(integration)
    assert [(o["source"], o["recorded_at"]) for o in observations(sent)] == [
        ("1002", iso(NOW - 2 * MINUTE)), ("1001", iso(NOW - MINUTE)), ("1001", iso(NOW + 2 * MINUTE))]


@pytest.mark.asyncio
async def test_a_position_that_reaches_3d_tracking_late_is_still_read(api, state, sent, warnings, integration):
    """The API filters by GPS time: a position uploaded after the run that should have read it."""
    await pull(integration)
    api.now = NOW + 3 * MINUTE
    api.add("1001", NOW - 5 * MINUTE)  # GPS time before the previous request, uploaded since
    await pull(integration)
    assert sent_units(sent) == ["1001"]


@pytest.mark.asyncio
async def test_one_units_clock_in_the_future_doesnt_hold_back_the_others(api, state, sent, warnings, integration):
    """v1 asked from the newest GPS time seen, so this unit froze the fleet until its time came."""
    api.add("fast", NOW + 30 * DAY)
    api.add("1001", NOW - MINUTE)
    result = await pull(integration)
    assert sent_units(sent) == ["1001"]
    assert result["dropped"]["in_the_future"] == 1
    api.now = NOW + 3 * MINUTE
    api.add("1001", NOW + 2 * MINUTE)
    await pull(integration)
    assert sent_units(sent) == ["1001", "1001"]
    assert api.requests[1] == time_text(NOW - 30 * MINUTE, "%d %b %Y %H:%M:%S")
    # A future position sets no cursor.
    assert "fast" not in state.get(integration, handlers.UNITS_SOURCE_ID)


@pytest.mark.asyncio
async def test_a_position_up_to_5_minutes_ahead_is_sent_once(api, state, sent, warnings, integration):
    api.add("1001", NOW + 4 * MINUTE)
    api.add("1002", NOW + 5 * MINUTE)
    await pull(integration)
    assert sorted(sent_units(sent)) == ["1001", "1002"]
    api.now = NOW + 3 * MINUTE  # both positions are still ahead of now, and served again
    await pull(integration)
    assert sent.call_count == 1


@pytest.mark.asyncio
async def test_units_reporting_future_times_are_warned_about_once_a_day(api, state, sent, warnings, integration):
    api.add("fast", NOW + DAY)
    await pull(integration)
    assert titles(warnings) == ["1 unit report times in the future; their positions are skipped until their "
                                "clocks are fixed"]
    assert warnings.call_args.kwargs["data"]["units"] == ["fast"]
    api.now = NOW + 3 * MINUTE
    await pull(integration)
    assert warnings.call_count == 1
    state.expire_reports()
    await pull(integration)
    assert warnings.call_count == 2


@pytest.mark.asyncio
async def test_the_request_never_reaches_further_back_than_the_lookback(api, state, sent, warnings, integration):
    state.put(integration, handlers.REQUEST_SOURCE_ID, {"requested_at": NOW - 30 * DAY})
    await pull(integration)
    assert api.requests == [time_text(NOW - 7 * DAY, "%d %b %Y %H:%M:%S")]


@pytest.mark.asyncio
@pytest.mark.parametrize("saved", [
    {"requested_at": NOW + 2 * 3600}, {"requested_at": "yesterday"}, {"requested_at": True}, [1, 2], "x", None,
])
async def test_a_damaged_request_cursor_is_ignored(api, state, sent, warnings, integration, saved):
    state.put(integration, handlers.REQUEST_SOURCE_ID, saved)
    await pull(integration)
    assert api.requests == [time_text(NOW - 7 * DAY, "%d %b %Y %H:%M:%S")]


@pytest.mark.asyncio
async def test_a_request_cursor_slightly_ahead_still_asks_from_it_less_the_overlap(api, state, sent, warnings,
                                                                                  integration):
    state.put(integration, handlers.REQUEST_SOURCE_ID, {"requested_at": NOW + 10 * MINUTE})
    await pull(integration)
    assert api.requests == [time_text(NOW - 20 * MINUTE, "%d %b %Y %H:%M:%S")]


@pytest.mark.asyncio
async def test_damaged_unit_cursors_are_ignored(api, state, sent, warnings, integration):
    api.add("1001", NOW - MINUTE)
    api.add("1002", NOW - MINUTE)
    api.add("1003", NOW - MINUTE)
    state.put(integration, handlers.UNITS_SOURCE_ID, {
        "1001": (NOW + 30 * DAY) * 1000,  # far in the future: would hold the unit back for a month
        "1002": "x",
        "1003": (NOW - 10 * MINUTE) * 1000,
    })
    await pull(integration)
    assert sorted(sent_units(sent)) == ["1001", "1002", "1003"]


@pytest.mark.asyncio
async def test_unit_cursors_that_arent_an_object_are_ignored(api, state, sent, warnings, integration):
    api.add("1001", NOW - MINUTE)
    state.put(integration, handlers.UNITS_SOURCE_ID, ["junk"])
    await pull(integration)
    assert sent_units(sent) == ["1001"]


@pytest.mark.asyncio
async def test_a_unit_cursor_that_isnt_finite_is_ignored(api, state, sent, warnings, integration):
    api.add("1001", NOW - MINUTE)
    state.put(integration, handlers.UNITS_SOURCE_ID, {"1001": float("-inf"), "1002": float("nan")})
    await pull(integration)
    assert sent_units(sent) == ["1001"]


@pytest.mark.asyncio
async def test_a_repeated_uid_sends_its_newest_position_once(api, state, sent, warnings, integration):
    api.add("1001", NOW - 2 * MINUTE)
    older = json.loads(json.dumps(api.units["1001"]))
    api.add("1001", NOW - MINUTE)
    api.raw = [older, api.units["1001"]]
    await pull(integration)
    assert [o["recorded_at"] for o in observations(sent)] == [iso(NOW - MINUTE)]


# Bad data is skipped, the rest is sent (plan.md section 2)

@pytest.mark.asyncio
@pytest.mark.parametrize("lat, lon, reason", [
    (0, 0, "zero_position"), (91, 36.8, "out_of_range"), (-1.3, 181, "out_of_range"), (-1.3, 270, "out_of_range"),
])
async def test_a_bad_position_is_skipped_and_counted(api, state, sent, warnings, integration, lat, lon, reason):
    api.add("bad", NOW - MINUTE, lat=lat, lon=lon)
    api.add("1001", NOW - MINUTE)
    result = await pull(integration)
    assert sent_units(sent) == ["1001"]
    assert result["dropped"][reason] == 1


@pytest.mark.asyncio
async def test_unreadable_units_are_skipped_and_warned_about_once_a_day(api, state, sent, warnings, integration):
    api.add("1001", NOW - MINUTE)
    no_position = {"Uid": "1002", "Name": "x", "Position": None, "SensorReadings": None}
    no_uid = {**api.units["1001"], "Uid": None}
    bad_reading = json.loads(json.dumps(api.units["1001"]))
    bad_reading.update(Uid="1003", SensorReadings=[{"Value": "1"}])
    api.raw = [api.units["1001"], no_position, no_uid, bad_reading]

    result = await pull(integration)

    assert sorted(sent_units(sent)) == ["1001", "1003"]
    assert (result["unreadable_positions"], result["positions_without_uid"], result["sensor_readings_skipped"]) == (
        1, 1, 1)
    assert titles(warnings) == ["Wells Fargo sent 2 positions and 1 sensor reading v2 couldn't read; they were "
                                "skipped, and the rest was sent"]
    api.now = NOW + 3 * MINUTE
    await pull(integration)
    assert warnings.call_count == 1  # once a day


@pytest.mark.asyncio
async def test_at_most_two_warning_rows_a_run(api, state, sent, warnings, integration):
    api.add("fast", NOW + DAY)
    api.add("1001", NOW - MINUTE)
    api.raw = [api.units["fast"], api.units["1001"], {"Uid": None}, {"Uid": "x", "Position": None}]
    await pull(integration)
    assert warnings.call_count == 2


# Gundi refusing observations: split, skip the refused one, no hold (plan.md section 0)

@pytest.mark.asyncio
async def test_an_observation_gundi_refuses_is_skipped_and_the_rest_sent(api, state, sent, warnings, integration):
    for n in range(1, 6):
        api.add(f"u{n}", NOW - n * MINUTE)
    sent.side_effect = refuse("u3")

    result = await pull(integration)

    accepted = [o["source"] for call in sent.call_args_list if not any(
        o["source"] == "u3" for o in call.kwargs["observations"]) for o in call.kwargs["observations"]]
    assert sorted(accepted) == ["u1", "u2", "u4", "u5"]
    assert result["observations_sent"] == 4 and result["observations_rejected"] == 1
    # Refused on its own: its cursor moves, so it isn't refused again every run. Its next position replaces it.
    assert "u3" in state.get(integration, handlers.UNITS_SOURCE_ID)
    sent.reset_mock()
    api.now = NOW + 3 * MINUTE
    await pull(integration)
    assert sent.call_count == 0
    assert state.get(integration, handlers.REQUEST_SOURCE_ID) == {"requested_at": NOW + 3 * MINUTE}


@pytest.mark.asyncio
async def test_gundi_refusing_every_position_skips_none(api, state, sent, warnings, integration):
    """Likely Gundi's fault (its configuration, say), not the data's: nothing is skipped for good."""
    for n in range(1, 4):
        api.add(f"u{n}", NOW - n * MINUTE)
    state.put(integration, handlers.REQUEST_SOURCE_ID, {"requested_at": NOW - 3 * MINUTE})
    sent.side_effect = gundi_error(400)
    with pytest.raises(GundiAPIError):
        await pull(integration)
    assert not state.get(integration, handlers.UNITS_SOURCE_ID)
    assert state.get(integration, handlers.REQUEST_SOURCE_ID) == {"requested_at": NOW - 3 * MINUTE}
    sent.side_effect = None
    api.now = NOW + 3 * MINUTE
    await pull(integration)
    assert sorted(sent_units(sent)[-3:]) == ["u1", "u2", "u3"]


@pytest.mark.asyncio
async def test_gundi_refusing_every_position_past_the_split_budget_skips_none(api, state, sent, warnings,
                                                                             integration, mocker):
    mocker.patch.object(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", 2)
    for n in range(1, 6):
        api.add(f"u{n}", NOW - n * MINUTE)
    sent.side_effect = gundi_error(422)
    with pytest.raises(GundiAPIError):
        await pull(integration)
    assert not state.get(integration, handlers.UNITS_SOURCE_ID)


@pytest.mark.asyncio
async def test_a_lone_position_gundi_refuses_is_skipped(api, state, sent, warnings, integration):
    api.add("u1", NOW - MINUTE)
    sent.side_effect = refuse("u1")
    result = await pull(integration)
    assert result["observations_rejected"] == 1 and "u1" in state.get(integration, handlers.UNITS_SOURCE_ID)


@pytest.mark.asyncio
async def test_a_gundi_outage_moves_no_cursor_and_ends_the_run(api, state, sent, warnings, integration):
    api.add("1001", NOW - MINUTE)
    state.put(integration, handlers.REQUEST_SOURCE_ID, {"requested_at": NOW - 3 * MINUTE})
    sent.side_effect = gundi_error(503)
    with pytest.raises(GundiAPIError):
        await pull(integration)
    assert not state.get(integration, handlers.UNITS_SOURCE_ID)
    assert state.get(integration, handlers.REQUEST_SOURCE_ID) == {"requested_at": NOW - 3 * MINUTE}
    sent.side_effect = None
    api.now = NOW + 3 * MINUTE
    await pull(integration)
    assert sent_units(sent)[-1] == "1001"


@pytest.mark.asyncio
async def test_a_send_cut_off_by_time_keeps_what_was_answered(api, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 2)
    for n in range(1, 6):
        api.add(f"u{n}", NOW - n * MINUTE)
    send_by = handlers._deadlines(0.0)[1]

    async def slow(observations, integration_id):
        api.clock = send_by  # the run's time to send is up after this batch
        return {}
    sent.side_effect = slow
    state.put(integration, handlers.REQUEST_SOURCE_ID, {"requested_at": NOW - 3 * MINUTE})

    result = await pull(integration)

    assert sent.call_count == 1 and result["positions_left_for_next_run"] == 3
    assert sorted(state.get(integration, handlers.UNITS_SOURCE_ID)) == ["u4", "u5"]  # oldest first
    # The request cursor stays, so the next run asks again for the positions not sent.
    assert state.get(integration, handlers.REQUEST_SOURCE_ID) == {"requested_at": NOW - 3 * MINUTE}


# The session

@pytest.mark.asyncio
async def test_the_session_is_kept_between_runs(api, state, sent, warnings, integration):
    await pull(integration)
    api.now = NOW + 3 * MINUTE
    await pull(integration)
    assert api.logins == 1 and len(api.requests) == 2


@pytest.mark.asyncio
async def test_a_session_older_than_a_day_is_replaced(api, state, sent, warnings, integration):
    await pull(integration)
    api.now = NOW + DAY + MINUTE
    await pull(integration)
    assert api.logins == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("cached", [
    {"user_id_guid": "GUID-xyz-999", "session_id": "SESSION-1", "issued_at": NOW + 3600},  # dated in the future
    {"user_id_guid": "GUID-xyz-999", "session_id": None, "issued_at": NOW},
    {"user_id_guid": "GUID-xyz-999", "session_id": "SESSION-1", "issued_at": "now"},
    ["junk"],
])
async def test_a_damaged_saved_session_isnt_used(api, state, sent, warnings, integration, cached):
    session = handlers._Session(str(integration.id), handlers._get_credentials(integration))
    state.put(integration, session.cache_key, cached, action_id=handlers.SESSION_ACTION_ID)
    await pull(integration)
    assert api.logins == 1


@pytest.mark.asyncio
async def test_the_saved_session_key_holds_no_credentials(api, state, sent, warnings, integration):
    await pull(integration)
    [key] = [k for k in state.values if k[1] == handlers.SESSION_ACTION_ID]
    assert "fleet1" not in key[2] and PASSWORD not in key[2]


@pytest.mark.asyncio
async def test_an_expired_session_costs_one_login_not_the_run(api, state, sent, warnings, integration):
    """v1 dropped the session and lost the run."""
    api.add("1001", NOW - MINUTE)
    await pull(integration)
    api.expire_sessions()
    api.now = NOW + 3 * MINUTE
    api.add("1001", NOW + 2 * MINUTE)
    await pull(integration)
    assert api.logins == 2 and len(api.requests) == 3
    assert sent_units(sent) == ["1001", "1001"]


@pytest.mark.asyncio
async def test_a_session_refused_right_after_login_ends_the_run_finally(api, state, sent, warnings, integration):
    api.position_answers = [{"Result": "Error", "ErrorCode": 50018, "Message": "error.UserSessionExpired"}]
    with pytest.raises(IntegrationBadResponseError) as error:
        await pull(integration)
    assert api.logins == 1 and len(api.requests) == 1
    assert error.value.status_code == 400 and not is_retryable_failure(error.value)
    assert "50018" in str(error.value)


@pytest.mark.asyncio
async def test_a_second_expiry_after_a_new_login_ends_the_run(api, state, sent, warnings, integration):
    await pull(integration)  # a session is kept
    api.now = NOW + 3 * MINUTE
    api.position_answers = [{"Result": "Error", "ErrorCode": 50018, "Message": "error.UserSessionExpired"}]
    with pytest.raises(IntegrationBadResponseError):
        await pull(integration)
    assert api.logins == 2 and len(api.requests) == 3  # one re-login, one repeat, no more


# Pauses: "Too many requests" and a refused login (plan.md section 0)

@pytest.mark.asyncio
async def test_rate_limiting_pauses_the_connection_for_15_minutes(api, state, sent, warnings, integration):
    api.position_answers = [{"Result": "Error", "ErrorCode": 9, "Message": "Too many requests"}]
    with pytest.raises(IntegrationRateLimitError) as error:
        await pull(integration)
    assert is_retryable_failure(error.value)
    assert "until 2026-12-11T12:15:00Z" in str(error.value)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID)["until"] == NOW + 15 * MINUTE

    # A redelivery, a scheduled run or "Run now" during the pause ends quietly, without calling the API.
    api.position_answers = []
    api.now = NOW + 10 * MINUTE
    result = await pull(integration)
    assert result["skipped"].startswith("Paused until 2026-12-11T12:15:00Z")
    assert len(api.requests) == 1 and api.logins == 1

    # After it, runs carry on, and the pause is cleared.
    api.now = NOW + 15 * MINUTE
    await pull(integration)
    assert len(api.requests) == 2
    assert state.get(integration, handlers.PAUSE_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_http_429_pauses_too(api, state, sent, warnings, integration):
    api.position_answers = [httpx.Response(429)]
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID)


@pytest.mark.asyncio
async def test_rate_limiting_isnt_retried_within_the_run(api, state, sent, warnings, integration):
    api.position_answers = [{"Result": "Error", "Message": "Too many requests"}]
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)
    assert len(api.requests) == 1


@pytest.mark.asyncio
async def test_a_refused_login_pauses_and_is_final(api, state, sent, warnings, integration):
    integration.configurations[0].data = {**AUTH, "password": "wrong"}
    with pytest.raises(IntegrationAuthError) as error:
        await pull(integration)
    assert not is_retryable_failure(error.value)
    assert "error.InvalidUserOrPassword" in str(error.value) and "wrong" not in str(error.value)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID)
    # At 3-minute runs, the pause keeps a wrong password from locking the account.
    api.now = NOW + 3 * MINUTE
    await pull(integration)
    assert api.logins == 1


@pytest.mark.asyncio
async def test_too_many_requests_at_login_pauses(api, state, sent, warnings, integration):
    api.login_answers = [{"Result": "Error", "Message": "Too many requests"}]
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID)


@pytest.mark.asyncio
@pytest.mark.parametrize("pause", [
    {"until": NOW + 2 * 3600},  # further ahead than a pause can be: damaged
    {"until": NOW - 1},
    {"until": "later"},
    ["x"],
])
async def test_a_damaged_or_ended_pause_doesnt_stop_the_run(api, state, sent, warnings, integration, pause):
    state.put(integration, handlers.PAUSE_SOURCE_ID, pause)
    result = await pull(integration)
    assert "skipped" not in result and len(api.requests) == 1


# Other failures, and how Pub/Sub treats them (plan.md section 0, "Pub/Sub redelivery")

@pytest.mark.asyncio
async def test_another_error_status_is_a_final_bad_response(api, state, sent, warnings, integration):
    api.position_answers = [{"Result": "Error", "ErrorCode": 1, "Message": "error.InvalidDate"}]
    with pytest.raises(IntegrationBadResponseError) as error:
        await pull(integration)
    assert not is_retryable_failure(error.value)
    assert "error code 1" in str(error.value) and "error.InvalidDate" in str(error.value)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_a_server_error_is_retried_then_left_to_pubsub(api, state, sent, warnings, integration):
    api.position_answers = [httpx.Response(503)]
    with pytest.raises(IntegrationBadResponseError) as error:
        await pull(integration)
    assert len(api.requests) == 3  # stamina's attempts
    assert error.value.status_code == 503 and is_retryable_failure(error.value)
    assert state.get(integration, handlers.REQUEST_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_a_server_error_that_passes_is_retried_within_the_run(api, state, sent, warnings, integration):
    api.add("1001", NOW - MINUTE)
    api.position_answers = [httpx.Response(502), None]
    await pull(integration)
    assert sent_units(sent) == ["1001"]


@pytest.mark.asyncio
async def test_unreachable_is_a_retryable_connection_error(api, state, sent, warnings, integration):
    api.login_answers = [httpx.ConnectError("refused")]
    with pytest.raises(IntegrationConnectionError) as error:
        await pull(integration)
    assert is_retryable_failure(error.value) and api.logins == 3


@pytest.mark.asyncio
async def test_an_unreadable_answer_is_retried_by_pubsub(api, state, sent, warnings, integration):
    api.position_answers = [httpx.Response(200, text="<html>maintenance</html>")]
    with pytest.raises(IntegrationBadResponseError) as error:
        await pull(integration)
    assert is_retryable_failure(error.value)


# The run lock and the deadline

@pytest.mark.asyncio
async def test_a_run_is_skipped_while_another_holds_the_lock(api, state, sent, warnings, integration):
    state.put(integration, handlers.RUN_LOCK_SOURCE_ID, 1)
    result = await pull(integration)
    assert "skipped" in result and api.requests == []


@pytest.mark.asyncio
async def test_the_lock_is_released_after_a_run_and_after_a_failure(api, state, sent, warnings, integration):
    await pull(integration)
    assert state.get(integration, handlers.RUN_LOCK_SOURCE_ID) is None
    api.position_answers = [httpx.Response(503)]
    with pytest.raises(IntegrationError):
        await pull(integration)
    assert state.get(integration, handlers.RUN_LOCK_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_the_lock_outlives_the_runners_limit(api, state, sent, warnings, integration, mocker):
    seen = {}

    def look():
        key = (str(integration.id), "pull_observations", handlers.RUN_LOCK_SOURCE_ID)
        seen["ttl"] = state.ttls[key]
    api.on_positions = look
    await pull(integration)
    assert seen["ttl"] > handlers.settings.MAX_ACTION_EXECUTION_TIME


# Secrets: never in a log, an error or a failure event (plan.md section 0)

SECRETS = (PASSWORD, "SESSION-1", "SESSION-2", "GUID-xyz-999")


def test_the_httpx_logger_drops_query_strings():
    """httpx logs every request's URL at INFO, password or session id included."""
    assert [f for f in logging.getLogger("httpx").filters if isinstance(f, handlers.DropQueryStrings)]


def log_record(msg, args):
    return logging.LogRecord("httpx", logging.INFO, __file__, 1, msg, args, None)


@pytest.mark.parametrize("url", [
    httpx.URL(f"https://api.example.test/api/v1.0/Authentication/UserAuthenticate?username=u&password={PASSWORD}"),
    f"https://api.example.test/api/v1.0/Authentication/UserAuthenticate?username=u&password={PASSWORD}",
    httpx.URL("https://api.example.test/api/v1.0/Units/LatestPositionsList?UserIdGuid=GUID-xyz-999&SessionId=SESSION-1"),
])
def test_the_filter_keeps_the_request_line_without_its_query(url):
    record = log_record('HTTP Request: %s %s "%s %d %s"', ("GET", url, "HTTP/1.1", 200, "OK"))
    assert handlers.DropQueryStrings().filter(record)
    message = record.getMessage()
    assert message.startswith("HTTP Request: GET https://api.example.test/api/v1.0/") and message.endswith('200 OK"')
    assert "?" not in message and not [secret for secret in SECRETS if secret in message]


def test_the_filter_keeps_a_gundi_request_line_whole():
    url = httpx.URL("https://sensors.api.example.test/v2/observations/")
    record = log_record('HTTP Request: %s %s "%s %d %s"', ("POST", url, "HTTP/1.1", 200, "OK"))
    assert handlers.DropQueryStrings().filter(record)
    assert record.getMessage() == (
        'HTTP Request: POST https://sensors.api.example.test/v2/observations/ "HTTP/1.1 200 OK"')


@pytest.mark.parametrize("msg, args", [
    (f"HTTP Request: GET https://api.example.test/a?password={PASSWORD}", ()),  # a query in the text itself
    ("HTTP Request: %s %s %d", ("GET",)),  # can't be formatted
])
def test_the_filter_drops_a_line_it_cant_make_safe(msg, args):
    assert handlers.DropQueryStrings().filter(log_record(msg, args)) is False


def test_the_filter_passes_other_lines_unchanged():
    record = log_record("closing %s", ("connection",))
    assert handlers.DropQueryStrings().filter(record) and record.getMessage() == "closing connection"


@pytest.mark.asyncio
async def test_no_secret_reaches_the_service_log(api, state, sent, warnings, integration, caplog):
    caplog.set_level(logging.DEBUG)
    api.add("1001", NOW - MINUTE)
    await pull(integration)
    api.expire_sessions()
    api.now = NOW + 3 * MINUTE
    await pull(integration)  # a re-login
    api.position_answers = [httpx.ReadTimeout("slow")]
    api.now = NOW + 6 * MINUTE
    with pytest.raises(IntegrationConnectionError):
        await pull(integration)
    text = caplog.text
    assert not [secret for secret in SECRETS if secret in text]
    assert "UserAuthenticate?" not in text and "LatestPositionsList?" not in text
    # The requests are still logged, without their queries.
    assert f"HTTP Request: GET {ENDPOINT}Authentication/UserAuthenticate " in text
    assert f"HTTP Request: GET {ENDPOINT}Units/LatestPositionsList " in text


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [httpx.Response(500), httpx.ReadTimeout("slow"),
                                    httpx.Response(200, text="not json")])
async def test_no_secret_reaches_a_failure_event(api, state, sent, warnings, integration, activity, mocker, answer):
    """The template masks only keys that look secret; SessionId and UserIdGuid don't, and the Failed event carries
    the whole traceback, chained causes included."""
    from app.services import action_runner
    published = mocker.patch.object(action_runner, "publish_event", new_callable=AsyncMock)
    await pull(integration)  # a session is kept, so the failing run sends it
    api.position_answers = [answer]
    api.now = NOW + 3 * MINUTE
    try:
        await pull(integration)
    except Exception as e:
        error = e
        await action_runner._handle_error(e, integration_id=str(integration.id), action_id="pull_observations",
                                          classify_heuristics=True)
    events = [call.kwargs["event"].json() for mock in (activity, published) for call in mock.call_args_list]
    traced = "".join(traceback.format_exception(type(error), error, error.__traceback__))
    assert len(published.call_args_list) == 1
    for text in (*events, traced, str(error)):
        assert not [secret for secret in SECRETS if secret in text], text
        assert "UserAuthenticate?" not in text and "LatestPositionsList?" not in text


@pytest.mark.asyncio
async def test_a_failed_login_leaks_no_password_to_a_failure_event(api, state, sent, warnings, integration, activity,
                                                                    mocker):
    from app.services import action_runner
    published = mocker.patch.object(action_runner, "publish_event", new_callable=AsyncMock)
    api.login_answers = [httpx.ConnectError(f"failed {ENDPOINT}Authentication/UserAuthenticate?password={PASSWORD}")]
    try:
        await pull(integration)
    except Exception as e:
        await action_runner._handle_error(e, integration_id=str(integration.id), action_id="pull_observations",
                                          classify_heuristics=True)
    events = [call.kwargs["event"].json() for mock in (activity, published) for call in mock.call_args_list]
    assert events and not [event for event in events if PASSWORD in event]


# A failed send keeps the observations out of the portal's Logs tab

def gundi_error_with_request(status, name):
    """A GundiAPIError as gundi-client-v2 raises it: chained from httpx's error, which holds the request (the
    observations) and Gundi's answer quoting them."""
    request = httpx.Request("POST", "https://gundi.example.test/v2/observations/", json=[{"source_name": name}])
    response = httpx.Response(status, request=request, text=f'{{"detail": "bad observation for {name}"}}')
    try:
        try:
            response.raise_for_status()
        except httpx.HTTPStatusError as cause:
            raise GundiAPIError(status_code=status, detail=response.text) from cause
    except GundiAPIError as error:
        return error


def gundi_timeout_with_request(name):
    request = httpx.Request("POST", "https://gundi.example.test/v2/observations/", json=[{"source_name": name}])
    return httpx.ReadTimeout("timed out", request=request)


async def failure_event_texts(error, integration, mocker):
    from app.services import action_runner
    publish = mocker.patch.object(action_runner, "publish_event", AsyncMock())
    try:
        raise error
    except Exception as e:
        response = await action_runner._handle_error(e, str(integration.id), "pull_observations")
    published = str([call.kwargs or call.args for call in publish.call_args_list])
    return [response.body.decode(), published, str(error),
            "".join(traceback.format_exception(type(error), error, error.__traceback__))]


@pytest.mark.asyncio
@pytest.mark.parametrize("status, retryable", [(503, True), (400, False)])
async def test_a_failed_send_puts_no_observation_data_in_the_failure_event(api, state, sent, warnings, integration,
                                                                         mocker, status, retryable):
    name = "QUOTED-UNIT-NAME"
    api.add("1001", NOW - MINUTE, name=name)
    api.add("1002", NOW - MINUTE)  # Gundi refusing every position of a batch ends the run
    sent.side_effect = gundi_error_with_request(status, name)
    with pytest.raises(GundiAPIError) as raised:
        await pull(integration)
    error = raised.value
    assert error.status_code == status and is_retryable_failure(error) is retryable  # the retry verdict is kept
    for text in await failure_event_texts(error, integration, mocker):
        assert name not in text


@pytest.mark.asyncio
async def test_a_gundi_timeout_puts_no_observation_data_in_the_failure_event(api, state, sent, warnings, integration,
                                                                            mocker):
    name = "QUOTED-UNIT-NAME"
    api.add("1001", NOW - MINUTE, name=name)
    sent.side_effect = gundi_timeout_with_request(name)
    with pytest.raises(httpx.ReadTimeout) as raised:
        await pull(integration)
    assert is_retryable_failure(raised.value)  # still a connection problem, retried
    for text in await failure_event_texts(raised.value, integration, mocker):
        assert name not in text


@pytest.mark.asyncio
async def test_an_error_while_splitting_a_refused_batch_doesnt_carry_gundis_refusal(api, state, sent, warnings,
                                                                                    integration):
    """The refusal's text may quote the observations; an error in a half must not carry it as its context, or the
    runner's failure event would print it in the traceback."""
    api.add("1001", NOW - MINUTE)
    api.add("1002", NOW - MINUTE)
    sent.side_effect = [GundiAPIError(status_code=400, detail="bad observation QUOTED-DATA"), RuntimeError("bug")]
    with pytest.raises(RuntimeError) as raised:
        await pull(integration)
    chain, error = [], raised.value
    while error is not None:
        chain.append(error)
        error = error.__cause__ or error.__context__
    assert not any("QUOTED-DATA" in str(link) for link in chain)
