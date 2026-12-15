"""Client for the 3D Tracking API, which Wells Fargo Tracking's accounts run on.

What the API does, from the Gundi v1 connector (cdip-integrations/wellsfargo) and a read-only probe of the live API
(cdip-integrations/wellsfargo/plan.md, section 0, "Things to verify"):

- Log in with `GET {api root}Authentication/UserAuthenticate?username=…&password=…`. POST is refused (404), so the
  password has to travel in the query string. The answer's `Result` holds `UserIdGuid` and `SessionId`.
- `GET Units/LatestPositionsList?UserIdGuid=…&SessionId=…&LastDateReceivedUtc=…` returns every unit whose latest
  position's GPS time (UTC) is at or after `LastDateReceivedUtc`: one entry per unit, its latest position only. The
  answer isn't paged.
- Every answer is HTTP 200 with `Status: {"Result": "ok" | "Error", "ErrorCode", "Message"}`. An expired or unknown
  session is `ErrorCode` 50018, "error.UserSessionExpired"; v1 also paused on a message with "Too many requests".

Requests carry the password or the session id in their URL, so no URL ever leaves this module: errors say what
failed without it, and no error is raised from an httpx error (which holds the request and its URL), so a traceback
can't show it either. Callers keep the `httpx` logger above INFO, which otherwise logs every request's URL.

This module is independent of Gundi: functions take plain values, return plain values, and raise the exceptions
below. Retries, re-login, pauses and time budgets are the caller's concern.
"""
import json
import math
from datetime import datetime, timezone
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

import httpx

DEFAULT_TIMEOUT = httpx.Timeout(20.0, connect=3.1)  # as in the v1 connector

# The `Position` fields v1 sent in `additional`, with the API's types.
POSITION_FIELDS = ("Speed", "Address", "Odometer", "EngineStatus")
# How much of an unreadable unit, or of an error message, is kept.
SAMPLE_LENGTH = 200
SESSION_EXPIRED_CODE = "50018"
SESSION_EXPIRED_TEXT = "UserSessionExpired"
RATE_LIMITED_TEXT = "Too many requests"
# Month names for LastDateReceivedUtc, as v1 sent it ("14 Dec 2026 10:00:00"). Not strftime's %b, which follows
# the process's locale.
MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


# Errors

class WellsFargoError(Exception):
    """Base class for Wells Fargo client errors."""


class WellsFargoConnectionError(WellsFargoError):
    """3D Tracking could not be reached, or the connection broke before a full answer arrived."""

    def __init__(self, *, what: str, error_type: str, invalid_url: bool = False):
        self.what = what
        self.error_type = error_type  # the httpx error's name only: the error itself holds the request's URL
        self.invalid_url = invalid_url  # the API root can't be sent to at all
        super().__init__(f"Could not reach Wells Fargo (3D Tracking) for the {what} request: {error_type}")


class WellsFargoRequestRejected(WellsFargoError):
    """3D Tracking answered with an HTTP error status (it answers its own errors with HTTP 200 and a Status)."""

    def __init__(self, *, what: str, status_code: int):
        self.what = what
        self.status_code = status_code
        super().__init__(f"Wells Fargo (3D Tracking) rejected the {what} request: HTTP {status_code}")


class WellsFargoRateLimited(WellsFargoError):
    """3D Tracking refused a request for making too many: HTTP 429, or its "Too many requests" error status."""

    def __init__(self, *, what: str, status_code: Optional[int] = None, error_code: Optional[str] = None,
                 message: Optional[str] = None):
        self.what = what
        self.status_code = status_code
        self.error_code = error_code
        self.message = message
        super().__init__(f"Wells Fargo (3D Tracking) is rate limiting the {what} request"
                         + (f": {message}" if message else ""))


class WellsFargoApiError(WellsFargoError):
    """3D Tracking answered a request with an error status (`Status.Result` "Error")."""

    def __init__(self, *, what: str, error_code: Optional[str], message: Optional[str], text: Optional[str] = None):
        self.what = what
        self.error_code = error_code
        self.message = message
        super().__init__(text or f"Wells Fargo (3D Tracking) answered the {what} request with an error"
                                 f"{_detail(error_code, message)}")


class WellsFargoAuthError(WellsFargoApiError):
    """The login was refused: the username or password is wrong, or the account is locked."""

    def __init__(self, *, error_code: Optional[str], message: Optional[str]):
        super().__init__(what="login", error_code=error_code, message=message,
                         text=f"Wells Fargo (3D Tracking) refused the login{_detail(error_code, message)}. "
                              "Check the username and password.")


class WellsFargoSessionExpired(WellsFargoApiError):
    """A data request was refused because the session has expired, or is unknown: log in again."""


class WellsFargoBadResponse(WellsFargoError):
    """3D Tracking answered with something that can't be read: not JSON, no Status, or not the expected shape."""

    def __init__(self, *, what: str, reason: str):
        self.what = what
        self.reason = reason
        super().__init__(f"Wells Fargo (3D Tracking) returned an unreadable {what} response: {reason}")


def _short(text: Any) -> Optional[str]:
    if text is None:
        return None
    text = str(text).strip()
    return text[:SAMPLE_LENGTH] or None


def _detail(error_code: Optional[str], message: Optional[str]) -> str:
    parts = [part for part in (f"error code {error_code}" if error_code else None, message) if part]
    return f" ({', '.join(parts)})" if parts else ""


# Values

class Session:
    """A login's session. Its ids authorise every data request, so they never show in a repr or a traceback."""

    __slots__ = ("user_id_guid", "session_id")

    def __init__(self, user_id_guid: str, session_id: str):
        self.user_id_guid = user_id_guid
        self.session_id = session_id

    def __repr__(self) -> str:
        return "Session(user_id_guid='**********', session_id='**********')"

    def __eq__(self, other) -> bool:
        return (isinstance(other, Session) and other.user_id_guid == self.user_id_guid
                and other.session_id == self.session_id)


class Unit(NamedTuple):
    uid: str
    name: Optional[str]
    recorded_at: datetime
    timestamp_ms: int
    latitude: float
    longitude: float
    # As v1 sent it: Speed, Address, Odometer and EngineStatus, then one entry per sensor reading.
    additional: Dict[str, Any]


class UnitList(list):
    """The units of an answer that could be read, and counts of what couldn't."""

    def __init__(self, units=(), *, unreadable: int = 0, no_uid: int = 0, readings_skipped: int = 0,
                 sample: Optional[str] = None):
        super().__init__(units)
        self.unreadable = unreadable  # units without a usable position or time
        self.no_uid = no_uid  # units without a Uid: their positions have no device to go to
        self.readings_skipped = readings_skipped  # sensor readings without a name or a value
        self.sample = sample  # the last unreadable unit, shortened, for the activity log


# Pure helpers

def format_since(moment: datetime) -> str:
    """A time as LastDateReceivedUtc takes it, in UTC: "14 Dec 2026 10:00:00", as v1 sent it."""
    moment = moment.astimezone(timezone.utc)
    return f"{moment.day:02d} {MONTHS[moment.month - 1]} {moment.year} {moment:%H:%M:%S}"


def parse_time(value: Any) -> Optional[datetime]:
    """A GPS time as a UTC datetime, or None if it can't be read.

    The API sends `YYYY-MM-DDTHH:MM:SS` in UTC. Fractions of a second, a `Z` or an offset are read too (v1 crashed
    on them), whatever the number of decimals: Python 3.10's fromisoformat takes only 3 or 6.
    """
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    head, offset = text, ""
    for sign in ("+", "-"):
        at = text.rfind(sign)
        if at > 10:  # past the date's own dashes
            head, offset = text[:at], text[at:]
            break
    head, _, fraction = head.partition(".")
    if fraction and not fraction.isdigit():
        return None
    try:
        moment = datetime.fromisoformat(head + offset)
        if fraction:
            moment = moment.replace(microsecond=int((fraction + "000000")[:6]))
        return moment.replace(tzinfo=timezone.utc) if moment.tzinfo is None else moment.astimezone(timezone.utc)
    except (ValueError, OverflowError):  # OverflowError: an offset at either end of the date range
        return None


def _coordinate(value: Any) -> Optional[float]:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _uid(value: Any) -> Optional[str]:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text or None


def _sample(item: Any) -> str:
    try:
        text = json.dumps(item, default=str)
    except (TypeError, ValueError):
        text = repr(item)
    return text[:SAMPLE_LENGTH]


def _additional(position: Dict[str, Any], readings: Any) -> Tuple[Dict[str, Any], int]:
    """v1's `additional`, and how many sensor readings were skipped.

    As v1: the four Position fields with the API's types, then each reading's `Name` → `"{Value}{MeasurementSign}"`,
    a reading overwriting a Position field of the same name. Unlike v1, a missing sign is left out rather than
    written "None", and a reading without a name or a value is skipped rather than crashing the run.
    """
    additional = {field: position.get(field) for field in POSITION_FIELDS}
    skipped = 0
    for reading in readings if isinstance(readings, list) else ():
        name = reading.get("Name") if isinstance(reading, dict) else None
        value = reading.get("Value") if isinstance(reading, dict) else None
        if not isinstance(name, str) or not name.strip() or value is None:
            skipped += 1
            continue
        sign = reading.get("MeasurementSign")
        additional[name] = f"{value}{sign if sign is not None else ''}"
    return additional, skipped


def parse_units(items: List[Any]) -> UnitList:
    """The units of a LatestPositionsList answer, counting what can't be read rather than failing on it."""
    units: List[Unit] = []
    unreadable = no_uid = readings_skipped = 0
    sample = None
    for item in items:
        if not isinstance(item, dict):
            unreadable, sample = unreadable + 1, _sample(item)
            continue
        uid = _uid(item.get("Uid"))
        if uid is None:
            no_uid += 1
            continue
        position = item.get("Position")
        recorded_at = parse_time(position.get("GPSTimeUtc")) if isinstance(position, dict) else None
        latitude = _coordinate(position.get("Latitude")) if isinstance(position, dict) else None
        longitude = _coordinate(position.get("Longitude")) if isinstance(position, dict) else None
        if recorded_at is None or latitude is None or longitude is None:
            unreadable, sample = unreadable + 1, _sample({"Uid": uid, "Position": position})
            continue
        additional, skipped = _additional(position, item.get("SensorReadings"))
        readings_skipped += skipped
        units.append(Unit(uid=uid, name=_uid(item.get("Name")), recorded_at=recorded_at,
                          timestamp_ms=int(recorded_at.timestamp() * 1000), latitude=latitude, longitude=longitude,
                          additional=additional))
    return UnitList(units, unreadable=unreadable, no_uid=no_uid, readings_skipped=readings_skipped, sample=sample)


# Requests

def _url(endpoint: str, path: str) -> str:
    # v1 appended the path to the stored endpoint as is, so endpoints were stored ending in "/".
    return f"{endpoint.rstrip('/')}/{path}"


async def _get(url: str, params: Dict[str, str], *, what: str, timeout: httpx.Timeout,
               http: Optional[httpx.AsyncClient]) -> httpx.Response:
    """One GET, on `http` when given, else on a client of its own. Errors never carry the URL (see the module)."""
    try:
        if http is not None:
            return await http.get(url, params=params, timeout=timeout)
        async with httpx.AsyncClient(timeout=timeout) as client:
            return await client.get(url, params=params)
    except (httpx.InvalidURL, httpx.UnsupportedProtocol) as e:
        error = WellsFargoConnectionError(what=what, error_type=type(e).__name__, invalid_url=True)
    except (httpx.TransportError, httpx.DecodingError) as e:
        error = WellsFargoConnectionError(what=what, error_type=type(e).__name__)
    # Raised outside the except blocks, so the httpx error (and its URL) isn't chained in as the context.
    raise error


def _status(response: httpx.Response, what: str) -> Dict[str, Any]:
    """The answer's JSON body, once its HTTP status and `Status` are known to be readable."""
    if response.status_code == 429:
        raise WellsFargoRateLimited(what=what, status_code=429)
    if not 200 <= response.status_code < 300:
        raise WellsFargoRequestRejected(what=what, status_code=response.status_code)
    body = None
    try:
        body = response.json()
    except ValueError:
        pass
    if body is None:
        raise WellsFargoBadResponse(what=what, reason="not JSON")
    if not isinstance(body, dict) or not isinstance(body.get("Status"), dict):
        raise WellsFargoBadResponse(what=what, reason="no Status in the response")
    return body


def _error(body: Dict[str, Any]) -> Optional[tuple]:
    """(error code, message) if the answer's Status is an error, else None."""
    status = body["Status"]
    if str(status.get("Result", "")).strip().lower() != "error":
        return None
    return _short(status.get("ErrorCode")), _short(status.get("Message"))


def _is_rate_limit(message: Optional[str]) -> bool:
    return bool(message) and RATE_LIMITED_TEXT.lower() in message.lower()


async def login(endpoint: str, username: str, password: str, *, timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                http: Optional[httpx.AsyncClient] = None) -> Session:
    """Log in and return the session. The credentials go in the query string: the API takes no other way."""
    what = "login"
    response = await _get(_url(endpoint, "Authentication/UserAuthenticate"),
                          {"username": username, "password": password}, what=what, timeout=timeout, http=http)
    body = _status(response, what)
    error = _error(body)
    if error:
        error_code, message = error
        if _is_rate_limit(message):
            raise WellsFargoRateLimited(what=what, error_code=error_code, message=message)
        raise WellsFargoAuthError(error_code=error_code, message=message)
    result = body.get("Result")
    user_id_guid = result.get("UserIdGuid") if isinstance(result, dict) else None
    session_id = result.get("SessionId") if isinstance(result, dict) else None
    if not all(isinstance(value, str) and value.strip() for value in (user_id_guid, session_id)):
        # Not a refusal: the login was accepted, but the answer isn't 3D Tracking's (a wrong API URL, say).
        raise WellsFargoBadResponse(what=what, reason="no session in the response")
    return Session(user_id_guid=user_id_guid.strip(), session_id=session_id.strip())


async def get_latest_positions(endpoint: str, session: Session, since: datetime, *,
                               timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                               http: Optional[httpx.AsyncClient] = None) -> UnitList:
    """Each unit's latest position, for the units whose latest GPS time is at or after `since`."""
    what = "latest positions"
    response = await _get(_url(endpoint, "Units/LatestPositionsList"),
                          {"UserIdGuid": session.user_id_guid, "SessionId": session.session_id,
                           "LastDateReceivedUtc": format_since(since)},
                          what=what, timeout=timeout, http=http)
    body = _status(response, what)
    error = _error(body)
    if error:
        error_code, message = error
        if _is_rate_limit(message):
            raise WellsFargoRateLimited(what=what, error_code=error_code, message=message)
        if error_code == SESSION_EXPIRED_CODE or (message and SESSION_EXPIRED_TEXT.lower() in message.lower()):
            raise WellsFargoSessionExpired(what=what, error_code=error_code, message=message)
        raise WellsFargoApiError(what=what, error_code=error_code, message=message)
    result = body.get("Result")
    if result is None:
        return UnitList()
    if not isinstance(result, list):
        raise WellsFargoBadResponse(what=what, reason="expected Result to be a list")
    return parse_units(result)
