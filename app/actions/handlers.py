"""Wells Fargo Tracking actions: check the credentials, and pull each vehicle's latest position into Gundi.

Built to cdip-integrations/wellsfargo/plan.md and wellsfargo_v2_migration.feature (CONNECTORS-834).

A run makes one data request: 3D Tracking's `LatestPositionsList`, which gives each unit's latest position only,
for the units whose GPS time is at or after the time asked for. So:
  - the time asked for is when the previous request was made, less REQUEST_OVERLAP_SECONDS, and never a time taken
    from the data: v1 asked from the newest GPS time seen, so one unit with a clock in the future held back every
    other unit until that time came (plan.md section 2);
  - each unit has a cursor, the GPS time of its last position Gundi has answered, so the overlap sends nothing
    twice.
"""
import asyncio
import functools
import hashlib
import logging
import math
import re
import time
from datetime import datetime, timezone
from typing import Dict, List, NamedTuple, Optional, Tuple
from urllib.parse import urlparse, urlsplit, urlunsplit

import httpx
import pydantic
import stamina
from gundi_core.events import LogLevel
from gundi_client_v2.errors import GundiAPIError
from gundi_core.schemas.v2 import Integration

from app import settings
from app.services.action_scheduler import crontab_schedule
from app.services.activity_logger import activity_logger, ephemeral_run, log_action_activity
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
    source_status_code,
)
from app.services.gundi import GUNDI_API_RETRY, send_observations_to_gundi
from app.services.state import IntegrationStateManager
from app.services.url_policy import validate_outbound_url
from app.services.utils import find_config_for_action
from . import client
from .client import (
    Session,
    Unit,
    UnitList,
    WellsFargoApiError,
    WellsFargoAuthError,
    WellsFargoBadResponse,
    WellsFargoConnectionError,
    WellsFargoError,
    WellsFargoRateLimited,
    WellsFargoRequestRejected,
    WellsFargoSessionExpired,
)
from .configurations import DEFAULT_ENDPOINT, AuthenticateConfig, PullObservationsConfig
from .core import action_title

logger = logging.getLogger(__name__)



def _without_query(value):
    """A URL without its query string and fragment; any other value as it is."""
    if isinstance(value, httpx.URL):
        return value.copy_with(query=None, fragment=None)
    if isinstance(value, str) and "://" in value and ("?" in value or "#" in value):
        parts = urlsplit(value)
        return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
    return value


URL_WITH_QUERY = re.compile(r"://\S*\?")


class DropQueryStrings(logging.Filter):
    """Logs request URLs without their query strings, and drops a record it can't make safe.

    The login's password and every data request's session id travel in the URL's query (the API takes them no other
    way), and httpx logs every request's URL at INFO, the template's default level: `HTTP Request: GET <url> "..."`,
    the URL passed as an argument. The template's redaction doesn't reach the service log. Dropping the query keeps
    the line (the method, address and status of every request, Gundi's included) without the credentials. A record
    whose message still holds a URL with a query (a format this doesn't know), or that can't be formatted, is not
    logged at all.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            if isinstance(record.args, tuple):
                record.args = tuple(_without_query(arg) for arg in record.args)
            elif isinstance(record.args, dict):
                record.args = {key: _without_query(value) for key, value in record.args.items()}
            message = record.getMessage()
        except Exception:
            return False
        return not URL_WITH_QUERY.search(message)


# On the logger httpx logs requests through, so it applies whatever handlers the runner configures. httpcore's
# DEBUG traces carry no URL (checked with httpx 0.28 and httpcore 1.0).
if not any(isinstance(existing, DropQueryStrings) for existing in logging.getLogger("httpx").filters):
    logging.getLogger("httpx").addFilter(DropQueryStrings())

state_manager = IntegrationStateManager()

PULL_OBSERVATIONS_ACTION_ID = "pull_observations"
# State kept under the pull action, each under its own source_id:
#   UNITS_SOURCE_ID           {<Uid>: <epoch ms of the unit's last position Gundi answered>}
#   REQUEST_SOURCE_ID         {"requested_at": <epoch s of the last request whose positions were all answered>}
#   PAUSE_SOURCE_ID           {"until": <epoch s>, "reason": <text>}: no run calls 3D Tracking before then
#   RUN_LOCK_SOURCE_ID        held while a pull runs, so a slow run is never overlapped by the next one
#   UNREADABLE_REPORT_SOURCE_ID / FUTURE_REPORT_SOURCE_ID  set for REPORT_EVERY_SECONDS once reported
UNITS_SOURCE_ID = "__unit_cursors__"
REQUEST_SOURCE_ID = "__request_cursor__"
PAUSE_SOURCE_ID = "__pause__"
RUN_LOCK_SOURCE_ID = "__pull_observations_run_lock__"
UNREADABLE_REPORT_SOURCE_ID = "__reported__:unreadable"
FUTURE_REPORT_SOURCE_ID = "__reported__:in_the_future"
# 3D Tracking sessions, kept between runs as v1 did (v1 kept them 24 hours in Redis).
SESSION_ACTION_ID = "wellsfargo_session"
# A kept session older than this is not used. The template's state manager can't give it a TTL, so the entry
# itself stays until the next login for the same account overwrites it.
SESSION_MAX_AGE_SECONDS = 24 * 3600

# After "Too many requests" or a refused login, no run calls 3D Tracking for this long, as in v1. At 3-minute runs
# this also keeps a wrong password from locking the account.
PAUSE_SECONDS = 15 * 60
# A saved pause ending further ahead than this is damaged, and ignored, so it can't pause the connection for good.
PAUSE_CLOCK_TOLERANCE_SECONDS = 60

# The request asks from the previous request's time less this, so a position that reaches 3D Tracking late is still
# read (the API filters by GPS time). Positions reached the server up to 305 s after their GPS time in the API
# probe (plan.md section 0); the unit cursors make the overlap free.
REQUEST_OVERLAP_SECONDS = 30 * 60
# A position dated further ahead than this (a unit's clock running fast) is skipped and counted, and sets no
# cursor: it would otherwise hold that unit back until its time came.
FUTURE_TOLERANCE_SECONDS = 5 * 60
# How far past now a saved cursor may be and still be used (capped at now): only one further out is damaged.
CURSOR_CLOCK_TOLERANCE_SECONDS = 3600
SECONDS_PER_DAY = 24 * 3600

# Retries within a run, for failures that may pass: 3D Tracking unreachable, or a server error. Never for "Too
# many requests", which pauses the connection instead.
RETRY_ATTEMPTS = 3
RETRY_WAIT = dict(wait_initial=1.0, wait_max=10.0)
RETRY_BUDGET_SECONDS = RETRY_ATTEMPTS * (client.DEFAULT_TIMEOUT.read + client.DEFAULT_TIMEOUT.connect) + 30

OBSERVATIONS_BATCH_SIZE = 200

# The activity log (the portal's Logs tab) gets at most two warnings a run (plan.md section 0, "Logging budget"):
# one for data that couldn't be read, one for units reporting times in the future. Each at most once a day.
REPORT_EVERY_SECONDS = 24 * 3600
REPORT_TIMEOUT_SECONDS = 20
REPORT_STATE_TIMEOUT_SECONDS = 5

# No batch is sent to Gundi later than this before the runner's limit (MAX_ACTION_EXECUTION_TIME): room for the
# Gundi retry loop (its timeout plus its longest wait; see app/services/gundi.py), the end-of-run report, and the
# cursor saves. The runner's clock starts before the handler does (the activity logger first publishes the run's
# start, which may take up to its 20 s timeout), so that much more is kept in hand. As Gestfrota.
ACTION_START_ALLOWANCE_SECONDS = 20
STOP_SENDING_BEFORE_LIMIT_SECONDS = (int(GUNDI_API_RETRY["timeout"] + GUNDI_API_RETRY["wait_max"])
                                     + REPORT_TIMEOUT_SECONDS + ACTION_START_ALLOWANCE_SECONDS + 30)
# No 3D Tracking call is started later than this before the runner's limit. A call in flight then ends within one
# retry budget, so well before the limit.
STOP_CALLING_BEFORE_LIMIT_SECONDS = STOP_SENDING_BEFORE_LIMIT_SECONDS + 30
# The lock outlives the runner's limit, after which the runner cancels the run, so a live run's lock never expires
# and a run never releases a lock a later run has taken.
RUN_LOCK_TTL_MARGIN_SECONDS = 60
# Time left for releasing the lock: the Redis retries of the delete wait about 30 s in all.
RUN_LOCK_RELEASE_SECONDS = 45

# Gundi statuses that reject the observations sent rather than the integration. A rejected request is split in
# halves and sent again, so only the observations Gundi refuses are rejected. One refused on its own is skipped and
# counted, and moves its unit's cursor: each unit sends one position a run, its latest, so the unit's next position
# replaces it, and there is nothing to hold (plan.md section 0). Any other Gundi failure ends the run.
GUNDI_REJECTED_DATA_STATUSES = frozenset({400, 413, 422})
GUNDI_SPLIT_REQUESTS_PER_RUN = 50

# Why a position is not sent, as counted in the run's result.
ZERO_POSITION, OUT_OF_RANGE, AT_OR_BEFORE_CURSOR, IN_THE_FUTURE = (
    "zero_position", "out_of_range", "at_or_before_cursor", "in_the_future")


def _clock() -> float:
    return time.monotonic()


def _now() -> float:
    return time.time()


@functools.lru_cache(maxsize=None)
def _warn_short_limit(limit: float, kept: float):
    """Logged once per process for each limit, not on every run: the limit only changes per deployment."""
    logger.warning("MAX_ACTION_EXECUTION_TIME (%s s) is short for a pull, which keeps %s s in hand for slow "
                   "calls; keeping %.0f s instead.", limit, STOP_CALLING_BEFORE_LIMIT_SECONDS, kept)


def _deadlines(started_at: float) -> Tuple[float, float]:
    """When a run stops starting 3D Tracking calls, and when it stops sending to Gundi. As Gestfrota's."""
    limit = settings.MAX_ACTION_EXECUTION_TIME
    scale = min(1.0, limit / 2 / STOP_CALLING_BEFORE_LIMIT_SECONDS)
    if scale < 1:
        _warn_short_limit(limit, STOP_CALLING_BEFORE_LIMIT_SECONDS * scale)
    return (started_at + limit - STOP_CALLING_BEFORE_LIMIT_SECONDS * scale,
            started_at + limit - STOP_SENDING_BEFORE_LIMIT_SECONDS * scale)


# Settings

class Credentials(NamedTuple):
    endpoint: str
    username: str
    password: pydantic.SecretStr  # unwrapped only for the login call, so a repr or traceback shows it masked


def _endpoint(endpoint: Optional[str]) -> str:
    """The 3D Tracking API root, from the Connection URL in the Authentication settings, checked before any request.

    Not the connection's base URL: the portal shows no field for it for this type.
    """
    endpoint = (endpoint or "").strip() or DEFAULT_ENDPOINT
    check = "check the Connection URL in the connection's Authentication settings."
    if "@" in endpoint:
        # A user name or password (user:pass@host): the credentials go in the Username and Password fields.
        # Checked on the whole text, first: urlparse misses them when the password holds "#", "/" or "?", and an
        # API root has no other use for "@" (as iTrackLive). The message doesn't repeat them.
        raise IntegrationConfigurationError(
            "The Wells Fargo API URL must not contain a user name or password: set those in the Username and "
            f"Password fields, and {check}")
    parsed = urlparse(endpoint)
    # The login sends the password, and every request the session, so plain http is refused.
    if parsed.scheme.lower() != "https" or not parsed.netloc:
        raise IntegrationConfigurationError(
            f"The Wells Fargo API URL must be a full URL starting with https:// (for example {DEFAULT_ENDPOINT}): "
            f"{check}")
    if parsed.query or parsed.fragment:
        # Request paths are appended to it, so they would land after the query string.
        raise IntegrationConfigurationError(
            f"The Wells Fargo API URL must be the API root, without a ?query or #fragment: {check}")
    try:
        port_ok = parsed.port is None or parsed.port > 0  # parsed.port raises on a port that isn't a number
        httpx.URL(endpoint)
    except (ValueError, httpx.InvalidURL):
        port_ok = False
    if not port_ok or not parsed.hostname or any(char.isspace() for char in parsed.hostname):
        # Otherwise httpx refuses it at the first request, as an error no connection test would explain.
        raise IntegrationConfigurationError(f"The Wells Fargo API URL has an invalid host or port: {check}")
    return endpoint


def _get_credentials(integration: Integration, auth_config: Optional[AuthenticateConfig] = None) -> Credentials:
    """The API root, username and password for an integration, from its Authentication settings."""
    if auth_config is None:
        stored = find_config_for_action(configurations=integration.configurations, action_id="auth")
        if not stored:
            raise IntegrationConfigurationError(
                "The connection has no Wells Fargo credentials: set the username and password in its "
                "Authentication settings.")
        try:
            auth_config = AuthenticateConfig.parse_obj(stored.data)
        except pydantic.ValidationError as e:
            # Name the fields only: the error text can echo the values, the password included.
            fields = sorted({".".join(str(part) for part in error["loc"]) for error in e.errors()})
            raise IntegrationConfigurationError(
                f"The connection's Authentication settings are invalid ({', '.join(fields)}): "
                "correct them in its Authentication settings.") from None
    return Credentials(endpoint=_endpoint(auth_config.endpoint), username=auth_config.username,
                       password=auth_config.password)


# Errors

class _SessionRefused(WellsFargoError):
    """3D Tracking refused a session it had just given: logging in again won't help this run."""

    def __init__(self, error: WellsFargoSessionExpired):
        self.error_code = error.error_code
        self.message = error.message
        super().__init__("Wells Fargo (3D Tracking) refused the session it had just given"
                         f"{client._detail(error.error_code, error.message)}")


# Pub/Sub redelivers a run that fails with a retryable error (retry_policies.py); a bad response is final only with
# a 4xx status. A deterministic API answer is given 400, so it isn't repeated (with a login each time) 5 times a
# tick; the next tick tries again anyway (plan.md section 0, "Pub/Sub redelivery").
FINAL_STATUS = 400


def _as_integration_error(error: WellsFargoError) -> IntegrationError:
    """The template's error type for a client error, so the portal shows the right category and Pub/Sub retries
    only what may pass."""
    if isinstance(error, WellsFargoConnectionError):
        if error.invalid_url:
            return IntegrationConfigurationError(
                "The Wells Fargo API URL can't be used: check the Connection URL in the connection's "
                "Authentication settings.")
        return IntegrationConnectionError(str(error))
    if isinstance(error, WellsFargoRateLimited):
        return IntegrationRateLimitError(str(error), status_code=error.status_code)
    if isinstance(error, WellsFargoAuthError):
        return IntegrationAuthError(str(error))
    if isinstance(error, WellsFargoRequestRejected):
        return IntegrationBadResponseError(str(error), status_code=error.status_code)
    if isinstance(error, (WellsFargoApiError, _SessionRefused)):
        return IntegrationBadResponseError(str(error), status_code=FINAL_STATUS)
    if isinstance(error, WellsFargoBadResponse):
        # No status: retried, as an answer that isn't 3D Tracking's (a maintenance page, say) may pass.
        return IntegrationBadResponseError(str(error))
    return IntegrationError(str(error))


def _is_retryable(error: Exception) -> bool:
    if isinstance(error, WellsFargoConnectionError):
        return not error.invalid_url  # a bad URL would fail the same way every time
    return isinstance(error, WellsFargoRequestRejected) and error.status_code >= 500


async def _with_retries(func, *args, **kwargs):
    async for attempt in stamina.retry_context(on=_is_retryable, attempts=RETRY_ATTEMPTS,
                                               timeout=RETRY_BUDGET_SECONDS, **RETRY_WAIT):
        with attempt:
            return await func(*args, **kwargs)


# Authentication

def _without_observations(error: Exception) -> Exception:
    """A failed send's error without the request. The runner puts a failed request's body (the observations) and the
    error text in the portal's Logs tab. Gundi's answer may quote the observations, so it is kept to its status; a
    timeout or connection error keeps its type and message, which name no data. Either way the retry verdict is
    unchanged."""
    if isinstance(error, GundiAPIError):
        return GundiAPIError(status_code=error.status_code)
    if isinstance(error, httpx.HTTPStatusError):
        return GundiAPIError(status_code=error.response.status_code)
    try:
        return type(error)(str(error))
    except Exception:
        return httpx.TransportError(str(error))


async def _check_draft_connection_url(endpoint: str):
    """Apply the runner's outbound URL policy for drafts to the Connection URL.

    On a draft (ephemeral) run the runner checks only the draft's base_url, but Wells Fargo uses the Connection URL
    in the submitted Authentication settings, which is just as request-controlled, and sends the password to it.
    Saved integrations are left alone, as the runner leaves their base_url. Raises ValueError, with text that names
    only the host and resolved address, when refused.
    """
    if not (ephemeral_run.get() and settings.EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES):
        return
    await validate_outbound_url(endpoint, allowlist=settings.EPHEMERAL_BASE_URL_ALLOWLIST, what="Connection URL")


@action_title("Authentication")
async def action_auth(integration: Integration, action_config: AuthenticateConfig):
    """Check the Wells Fargo credentials by logging in, for the portal's connection test.

    Ignores a pause, so someone fixing a wrong password can test it; writes nothing.
    """
    try:
        credentials = _get_credentials(integration, auth_config=action_config)
    except IntegrationConfigurationError as e:
        return {"valid_credentials": False, "error": e.message}
    try:
        await _check_draft_connection_url(credentials.endpoint)
    except ValueError as e:
        return {"valid_credentials": False, "error": str(e)}
    try:
        await client.login(credentials.endpoint, credentials.username, credentials.password.get_secret_value())
    except WellsFargoAuthError as e:
        return {"valid_credentials": False, "error": str(e)}
    except WellsFargoConnectionError as e:
        if e.invalid_url:
            return {"valid_credentials": False, "error": _as_integration_error(e).message}
        raise _as_integration_error(e) from e
    except WellsFargoError as e:
        # 3D Tracking could not say either way (rate limited, a server error, an unreadable answer): report the
        # failure rather than call the credentials invalid.
        raise _as_integration_error(e) from e
    return {"valid_credentials": True}


# Saved state, read defensively: older or damaged state may hold anything (plan.md section 0)

def _is_time(value) -> bool:
    """Whether a saved value is an epoch time (a number, not a bool)."""
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


async def _saved_state(integration_id: str, action_id: str, source_id: str) -> dict:
    """A saved state; {} if what's saved isn't an object."""
    value = await state_manager.get_state(integration_id, action_id, source_id=source_id)
    return value if isinstance(value, dict) else {}


async def _save(integration_id: str, action_id: str, state: dict, source_id: str, what: str) -> bool:
    """Save state; a failure is logged, not raised: a cursor not saved only means positions are read again."""
    try:
        await state_manager.set_state(integration_id, action_id, state, source_id=source_id)
    except Exception:
        logger.exception("Could not save %s (integration %s)", what, integration_id)
        return False
    return True


def _unit_cursors(saved: dict, now: float) -> Dict[str, int]:
    """The saved unit cursors that can be used: a time up to now (with tolerance).

    Capped at the latest time a position is accepted for (FUTURE_TOLERANCE_SECONDS ahead), not at now: a position a
    few minutes ahead is sent, and its cursor, capped at now, would let the same position be sent again next run.
    """
    now_ms = int(now * 1000)
    limit = now_ms + CURSOR_CLOCK_TOLERANCE_SECONDS * 1000
    cap = now_ms + FUTURE_TOLERANCE_SECONDS * 1000
    return {uid: min(int(cursor), cap) for uid, cursor in saved.items()
            if isinstance(uid, str) and _is_time(cursor) and cursor <= limit}


def _paused_until(saved: dict, now: float) -> Optional[float]:
    """When the saved pause ends, if it hasn't; None if there's none, or it's damaged (too far ahead)."""
    until = saved.get("until")
    if not _is_time(until) or until <= now or until > now + PAUSE_SECONDS + PAUSE_CLOCK_TOLERANCE_SECONDS:
        return None
    return until


def _since(saved: dict, now: float, lookback_days: int) -> datetime:
    """The time to ask from: the previous request's time less the overlap, or the lookback on the first run.

    Never further back than the lookback, and never in the future.
    """
    oldest = now - lookback_days * SECONDS_PER_DAY
    requested_at = saved.get("requested_at")
    if _is_time(requested_at) and requested_at <= now + CURSOR_CLOCK_TOLERANCE_SECONDS:
        since = min(max(requested_at - REQUEST_OVERLAP_SECONDS, oldest), now)
    else:
        since = oldest
    return datetime.fromtimestamp(int(since), tz=timezone.utc)


def _iso(epoch_s: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch_s))


# Pull observations

class _Paused(Exception):
    """3D Tracking asked the connection to stop for a while: the pause is saved, and the run ends in `error`."""

    def __init__(self, error: IntegrationError):
        self.error = error


class _Session:
    """The 3D Tracking session: kept between runs, renewed once a run when refused."""

    def __init__(self, integration_id: str, credentials: Credentials, http: Optional[httpx.AsyncClient] = None):
        self.integration_id = integration_id
        self.credentials = credentials
        self.http = http
        # The key changes with the account or API root, so a session is never used for another account. The
        # password stays out of it: the key is a Redis key name, readable to anyone who can list keys.
        identity = "|".join([credentials.endpoint, credentials.username])
        self.cache_key = hashlib.sha256(identity.encode()).hexdigest()[:32]
        self.session: Optional[Session] = None
        self.logged_in = False  # whether this run's session came from a login this run

    async def get(self) -> Session:
        if self.session is None:
            cached = await _saved_state(self.integration_id, SESSION_ACTION_ID, self.cache_key)
            issued_at = cached.get("issued_at")
            user_id_guid, session_id = cached.get("user_id_guid"), cached.get("session_id")
            fresh = _is_time(issued_at) and 0 <= _now() - issued_at < SESSION_MAX_AGE_SECONDS
            if fresh and all(isinstance(value, str) and value.strip() for value in (user_id_guid, session_id)):
                self.session = Session(user_id_guid.strip(), session_id.strip())
            else:
                await self.login()
        return self.session

    async def login(self):
        self.session = await _with_retries(client.login, self.credentials.endpoint, self.credentials.username,
                                           self.credentials.password.get_secret_value(), http=self.http)
        self.logged_in = True
        await _save(self.integration_id, SESSION_ACTION_ID,
                    {"user_id_guid": self.session.user_id_guid, "session_id": self.session.session_id,
                     "issued_at": _now()},
                    self.cache_key, "the 3D Tracking session for later runs")

    async def latest_positions(self, since: datetime, deadline: float) -> UnitList:
        """The latest positions; on "UserSessionExpired" with a kept session, log in again once and repeat."""
        session = await self.get()
        try:
            return await _with_retries(client.get_latest_positions, self.credentials.endpoint, session, since,
                                       http=self.http)
        except WellsFargoSessionExpired as e:
            if self.logged_in:
                raise _SessionRefused(e) from None
        logger.info("The kept 3D Tracking session has expired; logging in again (integration %s)",
                    self.integration_id)
        await self.login()
        if _clock() >= deadline:
            raise IntegrationError("Ran out of time after logging in again; the next run reads the positions.")
        try:
            return await _with_retries(client.get_latest_positions, self.credentials.endpoint, self.session, since,
                                       http=self.http)
        except WellsFargoSessionExpired as e:
            raise _SessionRefused(e) from None


def _drop_reason(unit: Unit, cursor: Optional[int], now_ms: int) -> Optional[str]:
    if cursor is not None and unit.timestamp_ms <= cursor:
        return AT_OR_BEFORE_CURSOR
    if unit.timestamp_ms > now_ms + FUTURE_TOLERANCE_SECONDS * 1000:
        return IN_THE_FUTURE
    if unit.latitude == 0 and unit.longitude == 0:
        return ZERO_POSITION
    if not (-90.0 <= unit.latitude <= 90.0 and -180.0 <= unit.longitude <= 180.0):
        return OUT_OF_RANGE
    return None


def _observation(unit: Unit, subject_type: str) -> dict:
    """A unit's position as a Gundi observation, laid out as v1 sent it, with the subject type v1 got from its
    device-group settings (plan.md section 0, "Subject type")."""
    return {
        "source": unit.uid,
        "source_name": unit.name or unit.uid,
        "subject_type": subject_type,
        "type": "tracking-device",
        "recorded_at": unit.recorded_at.isoformat(),
        "location": {"lat": unit.latitude, "lon": unit.longitude},
        "additional": dict(unit.additional),
    }


class _SendTimeUp(Exception):
    """Send-by came before a request to Gundi: the rest is read and sent next run."""


class _ObservationsPuller:
    def __init__(self, integration_id: str, config: PullObservationsConfig, send_by: float):
        self.integration_id = integration_id
        self.config = config
        self.send_by = send_by
        self.sent = 0
        self.rejected = 0
        self.split_requests_left = GUNDI_SPLIT_REQUESTS_PER_RUN
        self.refusal: Optional[Exception] = None  # Gundi's last refusal of a single observation
        self.dropped = {ZERO_POSITION: 0, OUT_OF_RANGE: 0, AT_OR_BEFORE_CURSOR: 0, IN_THE_FUTURE: 0}
        self.future_units: List[str] = []

    async def _post(self, chunk: List[Tuple[Unit, dict]], accepted: List[Unit], refused: List[Unit]) -> None:
        """Post observations, adding each to `accepted`, or to `refused` when Gundi refuses it on its own.

        A request Gundi rejects for its data is split in halves, so only the observations it refuses are skipped.
        """
        if _clock() >= self.send_by:
            raise _SendTimeUp()
        try:
            await send_observations_to_gundi(observations=[observation for _, observation in chunk],
                                             integration_id=self.integration_id)
        except Exception as e:
            status_code = source_status_code(e)
            if status_code not in GUNDI_REJECTED_DATA_STATUSES:
                raise
            if len(chunk) == 1:
                refused.append(chunk[0][0])
                self.refusal = e
                return
            if self.split_requests_left < 2:
                raise
        else:
            self.sent += len(chunk)
            accepted.extend(unit for unit, _ in chunk)
            return
        # Split outside the except block, so an error in a half never carries Gundi's refusal (and its text, which
        # may quote the observations) as its context.
        self.split_requests_left -= 2
        half = len(chunk) // 2
        await self._post(chunk[:half], accepted, refused)
        await self._post(chunk[half:], accepted, refused)

    async def send(self, units: List[Unit], cursors: Dict[str, int]) -> bool:
        """Send the positions in batches, moving each unit's cursor once Gundi has answered its position; False if
        send-by came first. Cursors are saved after each batch, and when a send fails partway.

        A position Gundi refuses on its own is skipped (its cursor moves) only when Gundi accepted others of the
        same batch, or it was the batch's only one: then the refusal is about that position's data. When Gundi
        refuses every position of a batch, the fault is likely Gundi's (its configuration, say), so nothing is
        skipped: the refused positions' cursors stay, and the run ends with Gundi's error.
        """
        observations = [(unit, _observation(unit, self.config.subject_type)) for unit in units]
        complete = True
        try:
            for start in range(0, len(observations), OBSERVATIONS_BATCH_SIZE):
                batch = observations[start:start + OBSERVATIONS_BATCH_SIZE]
                accepted: List[Unit] = []
                refused: List[Unit] = []
                try:
                    await self._post(batch, accepted, refused)
                    if refused and not accepted and len(batch) > 1:
                        raise self.refusal
                finally:
                    answered = list(accepted)
                    if refused and (accepted or len(batch) == 1):
                        self.rejected += len(refused)
                        logger.warning("Gundi refused the positions of units %s; skipped (HTTP %s; integration %s)",
                                       ", ".join(unit.uid for unit in refused), source_status_code(self.refusal),
                                       self.integration_id)
                        answered += refused
                    if answered:
                        for unit in answered:
                            cursors[unit.uid] = max(cursors.get(unit.uid, unit.timestamp_ms), unit.timestamp_ms)
                        await _save(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, cursors, UNITS_SOURCE_ID,
                                    "the unit cursors")
        except _SendTimeUp:
            complete = False
        except (GundiAPIError, httpx.HTTPError) as e:
            raise _without_observations(e) from None
        return complete

    def new_units(self, units: List[Unit], cursors: Dict[str, int], now: float) -> List[Unit]:
        now_ms = int(now * 1000)
        new: Dict[str, Unit] = {}
        for unit in units:
            reason = _drop_reason(unit, cursors.get(unit.uid), now_ms)
            if reason == IN_THE_FUTURE:
                self.future_units.append(unit.uid)
            if reason:
                self.dropped[reason] += 1
                continue
            # The API gives one entry per unit; should a Uid repeat, its newest position is kept.
            if unit.uid not in new or unit.timestamp_ms > new[unit.uid].timestamp_ms:
                if unit.uid in new:
                    self.dropped[AT_OR_BEFORE_CURSOR] += 1
                new[unit.uid] = unit
            else:
                self.dropped[AT_OR_BEFORE_CURSOR] += 1
        return sorted(new.values(), key=lambda unit: unit.timestamp_ms)

    # Reporting: at most two warnings a run, each at most once a day

    async def _due(self, source_id: str) -> bool:
        """Whether a report is due, marking it reported for REPORT_EVERY_SECONDS. Reported if Redis fails."""
        try:
            return await asyncio.wait_for(state_manager.set_if_absent(
                self.integration_id, PULL_OBSERVATIONS_ACTION_ID, ttl_seconds=REPORT_EVERY_SECONDS,
                source_id=source_id), REPORT_STATE_TIMEOUT_SECONDS)
        except Exception:
            logger.exception("Could not check when this was last reported (integration %s); reporting it.",
                             self.integration_id)
            return True

    async def _warn(self, title: str, **data):
        logger.warning("%s (integration %s)", title, self.integration_id)
        try:
            await log_action_activity(integration_id=self.integration_id, action_id=PULL_OBSERVATIONS_ACTION_ID,
                                      title=title, level=LogLevel.WARNING, data=data or None)
        except Exception:
            # The warning is in the log above; failing to publish it must not fail the run.
            logger.exception("Could not publish a warning to the activity log (integration %s)", self.integration_id)

    async def report(self, units: UnitList):
        positions = units.unreadable + units.no_uid
        if (positions or units.readings_skipped) and await self._due(UNREADABLE_REPORT_SOURCE_ID):
            await self._warn(
                f"Wells Fargo sent {_plural(positions, 'position')} and "
                f"{_plural(units.readings_skipped, 'sensor reading')} v2 couldn't read; they were skipped, and the "
                "rest was sent",
                unreadable_positions=units.unreadable, positions_without_uid=units.no_uid,
                sensor_readings_skipped=units.readings_skipped, sample=units.sample,
                reported=f"at most once every {REPORT_EVERY_SECONDS // 3600} h")
        if self.future_units and await self._due(FUTURE_REPORT_SOURCE_ID):
            await self._warn(
                f"{_plural(len(self.future_units), 'unit')} report times in the future; their positions are skipped "
                "until their clocks are fixed",
                units=sorted(set(self.future_units)),
                action="Check these units' clocks with Wells Fargo Tracking.",
                reported=f"at most once every {REPORT_EVERY_SECONDS // 3600} h")


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}{'s' * (count != 1)}"


async def _pause(integration_id: str, error: WellsFargoError) -> _Paused:
    """Save a pause, before the run raises, so Pub/Sub's redeliveries of this run find it and end quietly."""
    until = _now() + PAUSE_SECONDS
    await _save(integration_id, PULL_OBSERVATIONS_ACTION_ID, {"until": until, "reason": str(error)},
                PAUSE_SOURCE_ID, "the pause")
    mapped = _as_integration_error(error)
    message = f"{mapped.message} No run calls Wells Fargo until {_iso(until)} ({PAUSE_SECONDS // 60} min)."
    return _Paused(type(mapped)(message, status_code=mapped.status_code))


async def _pull_observations(integration_id: str, credentials: Credentials, config: PullObservationsConfig,
                             deadline: float, send_by: float) -> dict:
    pause = await _saved_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, PAUSE_SOURCE_ID)
    now = _now()
    paused_until = _paused_until(pause, now)
    if paused_until is not None:
        # The run that hit the problem logged it; a scheduled run, a redelivery or "Run now" ends quietly.
        logger.info("Integration %s is paused until %s; skipping this run.", integration_id, _iso(paused_until))
        return {"skipped": f"Paused until {_iso(paused_until)}: {pause.get('reason') or 'see the earlier error'}",
                "paused_until": _iso(paused_until)}

    puller = _ObservationsPuller(integration_id, config, send_by)
    request = await _saved_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, REQUEST_SOURCE_ID)
    since = _since(request, now, config.initial_lookback_days)
    # A stale pooled connection fails as WellsFargoConnectionError, which is retried on a fresh one.
    async with httpx.AsyncClient(timeout=client.DEFAULT_TIMEOUT) as http:
        session = _Session(integration_id, credentials, http)
        requested_at = _now()
        try:
            units = await session.latest_positions(since, deadline)
        except (WellsFargoAuthError, WellsFargoRateLimited) as e:
            raise (await _pause(integration_id, e)).error from e
        except WellsFargoError as e:
            raise _as_integration_error(e) from e

    if pause:
        # A run got through, so the pause is over: clear it, so it isn't read again.
        try:
            await state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=PAUSE_SOURCE_ID)
        except Exception:
            logger.exception("Could not clear the ended pause (integration %s)", integration_id)

    saved_cursors = await _saved_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, UNITS_SOURCE_ID)
    cursors = _unit_cursors(saved_cursors, _now())
    if len(cursors) < len(saved_cursors):
        logger.warning("Ignored %s saved unit cursors that aren't times up to now (integration %s)",
                       len(saved_cursors) - len(cursors), integration_id)
    new = puller.new_units(list(units), cursors, _now())
    complete = False
    try:
        complete = await puller.send(new, cursors)
    finally:
        try:
            await asyncio.wait_for(puller.report(units), REPORT_TIMEOUT_SECONDS)
        except Exception:
            # The report is about the run; it must not fail it, or hide the error that ended it.
            logger.exception("Could not report the skipped positions (integration %s)", integration_id)
    if complete:
        # Every position was answered: the next run asks from this request's time, less the overlap.
        await _save(integration_id, PULL_OBSERVATIONS_ACTION_ID, {"requested_at": requested_at}, REQUEST_SOURCE_ID,
                    "the request cursor")
    return {
        "units": len(units),
        "observations_sent": puller.sent,
        "observations_rejected": puller.rejected,
        "dropped": dict(puller.dropped),
        "unreadable_positions": units.unreadable,
        "positions_without_uid": units.no_uid,
        "sensor_readings_skipped": units.readings_skipped,
        "positions_left_for_next_run": 0 if complete else len(new) - puller.sent - puller.rejected,
        "requested_from": since.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


@action_title("Pull Observations")
@crontab_schedule("*/3 * * * *")
@activity_logger()
async def action_pull_observations(integration: Integration, action_config: PullObservationsConfig):
    """Pull the latest position of every vehicle on the Wells Fargo Tracking account into Gundi."""
    credentials = _get_credentials(integration)
    integration_id = str(integration.id)
    locked_at = _clock()
    # Not run on the ephemeral path: only the Authentication action is (its config model is executable), and the
    # pull's sends would be refused there anyway.
    if not await state_manager.set_if_absent(
            integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=RUN_LOCK_SOURCE_ID,
            ttl_seconds=settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS):
        logger.info("A previous pull for integration %s is still running; skipping this run.", integration_id)
        return {"skipped": "A previous pull for this integration is still running."}
    try:
        deadline, send_by = _deadlines(locked_at)
        return await _pull_observations(integration_id, credentials, action_config, deadline, send_by)
    finally:
        try:
            # Only release the lock while it can't expire before the delete is done; past that, a later run may
            # hold it, and deleting it would let a third run overlap that one.
            release_by = settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS - RUN_LOCK_RELEASE_SECONDS
            if _clock() - locked_at < release_by:
                await state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                 source_id=RUN_LOCK_SOURCE_ID)
        except Exception:
            logger.exception("Could not release the pull lock for integration %s; it expires on its own.",
                             integration_id)
