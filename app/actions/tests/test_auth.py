"""Tests for the Wells Fargo settings models and the Authentication action."""
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pydantic
import pytest
import respx
import stamina

from app import settings
from app.actions import handlers
from app.actions.configurations import (
    DEFAULT_ENDPOINT,
    DEFAULT_SUBJECT_TYPE,
    AuthenticateConfig,
    PullObservationsConfig,
)
from app.services.activity_logger import ephemeral_run
from app.services.errors import (
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationRateLimitError,
)

ENDPOINT = "https://api.3dtracking.example.test/api/v1.0/"
LOGIN_URL = f"{ENDPOINT}Authentication/UserAuthenticate"
AUTH = {"endpoint": ENDPOINT, "username": "fleet1", "password": "s3cret"}
OK = {"Result": "ok", "ErrorCode": None, "Message": None}


@pytest.fixture(autouse=True)
def no_retry_waits():
    stamina.set_testing(True, attempts=3)
    yield
    stamina.set_testing(False)


def auth(endpoint):
    """The Authentication settings with another Connection URL."""
    return {**AUTH, "endpoint": endpoint}


def make_integration(auth_data=AUTH, base_url=""):
    # The portal shows no base URL for this type, so connections have none (see DEFAULT_ENDPOINT).
    configurations = []
    if auth_data is not None:
        configurations.append(SimpleNamespace(action=SimpleNamespace(value="auth"), data=auth_data))
    return SimpleNamespace(id=uuid.uuid4(), base_url=base_url, configurations=configurations)


# Settings models

def test_password_is_a_masked_secret():
    config = AuthenticateConfig.parse_obj(AUTH)
    assert isinstance(config.password, pydantic.SecretStr)
    assert "s3cret" not in repr(config) and "s3cret" not in str(config.dict())
    assert AuthenticateConfig.schema()["properties"]["password"]["format"] == "password"


@pytest.mark.parametrize("data", [
    {"username": "  ", "password": "s3cret"},
    {"username": "fleet1", "password": ""},
    {"username": "fleet1"},
])
def test_blank_or_missing_credentials_are_invalid(data):
    with pytest.raises(pydantic.ValidationError):
        AuthenticateConfig.parse_obj(data)


def test_the_username_is_trimmed():
    assert AuthenticateConfig.parse_obj({**AUTH, "username": " fleet1\n"}).username == "fleet1"


def test_pull_config_defaults_to_7_days_like_v1():
    assert PullObservationsConfig().initial_lookback_days == 7


@pytest.mark.parametrize("days", [0, 8])
def test_pull_config_lookback_is_bounded(days):
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(initial_lookback_days=days)


def test_pull_settings_are_in_order():
    assert PullObservationsConfig.ui_schema()["ui:order"] == ["run_on_schedule", "initial_lookback_days",
                                                              "subject_type"]


# Subject type

def test_the_subject_type_defaults_to_truck():
    assert PullObservationsConfig().subject_type == DEFAULT_SUBJECT_TYPE == "truck"
    assert PullObservationsConfig.schema()["properties"]["subject_type"]["title"] == "Subject type"


@pytest.mark.parametrize("value", [None, "", "   "])
def test_a_blank_subject_type_is_truck(value):
    assert PullObservationsConfig(subject_type=value).subject_type == "truck"


def test_the_subject_type_is_trimmed_and_lowercased():
    assert PullObservationsConfig(subject_type="  Car ").subject_type == "car"


def test_the_subject_type_is_at_most_40_characters():
    assert PullObservationsConfig(subject_type="x" * 40).subject_type == "x" * 40
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(subject_type="x" * 41)


# The API root

def test_the_connection_url_is_the_first_authentication_field_with_3d_trackings_address_as_default():
    schema = AuthenticateConfig.schema()
    assert schema["properties"]["endpoint"]["title"] == "Connection URL"
    assert schema["properties"]["endpoint"]["default"] == DEFAULT_ENDPOINT == "https://api.3dtracking.net/api/v1.0/"
    assert "endpoint" not in schema.get("required", [])
    assert AuthenticateConfig.ui_schema()["ui:order"][:3] == ["endpoint", "username", "password"]


@pytest.mark.parametrize("data", [
    {"username": "fleet1", "password": "s3cret"},  # saved before the field existed
    auth(None), auth(""), auth("   "),  # the portal saves a cleared field as ""
])
def test_a_blank_or_missing_connection_url_is_3d_trackings_address(data):
    assert handlers._get_credentials(make_integration(auth_data=data)).endpoint == DEFAULT_ENDPOINT


def test_the_connection_url_is_trimmed():
    assert handlers._get_credentials(make_integration(auth_data=auth(f"  {ENDPOINT}\n"))).endpoint == ENDPOINT


def test_the_connection_url_is_masked_in_failure_events():
    """The runner attaches the saved settings to every failure event; a password typed into the URL must not go out.

    Fails without writeOnly on the field."""
    from app.services.redaction import redact_config_data
    data = {**AUTH, "endpoint": "https://bob:s3cretPW@api.3dtracking.net/api/v1.0/"}
    config_data = {"configurations": [{"action": {"value": "auth"}, "data": data}]}
    redacted = redact_config_data(config_data, action_id="pull_observations",
                                  config_models={"auth": AuthenticateConfig})
    assert "s3cretPW" not in str(redacted) and "s3cret" not in str(redacted)


def test_the_connections_base_url_is_not_used():
    integration = make_integration(base_url="https://elsewhere.example.test/api/")
    assert handlers._get_credentials(integration).endpoint == ENDPOINT


def test_no_credentials_is_a_configuration_error():
    with pytest.raises(IntegrationConfigurationError, match="no Wells Fargo credentials"):
        handlers._get_credentials(make_integration(auth_data=None))


def test_invalid_saved_credentials_name_the_fields_not_the_values():
    with pytest.raises(IntegrationConfigurationError) as error:
        handlers._get_credentials(make_integration(auth_data={"username": "fleet1", "password": ""}))
    assert "password" in error.value.message


@pytest.mark.parametrize("base_url", [
    "http://api.3dtracking.example.test/api/v1.0/", "api.3dtracking.example.test/api/", "https://",
    "https://x.test/api/?a=1", "https://x.test/api/#top",
])
def test_the_connection_url_must_be_a_plain_https_api_root(base_url):
    with pytest.raises(IntegrationConfigurationError, match="check the Connection URL"):
        handlers._get_credentials(make_integration(auth_data=auth(base_url)))


@pytest.mark.parametrize("base_url", [
    "https://api.example.test:abc/api/", "https://api.example.test:99999/api/", "https://api.example.test:0/api/",
    "https://:443/api/", "https://api example.test/api/",
])
def test_the_connection_url_needs_a_valid_host_and_port(base_url):
    with pytest.raises(IntegrationConfigurationError, match="invalid host or port"):
        handlers._get_credentials(make_integration(auth_data=auth(base_url)))


@pytest.mark.parametrize("base_url", [
    "https://fleet1:s3cret@api.example.test/api/", "https://fleet1@api.example.test/api/",
    # urlparse finds no credentials when the password holds "#", "/" or "?": the "@" alone is refused.
    "https://fleet1:s3#cret@api.example.test/api/", "https://fleet1:s3/cret@api.example.test/api/",
    "https://fleet1:s3?cret@api.example.test/api/", "https://user@/api/",
])
def test_the_connection_url_must_not_carry_credentials(base_url):
    with pytest.raises(IntegrationConfigurationError, match="must not contain a user name or password") as error:
        handlers._get_credentials(make_integration(auth_data=auth(base_url)))
    assert "s3" not in error.value.message and "fleet1" not in error.value.message


@pytest.mark.parametrize("base_url", ["https://api.example.test:8443/api/", "https://10.0.0.5/api/"])
def test_a_connection_url_with_a_port_or_an_ip_is_accepted(base_url):
    assert handlers._get_credentials(make_integration(auth_data=auth(base_url))).endpoint == base_url


# The Authentication action ("Test connection")

async def check(data=AUTH):
    config = AuthenticateConfig.parse_obj(data)
    return await handlers.action_auth(integration=make_integration(auth_data=data), action_config=config)


@pytest.mark.asyncio
async def test_valid_credentials():
    with respx.mock:
        route = respx.get(LOGIN_URL).mock(return_value=httpx.Response(200, json={
            "Status": OK, "Result": {"UserIdGuid": "g", "SessionId": "s"}}))
        assert await check() == {"valid_credentials": True}
    assert dict(route.calls.last.request.url.params) == {"username": "fleet1", "password": "s3cret"}


@pytest.mark.asyncio
async def test_the_address_in_the_form_is_tested_not_the_saved_one():
    other = "https://other.example.test/api/v1.0/"
    config = AuthenticateConfig.parse_obj(auth(other))
    with respx.mock:
        route = respx.get(f"{other}Authentication/UserAuthenticate").mock(return_value=httpx.Response(200, json={
            "Status": OK, "Result": {"UserIdGuid": "g", "SessionId": "s"}}))
        result = await handlers.action_auth(integration=make_integration(auth_data=AUTH), action_config=config)
    assert result == {"valid_credentials": True} and route.called


@pytest.mark.asyncio
async def test_a_refused_login_is_invalid_credentials():
    with respx.mock:
        respx.get(LOGIN_URL).mock(return_value=httpx.Response(200, json={
            "Status": {"Result": "Error", "ErrorCode": 10, "Message": "error.InvalidUserOrPassword"}}))
        result = await check()
    assert result["valid_credentials"] is False
    assert "error.InvalidUserOrPassword" in result["error"] and "s3cret" not in result["error"]


@pytest.mark.asyncio
async def test_a_bad_connection_url_is_invalid_without_a_request():
    with respx.mock:
        route = respx.route().mock(return_value=httpx.Response(200))
        result = await check(auth("http://api.example.test/api/"))
    assert result["valid_credentials"] is False and "https://" in result["error"]
    assert not route.called


@pytest.mark.asyncio
async def test_test_connection_ignores_a_pause_and_writes_nothing(mocker):
    """Someone fixing a wrong password must be able to test it during the 15 min pause (plan.md section 0)."""
    state = mocker.patch.object(handlers, "state_manager")
    with respx.mock:
        respx.get(LOGIN_URL).mock(return_value=httpx.Response(200, json={
            "Status": OK, "Result": {"UserIdGuid": "g", "SessionId": "s"}}))
        assert await check() == {"valid_credentials": True}
    assert not state.mock_calls


@pytest.mark.asyncio
@pytest.mark.parametrize("answer, error", [
    (httpx.ConnectError("down"), IntegrationConnectionError),
    (httpx.Response(503), IntegrationBadResponseError),
    (httpx.Response(200, json={"Status": {"Result": "Error", "Message": "Too many requests"}}),
     IntegrationRateLimitError),
    (httpx.Response(200, text="<html>"), IntegrationBadResponseError),
])
async def test_a_login_that_cant_say_is_a_failure_not_invalid_credentials(answer, error):
    with respx.mock:
        route = respx.get(LOGIN_URL)
        if isinstance(answer, Exception):
            route.mock(side_effect=answer)
        else:
            route.mock(return_value=answer)
        with pytest.raises(error) as raised:
            await check()
    assert "s3cret" not in str(raised.value)


# Test Connection on a draft: the Connection URL gets the runner's outbound URL policy

LOGGED_IN = {"Status": OK, "Result": {"UserIdGuid": "g", "SessionId": "s"}}


@pytest.fixture
def draft_run():
    """Run the handler as the runner does for a draft (ephemeral) integration."""
    token = ephemeral_run.set(True)
    yield
    ephemeral_run.reset(token)


@pytest.fixture
def url_policy_on(mocker):
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES", True)
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_ALLOWLIST", [])


def resolve_to(mocker, address):
    return mocker.patch("app.services.url_policy._resolve_addresses", AsyncMock(return_value=[address]))


@pytest.mark.asyncio
async def test_draft_auth_refuses_a_connection_url_on_a_private_address(mocker, draft_run, url_policy_on):
    resolve_to(mocker, "169.254.169.254")
    with respx.mock(assert_all_called=False) as mock:
        anything = mock.route().mock(return_value=httpx.Response(200, json=LOGGED_IN))
        result = await check(auth("https://metadata.internal.example/latest/"))
    assert result["valid_credentials"] is False
    assert "Connection URL" in result["error"] and "private or reserved" in result["error"]
    assert "s3cret" not in result["error"]
    assert not anything.called  # the password was never sent


@pytest.mark.asyncio
async def test_draft_auth_refuses_a_connection_url_outside_the_allowlist(mocker, draft_run, url_policy_on):
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_ALLOWLIST", ["api.3dtracking.net"])
    resolve_to(mocker, "93.184.216.34")
    with respx.mock(assert_all_called=False) as mock:
        anything = mock.route().mock(return_value=httpx.Response(200, json=LOGGED_IN))
        result = await check(auth("https://elsewhere.example/api/v1.0/"))
    assert result["valid_credentials"] is False and "allowlist" in result["error"]
    assert not anything.called


@pytest.mark.asyncio
async def test_draft_auth_uses_a_connection_url_the_policy_allows(mocker, draft_run, url_policy_on):
    resolve_to(mocker, "93.184.216.34")
    with respx.mock:
        route = respx.get(LOGIN_URL).mock(return_value=httpx.Response(200, json=LOGGED_IN))
        result = await check()
    assert result == {"valid_credentials": True} and route.called


@pytest.mark.asyncio
async def test_draft_auth_checks_the_default_connection_url_too(mocker, draft_run, url_policy_on):
    resolver = resolve_to(mocker, "93.184.216.34")
    data = {key: value for key, value in AUTH.items() if key != "endpoint"}
    with respx.mock:
        respx.get(f"{DEFAULT_ENDPOINT}Authentication/UserAuthenticate").mock(
            return_value=httpx.Response(200, json=LOGGED_IN))
        result = await check(data)
    assert result == {"valid_credentials": True}
    assert resolver.call_args.args[0] == "api.3dtracking.net"


@pytest.mark.asyncio
@pytest.mark.parametrize("policy_on, is_draft", [(False, True), (True, False)])
async def test_connection_url_is_not_checked_when_the_runner_would_not_check_a_base_url(mocker, policy_on, is_draft):
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES", policy_on)
    resolver = resolve_to(mocker, "169.254.169.254")
    token = ephemeral_run.set(is_draft)
    try:
        with respx.mock:
            respx.get(LOGIN_URL).mock(return_value=httpx.Response(200, json=LOGGED_IN))
            result = await check()
    finally:
        ephemeral_run.reset(token)
    assert result == {"valid_credentials": True}
    assert not resolver.called


@pytest.mark.asyncio
async def test_draft_auth_uses_a_connection_url_on_the_allowlist(mocker, draft_run, url_policy_on):
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_ALLOWLIST", ["api.3dtracking.example.test"])
    resolve_to(mocker, "93.184.216.34")
    with respx.mock:
        route = respx.get(LOGIN_URL).mock(return_value=httpx.Response(200, json=LOGGED_IN))
        result = await check()
    assert result == {"valid_credentials": True} and route.called


@pytest.mark.asyncio
async def test_draft_test_connection_through_the_runner_refuses_a_private_connection_url(mocker, url_policy_on):
    """End to end through the runner's draft path, so a template change in how the draft flag reaches the action is
    caught."""
    from app.api_schemas import IntegrationState
    from app.services import action_runner
    resolve_to(mocker, "169.254.169.254")
    mocker.patch.object(action_runner, "publish_event", AsyncMock())
    draft = IntegrationState(type_value="wellsfargo", configurations=[
        {"action_value": "auth", "data": auth("https://metadata.internal.example/x/")}])
    with respx.mock(assert_all_called=False) as mock:
        anything = mock.route().mock(return_value=httpx.Response(200, json=LOGGED_IN))
        result = await action_runner.execute_action(integration_id=None, action_id="auth", integration_state=draft)
    assert result["valid_credentials"] is False and "private or reserved" in result["error"]
    assert "s3cret" not in result["error"]
    assert not anything.called


@pytest.mark.asyncio
async def test_a_redirect_from_the_login_is_not_followed():
    """A redirect could send the password on to another host: it ends the check instead."""
    with respx.mock(assert_all_called=False) as mock:
        mock.get(url__startswith=LOGIN_URL).mock(
            return_value=httpx.Response(302, headers={"Location": "https://169.254.169.254/x"}))
        elsewhere = mock.route(host="169.254.169.254").mock(return_value=httpx.Response(200, json=LOGGED_IN))
        with pytest.raises(IntegrationBadResponseError) as error:
            await check()
    assert not elsewhere.called
    assert "s3cret" not in str(error.value)
