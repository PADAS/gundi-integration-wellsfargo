from pydantic import Field, SecretStr, validator

from app.services.utils import GlobalUISchemaOptions
from .core import AuthActionConfiguration, ExecutableActionMixin, PullActionConfiguration

# How far back the first run reads, as in Gundi v1 (its `initial_data_window_days`).
DEFAULT_LOOKBACK_DAYS = 7

# The 3D Tracking API, which Wells Fargo Tracking's accounts run on. The portal shows no base URL for this type
# (gundi-portal's TYPES_WITH_REQUIRED_BASE_URL), so the address is set here, with the credentials.
DEFAULT_ENDPOINT = "https://api.3dtracking.net/api/v1.0/"


class AuthenticateConfig(AuthActionConfiguration, ExecutableActionMixin):
    endpoint: str = Field(
        DEFAULT_ENDPOINT,
        title="Connection URL",
        description=(
            f"The 3D Tracking API address Wells Fargo Tracking uses. Leave it as {DEFAULT_ENDPOINT} unless Wells "
            "Fargo gave the account another one."
        ),
        # Masked in activity events (the template's redaction reads writeOnly; the portal form is unchanged): a
        # user name or password typed into the address would otherwise go out in clear with every failure event.
        writeOnly=True,
    )
    username: str = Field(
        ...,
        title="Username",
        description="The username of the Wells Fargo Tracking account the vehicles are registered to.",
    )
    password: SecretStr = Field(
        ...,
        title="Password",
        description="The password of the Wells Fargo Tracking account.",
        format="password",
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["endpoint", "username", "password"],
    )

    @validator("endpoint", pre=True, always=True)
    def blank_endpoint_is_the_default(cls, value):
        # The portal saves a cleared field as "", and settings saved before the field existed have none. Whether
        # the address can be used is checked when it is, so the connection test can say what's wrong with it.
        if value is None or (isinstance(value, str) and not value.strip()):
            return DEFAULT_ENDPOINT
        return value.strip() if isinstance(value, str) else value

    @validator("username")
    def username_is_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("the username must not be blank")
        # A username pasted with a space or a newline at either end would be refused as wrong credentials, and a
        # refused login pauses the connection for 15 minutes.
        return value.strip()

    @validator("password")
    def password_is_not_blank(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value():
            raise ValueError("the password must not be blank")
        return value


# v1 got a subject type from Gundi v1's device-group settings, filled in by routing; v2 routing doesn't, so without
# one EarthRanger makes new subjects rangers. Wells Fargo tracks vehicles. (As CarTrack, iTrackLive and Gestfrota.)
DEFAULT_SUBJECT_TYPE = "truck"
SUBJECT_TYPE_MAX_LENGTH = 40  # EarthRanger's SubjectSubType.value; a longer one fails at EarthRanger, not in the form


class PullObservationsConfig(PullActionConfiguration):
    initial_lookback_days: int = Field(
        DEFAULT_LOOKBACK_DAYS,
        title="Days to look back on the first run",
        ge=1,
        le=7,
        description=(
            "On the first run, bring in each vehicle's latest position if it is no older than this many days. "
            "Wells Fargo Tracking gives each vehicle's latest position only, not its full track."
        ),
    )

    subject_type: str = Field(
        DEFAULT_SUBJECT_TYPE,
        title="Subject type",
        max_length=SUBJECT_TYPE_MAX_LENGTH,
        description=(
            "The EarthRanger subject type given to vehicles seen for the first time, for example car or truck. "
            "Defaults to truck. Vehicles already in EarthRanger keep their type."
        ),
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["run_on_schedule", "initial_lookback_days", "subject_type"],
    )

    @validator("subject_type", pre=True, always=True)
    def blank_subject_type_is_the_default(cls, value):
        # The portal saves a cleared field as "", and Gundi drops an empty subject type, which would leave
        # new subjects as EarthRanger's default (rangers) again.
        if value is None or (isinstance(value, str) and not value.strip()):
            return DEFAULT_SUBJECT_TYPE
        # EarthRanger's subtype values are lowercase slugs, and it creates a missing one on demand from the exact
        # value, so "Truck" would make new vehicles a separate, unconfigured subtype rather than trucks.
        return value.strip().lower() if isinstance(value, str) else value
