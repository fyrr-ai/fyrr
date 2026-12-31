"""Provider config models: schemas with secret marks, value-free parsing."""

import pytest
from sample_provider import Scope, Settings

from fyrr_connectors import ConfigError, Secret, testkit
from fyrr_connectors.config import SECRET_MARK

SENTINEL = "SENTINEL-cfg-41d9"


def test_schema_marks_secrets_and_states_constraints() -> None:
    schema = Settings.json_schema()
    token = schema["properties"]["api_token"]
    assert token[SECRET_MARK] is True
    assert token["required"] == ["env"] and token["additionalProperties"] is False
    assert schema["properties"]["page_size"] == {
        "type": "integer",
        "description": "Documents per batch.",
        "minimum": 1,
        "maximum": 100,
        "default": 2,
    }
    assert schema["properties"]["mode"]["enum"] == ["fast", "careful"]
    assert schema["required"] == ["api_token"]
    assert schema["additionalProperties"] is False
    assert Scope.json_schema()["properties"]["titles"]["minItems"] == 1


def test_parse_takes_secrets_only_as_environment_references(monkeypatch) -> None:
    settings = Settings.parse({"api_token": {"env": "SAMPLE_TOKEN"}}, "settings")
    assert settings.api_token == Secret("SAMPLE_TOKEN")
    assert SENTINEL not in repr(settings)
    monkeypatch.setenv("SAMPLE_TOKEN", SENTINEL)
    assert settings.api_token.reveal() == SENTINEL
    assert SENTINEL not in repr(settings) and SENTINEL not in str(settings.api_token)
    for literal in [
        SENTINEL,
        {"env": "SAMPLE", "value": SENTINEL},
        {"value": SENTINEL},
        [SENTINEL],
    ]:
        with pytest.raises(ConfigError) as caught:
            Settings.parse({"api_token": literal}, "settings")
        assert caught.value.path == "settings.api_token"
        assert "never stored in the config file" in str(caught.value)
        assert SENTINEL not in str(caught.value)


@pytest.mark.parametrize(
    ("data", "path", "message"),
    [
        ({"api_token": {"env": "T"}, "page_size": 0}, "settings.page_size", "at least 1"),
        (
            {"api_token": {"env": "T"}, "page_size": SENTINEL},
            "settings.page_size",
            "expected an integer",
        ),
        (
            {"api_token": {"env": "T"}, "page_size": True},
            "settings.page_size",
            "expected an integer",
        ),
        (
            {"api_token": {"env": "T"}, "mode": SENTINEL},
            "settings.mode",
            "expected one of fast, careful",
        ),
        ({"api_token": {"env": "T"}, "extra": SENTINEL}, "settings.extra", "unknown field"),
        ({}, "settings.api_token", "missing field"),
    ],
)
def test_parse_errors_name_the_field_never_the_value(data, path: str, message: str) -> None:
    with pytest.raises(ConfigError) as caught:
        Settings.parse(data, "settings")
    assert caught.value.path == path
    assert message in caught.value.message
    assert SENTINEL not in str(caught.value)


def test_unset_secrets_name_the_variable(monkeypatch) -> None:
    monkeypatch.delenv("SAMPLE_UNSET", raising=False)
    with pytest.raises(ConfigError, match="SAMPLE_UNSET is not set"):
        Secret("SAMPLE_UNSET").reveal()
    with pytest.raises(ConfigError):
        Secret("lower-case")


def test_an_environment_name_with_a_trailing_newline_is_refused() -> None:
    # `$` of the pattern matches before a final newline; the name must match whole.
    with pytest.raises(ConfigError):
        Secret("SAMPLE_TOKEN\n")
    with pytest.raises(ConfigError, match=r"settings\.api_token"):
        Settings.parse({"api_token": {"env": "SAMPLE_TOKEN\n"}}, "settings")


def test_unsupported_field_types_fail_at_class_definition() -> None:
    from fyrr_connectors import ConfigModel

    with pytest.raises(TypeError, match="unsupported config field type"):

        class Broken(ConfigModel):
            mapping: dict[str, str]


def test_omitted_defaults_are_fresh_for_each_parse_and_schema() -> None:
    from fyrr_connectors import ConfigModel, setting
    from fyrr_connectors.local_files import LocalFilesScope

    first = LocalFilesScope.parse({"paths": ["/srv/a"]})
    schema = LocalFilesScope.json_schema()
    first.include.append("*.secret")
    first.exclude.append("*.tmp")
    second = LocalFilesScope.parse({"paths": ["/srv/b"]})
    assert second.include == ["**/*"] and second.include is not first.include
    assert second.exclude == [] and second.exclude is not first.exclude
    assert LocalFilesScope.json_schema() == schema
    assert schema["properties"]["include"]["default"] == ["**/*"]
    assert schema["properties"]["exclude"]["default"] == []
    # An explicit value is still converted to a tuple.
    parsed = LocalFilesScope.parse({"paths": ["/srv"], "include": ["*.md"], "exclude": [".git/**"]})
    assert parsed.include == ("*.md",)
    assert parsed.exclude == (".git/**",)

    class Inner(ConfigModel):
        tags: list[str] = setting(description="Tags", default_factory=lambda: ["a"])

    class Outer(ConfigModel):
        inner: Inner = setting(description="Inner", default_factory=Inner)
        rows: list[Inner] = setting(description="Rows", default_factory=lambda: [Inner()])

    schema = Outer.json_schema()
    one = Outer.parse({})
    one.inner.tags.append("b")
    one.rows.append(Inner())
    one.rows[0].tags.append("c")
    two = Outer.parse({})
    assert two.inner.tags == ["a"] and two.rows == [Inner(tags=["a"])]
    assert two.inner is not one.inner and two.rows[0] is not one.rows[0]
    assert Outer.json_schema() == schema
    assert schema["properties"]["inner"]["default"] == {"tags": ["a"]}
    assert schema["properties"]["rows"]["default"] == [{"tags": ["a"]}]

    # A caller that changes a returned schema changes neither the next schema nor a parse.
    changed = LocalFilesScope.json_schema()
    changed["properties"]["include"]["default"].append("*.secret")
    assert LocalFilesScope.json_schema()["properties"]["include"]["default"] == ["**/*"]
    assert LocalFilesScope.parse({"paths": ["/srv"]}).include == ["**/*"]


def test_a_default_factory_with_state_advertises_one_default() -> None:
    from fyrr_connectors import ConfigModel, setting

    made = iter(range(1, 100))

    class Counted(ConfigModel):
        include: list[str] = setting(
            description="Include", default_factory=lambda: [f"pattern-{next(made)}"]
        )

    assert Counted.json_schema() == Counted.json_schema()
    assert Counted.json_schema()["properties"]["include"]["default"] == ["pattern-1"]


def test_anchored_patterns_reject_trailing_newlines_and_schema_helpers() -> None:
    from fyrr_connectors import _profiles
    from fyrr_connectors._files import SubtreeScope
    from fyrr_connectors.config import ORIGIN, ConfigModel, secret, setting

    class App(ConfigModel):
        client_secret: Secret = secret(description="Secret")

    class DemoSettings(_profiles.ProfiledSettings):
        profiles: list[_profiles.AccessToken] = _profiles.profiles()
        access_token: Secret | None = secret(description="Token", required=False)
        app: App | None = setting(description="App", default=None)
        api_endpoint: str = setting(
            description="Endpoint", default="https://api.example.test", pattern=ORIGIN
        )

        def __post_init__(self):
            _profiles.check_app_auth(self, endpoint_error="use the default endpoint with app")

    class DemoScope(
        SubtreeScope,
        schema={"dependentRequired": {"extra": ["folder_id"]}},
    ):
        _folder_field = "folder_id"
        folder_id: str | None = setting(description="Folder", pattern=r"^[a-z]+$", default=None)
        tags: list[str] | None = setting(
            description="Tags", unique_items=True, item_pattern=r"^[a-z]+$", default=None
        )
        day: str | None = setting(description="Day", fmt="date", default=None)
        extra: str | None = setting(description="Extra", default=None)

    # $-anchored patterns refuse trailing newlines with "unexpected whitespace".
    with pytest.raises(ConfigError, match=r"api_endpoint: unexpected whitespace"):
        DemoSettings.parse(
            {"access_token": {"env": "TOK"}, "api_endpoint": "https://api.example.test\n"},
            "settings",
        )
    with pytest.raises(ConfigError, match=r"user_id: unexpected whitespace"):
        DemoSettings.parse(
            {
                "access_token": {"env": "TOK"},
                "profiles": [{"user_id": "alice\n", "access_token": {"env": "A"}}],
            },
            "settings",
        )
    # ProfiledSettings + check_app_auth validate duplicate user_id, shared secrets, and XOR auth.
    with pytest.raises(ConfigError, match="duplicate user ID"):
        DemoSettings.parse(
            {
                "access_token": {"env": "TOK"},
                "profiles": [
                    {"user_id": "alice", "access_token": {"env": "A"}},
                    {"user_id": "alice", "access_token": {"env": "B"}},
                ],
            }
        )
    for bad_profiles in (
        [{"user_id": "alice", "access_token": {"env": "TOK"}}],
        [
            {"user_id": "alice", "access_token": {"env": "A"}},
            {"user_id": "bob", "access_token": {"env": "A"}},
        ],
    ):
        with pytest.raises(ConfigError, match="dedicated token"):
            DemoSettings.parse({"access_token": {"env": "TOK"}, "profiles": bad_profiles})
    with pytest.raises(ConfigError, match="dedicated token"):
        DemoSettings.parse(
            {
                "app": {"client_secret": {"env": "SEC"}},
                "profiles": [{"user_id": "alice", "access_token": {"env": "SEC"}}],
            }
        )
    for bad_auth in ({}, {"access_token": {"env": "TOK"}, "app": {"client_secret": {"env": "S"}}}):
        with pytest.raises(ConfigError, match="set exactly one of access_token or app"):
            DemoSettings.parse(bad_auth)
    with pytest.raises(ConfigError, match="use the default endpoint with app"):
        DemoSettings.parse(
            {"app": {"client_secret": {"env": "S"}}, "api_endpoint": "https://other.test"}
        )

    # SubtreeScope, unique_items, item_pattern, fmt, and schema extras.
    schema = DemoScope.json_schema()
    assert schema["else"] == {"required": ["folder_id"]}
    assert schema["dependentRequired"] == {"extra": ["folder_id"]}
    assert schema["properties"]["tags"]["uniqueItems"] is True
    assert schema["properties"]["tags"]["items"]["pattern"] == r"^[a-z]+$"
    assert schema["properties"]["day"]["format"] == "date"
    with pytest.raises(ConfigError, match="required unless include_subfolders is true"):
        DemoScope.parse({})
    assert DemoScope.parse({"include_subfolders": True}).folder_id is None
    with pytest.raises(ConfigError, match="duplicate entry"):
        DemoScope.parse({"folder_id": "docs", "tags": ["a", "a"]})
    with pytest.raises(ConfigError, match="unexpected whitespace"):
        DemoScope.parse({"folder_id": "docs", "tags": ["a\n"]})


def test_delegated_snapshot_rejects_shared_runtime_secrets(monkeypatch) -> None:
    from fyrr_connectors import _delegated, _profiles
    from fyrr_connectors.config import NoConfig, secret
    from fyrr_connectors.connector import SourceContext

    class DemoSettings(_profiles.ProfiledSettings):
        profiles: list[_profiles.Token] = _profiles.profiles()
        token: Secret = secret(description="Primary token")

    class DemoSource(_delegated.DelegatedSnapshot[DemoSettings, NoConfig]):
        Settings = DemoSettings
        Scope = NoConfig

        def documents(self):
            return iter(())

    monkeypatch.setenv("PRIMARY_TOK", "shared-secret")
    monkeypatch.setenv("ALICE_TOK", " shared-secret ")
    ctx = SourceContext(
        source_id="demo",
        permissions="sync",
        readers=(),
        settings=DemoSettings.parse(
            {
                "token": {"env": "PRIMARY_TOK"},
                "profiles": [{"user_id": "alice", "token": {"env": "ALICE_TOK"}}],
            }
        ),
        scope=NoConfig.parse({}),
        limits=testkit.DEFAULT_LIMITS,
    )
    with pytest.raises(ConfigError, match="dedicated token"):
        DemoSource(ctx).access()
