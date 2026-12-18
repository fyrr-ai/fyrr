"""Provider config models: schemas with secret marks, value-free parsing."""

import pytest
from sample_provider import Scope, Settings

from fyrr_connectors import ConfigError, Secret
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
