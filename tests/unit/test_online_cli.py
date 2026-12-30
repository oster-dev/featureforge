"""CLI output and exit-code contracts for unified online reads."""

import json
import sys
from datetime import UTC, datetime

import pytest

from featureforge.online import (
    OnlineFeature,
    OnlineFeatureClient,
    OnlineFeatureResponse,
    main,
)

REFERENCE = datetime(2026, 3, 25, tzinfo=UTC)


class FakeClient:
    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error
        self.arguments = None

    def get_online_features(self, **kwargs):
        self.arguments = kwargs
        if self.error is not None:
            raise self.error
        return self.response


def install_client(monkeypatch, client):
    monkeypatch.setattr(
        OnlineFeatureClient,
        "from_local",
        classmethod(lambda cls, **kwargs: client),
    )


def set_arguments(monkeypatch, *extra):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "featureforge-online",
            "--user-id",
            "user_000290",
            "--reference-time",
            REFERENCE.isoformat(),
            "--batch-max-age-seconds",
            "86400",
            "--stream-max-age-seconds",
            "1800",
            *extra,
        ],
    )


@pytest.mark.parametrize(
    ("availability", "expected_exit"),
    [
        ("present", 0),
        ("missing", 0),
        ("error", 1),
    ],
)
def test_cli_json_and_availability_exit_codes(
    monkeypatch,
    capsys,
    availability,
    expected_exit,
):
    feature = OnlineFeature(
        name="user_play_count_1h",
        entity_id="user_000290",
        backend="streaming_redis",
        value=0 if availability == "present" else None,
        availability=availability,
        error_type="ConnectionError" if availability == "error" else None,
    )
    client = FakeClient(
        response=OnlineFeatureResponse(
            reference_time=REFERENCE,
            features=(feature,),
        )
    )
    install_client(monkeypatch, client)
    set_arguments(monkeypatch)

    assert main() == expected_exit

    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert captured.err == ""
    assert payload["atomic"] is False
    assert payload["features"][0]["availability"] == availability
    assert payload["features"][0]["value"] == feature.value
    assert client.arguments["reference_time"] == REFERENCE
    assert client.arguments["batch_max_age"].total_seconds() == 86400
    assert client.arguments["stream_max_age"].total_seconds() == 1800


def test_cli_validation_failure_has_exit_two_and_no_json(
    monkeypatch,
    capsys,
):
    install_client(
        monkeypatch,
        FakeClient(error=ValueError("Invalid request")),
    )
    set_arguments(monkeypatch)

    with pytest.raises(SystemExit) as error:
        main()

    assert error.value.code == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Invalid request" in captured.err


def test_cli_requires_explicit_age_limits(monkeypatch, capsys):
    monkeypatch.setattr(
        sys,
        "argv",
        ["featureforge-online", "--user-id", "user_000290"],
    )

    with pytest.raises(SystemExit) as error:
        main()

    assert error.value.code == 2
    assert capsys.readouterr().out == ""


def test_cli_forwards_the_skip_rate_key_prefix(monkeypatch, capsys):
    captured = {}
    client = FakeClient(
        response=OnlineFeatureResponse(reference_time=REFERENCE, features=()),
    )

    def from_local(cls, **kwargs):
        captured.update(kwargs)
        return client

    monkeypatch.setattr(OnlineFeatureClient, "from_local", classmethod(from_local))
    set_arguments(monkeypatch, "--skip-rate-key-prefix", "custom:skip-rate")

    assert main() == 0
    assert captured["skip_rate_key_prefix"] == "custom:skip-rate"
    capsys.readouterr()


@pytest.mark.parametrize("arguments", [(), ("--stream-key-prefix", "custom:plays")])
def test_the_play_count_namespace_comes_from_the_spec_unless_overridden(
    monkeypatch, capsys, arguments
):
    from featureforge.streaming import online_store

    prefixes = []

    class Store:
        def __init__(self, _client, *, key_prefix=None):
            prefixes.append(key_prefix)

        def read(self, _user_id):
            return None

    monkeypatch.setattr(online_store, "RedisUserPlayCountStore", Store)
    real = OnlineFeatureClient.from_local.__func__

    def only_the_play_count(cls, **kwargs):
        client = real(cls, **kwargs)
        client._stream_reader("user_000290")
        return FakeClient(response=OnlineFeatureResponse(reference_time=REFERENCE, features=()))

    monkeypatch.setattr(OnlineFeatureClient, "from_local", classmethod(only_the_play_count))
    set_arguments(monkeypatch, *arguments)

    assert main() == 0
    assert prefixes == [arguments[1] if arguments else None]
    capsys.readouterr()
