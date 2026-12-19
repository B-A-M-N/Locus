import pytest

from gateway.router.target_identity import (
    TargetIdentity,
    parse_target_identity,
    serialize_target_identity,
)


@pytest.mark.parametrize("identity", [
    TargetIdentity("prov:ider", "acct/one", "staging:west", "qwen3:8b", "/v1/chat:completions"),
    TargetIdentity("提供者", "帳號", "環境", "模型:8b", "/端點/聊天"),
    TargetIdentity("provider", "", "", "m" * 300, "/v1/" + "x" * 200),
    TargetIdentity("provider", "account", "", "model", ""),
])
def test_target_identity_round_trip_preserves_full_fields(identity):
    encoded = serialize_target_identity(identity)
    assert parse_target_identity(encoded) == identity


@pytest.mark.parametrize("value", ["ti1.", "ti1.%%%", "ti2.abc", "a:b:c:d:q:e"])
def test_target_identity_rejects_malformed_or_ambiguous_keys(value):
    with pytest.raises(ValueError):
        parse_target_identity(value)
