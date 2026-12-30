"""Exercise the provider boundary with local stand-ins only."""

import base64
import dataclasses
import hashlib
import json
from urllib.parse import parse_qs, urlsplit

import pytest
from gateway_helpers import StandIn, exchange, parse, request

from social_data_pipeline.gateway import codex, table
from social_data_pipeline.gateway.server import Gateway


def test_login_binds_callback_to_pkce_state_and_refreshes_only_at_token_endpoint(monkeypatch):
    calls = []
    payload = (
        base64.urlsafe_b64encode(json.dumps({"https://api.openai.com/auth": {"chatgpt_account_id": "example"}}).encode()).decode().rstrip("=")
    )

    class Endpoint:
        status = 200

        def __init__(self, host, timeout):
            assert host == "auth.openai.com"

        def request(self, method, path, body, headers):
            assert (method, path) == ("POST", "/oauth/token")
            calls.append(parse_qs(body))

        def getresponse(self):
            return self

        def read(self, size):
            return json.dumps(dict(access_token=f"a.{payload}.c", refresh_token=f"rotation{len(calls)}", expires_in=3600)).encode()

        def close(self):
            pass

    monkeypatch.setattr(codex.http.client, "HTTPSConnection", Endpoint)
    url, pending = codex.begin()
    params = parse_qs(urlsplit(url).query)
    assert url.startswith("https://auth.openai.com/oauth/authorize?")
    callback = params["redirect_uri"][0] + "?code=fixture&state=" + params["state"][0]
    for wrong in [callback + "x", callback.replace("localhost", "other"), callback + "&code=second"]:
        with pytest.raises(ValueError):
            codex.finish(pending, wrong)
    with pytest.raises(ValueError):
        codex.finish({**pending, "expires": 0}, callback)
    assert not calls
    auth = codex.finish(pending, callback)
    assert auth["account_id"] == "example"
    verifier = calls[0]["code_verifier"][0]
    assert (
        verifier not in url
        and base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=") == params["code_challenge"][0]
    )
    assert codex.refresh(auth)["refresh"] == "rotation2"
    assert calls[1]["refresh_token"] == ["rotation1"]
    Endpoint.status = 307
    with pytest.raises(ValueError):
        codex.refresh(auth)
    assert len(calls) == 3


def test_agent_routes_isolate_models_and_headers_and_reread_rotated_credentials(tmp_path, monkeypatch):
    upstream = "https://compatible.invalid/v2"
    config = {
        "listen": "127.0.0.1",
        "agents_dir": str(tmp_path),
        "listeners": [
            dict(port=8080, kind="model-anthropic", models=["claude"], beta_allowed=[]),
            dict(port=8081, kind="codex"),
            dict(port=8082, kind="openai-responses"),
            dict(port=8083, kind="model-openai", model="legacy", upstream=upstream),
        ],
    }
    parsed = table.parse(config)
    assert [row.upstream.host for row in parsed.listeners] == ["api.anthropic.com", "chatgpt.com", "api.openai.com", "compatible.invalid"]
    with pytest.raises(table.ConfigError):
        table.parse({**config, "credential_file": "/legacy"})
    with pytest.raises(table.ConfigError):
        table.parse({**config, "listeners": [dict(port=8081, kind="codex", upstream=upstream)]})

    def write(name, **fields):
        path = tmp_path / (name + ".json")
        path.write_text(json.dumps(fields))
        path.chmod(0o600)

    write("claude", token="first")
    write("compatible", model="legacy", upstream=upstream, token="fourth")
    write("api", models=["paid"], token="third")
    auth = dict(access="old", refresh="previous", account_id="account", expires=0)
    write("codex", models=["subscription"], auth=auth)
    renewed = {**auth, "access": "second", "refresh": "new", "expires": 9999999999}
    monkeypatch.setattr(codex, "refresh", lambda current: renewed if current == auth else pytest.fail("unexpected refresh"))
    local = StandIn()
    gateway = Gateway(
        dataclasses.replace(parsed, listeners=tuple(dataclasses.replace(row, port=0) for row in parsed.listeners)),
        "",
        test_upstream=table.Upstream("http", "127.0.0.1", local.port),
    )
    paths = ["/v1/messages", "/codex/responses", "/responses", "/chat/completions"]
    gateway.start()

    def send(index, model, **extra):
        fields = dict(stream=True, store=False, input=[{"role": "user", "content": "hello"}]) if index in (1, 2) else {}
        body = json.dumps({**fields, "model": model, **extra}).encode()
        headers = [("Authorization", "ignored"), ("chatgpt-account-id", "ignored")]
        return parse(exchange(gateway.ports[index], request(paths[index], headers=headers, body=body)))[0]

    try:
        for i, model in enumerate(["claude", "subscription", "paid", "legacy"]):
            assert send(i, model) == 200
        assert [rec.line.split()[1] for rec in local.records] == [
            "/v1/messages",
            "/backend-api/codex/responses",
            "/v1/responses",
            "/v2/chat/completions",
        ]
        assert [dict(rec.headers)["authorization"] for rec in local.records] == [
            "Bearer first",
            "Bearer second",
            "Bearer third",
            "Bearer fourth",
        ]
        assert [dict(rec.headers).get("chatgpt-account-id") for rec in local.records] == [None, "account", None, None]
        path = tmp_path / "codex.json"
        assert json.loads(path.read_text())["auth"] == renewed and path.stat().st_mode & 0o777 == 0o600
        assert send(1, "paid") == send(2, "subscription") == 403
        assert send(1, "subscription", tools=[{"type": "web_search"}]) == 403
        assert send(2, "paid", input=[{"type": "function_call_output", "output": [{"type": "input_image", "image_url": upstream}]}]) == 403
        path.unlink()
        assert send(1, "subscription") >= 400
        write("compatible", model="legacy", upstream="https://other.invalid", token="different")
        assert send(3, "legacy") >= 400
        assert len(local.records) == 4
        write("api", models=["paid"], token="replaced")
        assert send(2, "paid", tools=[{"type": "function", "name": "query"}]) == 200
        assert dict(local.records[-1].headers)["authorization"] == "Bearer replaced"
        local.respond = lambda conn, rec: conn.sendall(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 8\r\n\r\nreplaced")
        status, _, answer = parse(exchange(gateway.ports[2], request(paths[2], body=b'{"model":"paid","input":[],"store":false,"stream":true}')))
        assert status == 401 and b"replaced" not in answer
    finally:
        gateway.stop()
        local.close()
