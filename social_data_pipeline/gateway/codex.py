"""ChatGPT browser sign-in for Pi. The host keeps pending state private; only the gateway renews a connection."""

import base64
import hashlib
import http.client
import json
import re
import secrets
import time
from urllib.parse import parse_qs, urlencode

# Public Codex OAuth client, not a credential.
_CLIENT = "app_EMoamEEZ73f0CkXaXp7hrann"
_REDIRECT = "http://localhost:1455/auth/callback"


def begin():
    verifier = secrets.token_urlsafe(32)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    state = secrets.token_urlsafe(32)
    query = urlencode({
        "response_type": "code", "client_id": _CLIENT, "redirect_uri": _REDIRECT,
        "scope": "openid profile email offline_access", "state": state,
        "code_challenge": challenge, "code_challenge_method": "S256",
        "id_token_add_organizations": "true", "codex_cli_simplified_flow": "true", "originator": "pi",
    })
    return "https://auth.openai.com/oauth/authorize?" + query, {"state": state, "verifier": verifier, "expires": time.time() + 600}


def finish(pending, callback):
    try:
        origin, _, query = callback.partition("?")
        params = parse_qs(query, keep_blank_values=True, max_num_fields=16)
        code, = params["code"]
        if (origin != _REDIRECT or "#" in query or not code or "error" in params or
                params.get("state") != [pending["state"]] or not time.time() < pending["expires"]):
            raise ValueError
        return _exchange(grant_type="authorization_code", code=code, code_verifier=pending["verifier"], redirect_uri=_REDIRECT)
    except (AttributeError, KeyError, TypeError, ValueError):
        raise ValueError("ChatGPT sign-in failed. Start sign-in again.") from None


def refresh(auth):
    return _exchange(grant_type="refresh_token", refresh_token=auth["refresh"])


def _exchange(**fields):
    # One direct TLS request. Do not follow redirects, forward provider errors or log response bodies.
    conn = http.client.HTTPSConnection("auth.openai.com", timeout=15)
    try:
        conn.request("POST", "/oauth/token", urlencode(dict(client_id=_CLIENT, **fields)), {"Content-Type": "application/x-www-form-urlencoded"})
        response = conn.getresponse()
        if response.status != 200:
            raise ValueError
        data = json.loads(response.read(65536))
        access, renewal, lifetime = data["access_token"], data["refresh_token"], data["expires_in"]
        # Only extract the routing claim from the token just returned over TLS, never from a client header.
        _, payload, _ = access.split(".")
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        account = claims["https://api.openai.com/auth"]["chatgpt_account_id"]
        if type(lifetime) is not int or lifetime <= 0 or not all(re.fullmatch(r"[\x21-\x7e]+", v) for v in (access, renewal, account)):
            raise ValueError
        return {"access": access, "refresh": renewal, "expires": int(time.time()) + lifetime, "account_id": account}
    except (OSError, http.client.HTTPException, AttributeError, KeyError, TypeError, ValueError, RecursionError):
        raise ValueError("ChatGPT authorization failed. Sign in again.") from None
    finally:
        conn.close()
