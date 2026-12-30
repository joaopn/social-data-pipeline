"""Read one host-published connection per model request. No fallback between providers."""

import fcntl
import json
import os
import re
import secrets
import stat
import time

from . import codex, rules, table

_FILES = {table.MODEL_ANTHROPIC: "claude.json", table.MODEL_OPENAI: "compatible.json", table.CODEX: "codex.json", table.OPENAI_RESPONSES: "api.json"}


def _read(directory, name):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    with os.fdopen(fd, "rb") as source:
        mode = os.fstat(fd).st_mode
        if not stat.S_ISREG(mode) or stat.S_IMODE(mode) != 0o600:
            raise ValueError
        data = source.read(table._CREDENTIAL_MAX + 1)
    if len(data) > table._CREDENTIAL_MAX:
        raise ValueError
    return json.loads(data)


def _replace(directory, name, doc):
    temporary = secrets.token_hex(16)
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
    try:
        with os.fdopen(fd, "w") as dest:
            os.fchmod(fd, 0o600)
            json.dump(doc, dest)
        os.replace(temporary, name, src_dir_fd=directory, dst_dir_fd=directory)
    except Exception:
        os.unlink(temporary, dir_fd=directory)
        raise


def credentials(path, listener, model):
    """Bind the selected model to the credential in the same file. Serialize refresh and host changes on the shared directory inode."""
    kind = listener.kind
    name = _FILES[kind]
    try:
        directory = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            if kind == table.CODEX:
                fcntl.flock(directory, fcntl.LOCK_EX)
            doc = _read(directory, name)
            if kind in table.RESPONSES and (not isinstance(doc["models"], list) or model not in doc["models"]):
                raise rules.Refused("model", 403)
            if kind == table.MODEL_OPENAI and (listener.model != doc["model"] or listener.upstream != table._upstream(doc["upstream"], "upstream", "https")):
                raise ValueError
            if kind == table.CODEX:
                auth = doc["auth"]
                if auth["expires"] <= time.time() + 60:
                    auth = doc["auth"] = codex.refresh(auth)
                    _replace(directory, name, doc)
                token, account = auth["access"], auth["account_id"]
                if not re.fullmatch(r"[\x21-\x7e]+", account):
                    raise ValueError
            else:
                token, account = doc["token"], ""
            if not re.fullmatch(r"[\x21-\x7e]+", token):
                raise ValueError
            return token, account
        finally:
            os.close(directory)
    except (OSError, KeyError, TypeError, ValueError, RecursionError, table.ConfigError):
        raise rules.Refused("connection_unavailable", 403) from None
