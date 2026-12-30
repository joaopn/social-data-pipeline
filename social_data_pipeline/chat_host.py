"""The host side of the Chat window: `sdp chat setup`, `start`, `stop`, `rebuild`, `status` and `unsetup` (the `cmd_*` functions; `sdp.py` only passes the deployment folder and the questions of unsetup).

What it keeps, in `<root>/.sdp/chat/` (0700): `config.json` (0600: the back end, for an OpenAI-compatible one its address and model, the soft cap of the work folder in GiB), `credential/` (0700) with a private `agents/` folder of separate gateway credentials, any pending sign-in and the legacy `model.token` (0600: the model's secret, asked without echo, never printed, logged, put on a command line or in an environment), `work/` (0700: one folder per chat, later), `socket/` (0700) and `claude-code/` (0700: the installed Claude Code, `install_claude_code`; the sandbox's image holds none). Every folder is opened relative to the one above it without following a link, must be a real folder of the operator and is given mode 0700 whatever the umask; files are written by the broker's file rules (`control.files`: a temporary file made exclusively with mode 0600, then renamed).

`setup` builds two images, `sdp-gateway` (the sandbox's only network peer, which holds the credential) and `sdp-sandbox` (where the assistant works). `start` runs them as two containers of the same names: the sandbox on the internal network `sdp-chat` only, the gateway on it (listening on its address there only) and on the ordinary bridge `sdp-chat-up`, to which, for each database whose MCP server runs on a read-only user, an MCP container is attached under an alias (for MongoDB and StarRocks the chat's own copy of the server, the compose service `chat-<db>-mcp`, which `start` starts and `stop` removes, with the query time limit `CHAT_QUERY_TIMEOUT_SECONDS` of the deployment's `.env` that the database enforces; for PostgreSQL, whose server ignores that limit, the shared server itself), and the query scheduler's container when it runs with a control folder of the operator (the assistant's endpoint, behind a secret: see `_find_queue` and `_queue_secret`); `stop` removes all of it (see `_start`); `rebuild` builds both images again from the saved settings, then stops and starts the chat. `apply_query_limit` (`chat query-limit <seconds>`, after `sdp` wrote the value to `.env`) starts the copies that run now again with the new limit and attaches them again, leaving the gateway and the sandbox running. The switch of generated chat titles, `CHAT_AUTO_TITLE` of `.env` (`auto_title`, set by `chat auto-title on|off`), is handed to the sandbox at `start` only. Every Docker call goes through `_docker` (a test replaces it), with an argument list and never a shell. Standard library and this package only; the prompts come from `social_data_pipeline.setup.utils` and `getpass`, imported when `setup` runs.
"""

import contextlib
import ipaddress
import hashlib
import itertools
import json
import os
import platform
import re
import secrets
import stat
import subprocess
import time
import urllib.request
from dataclasses import dataclass

from social_data_pipeline import images
from social_data_pipeline.chat import claude as chat_claude
from social_data_pipeline.chat import prompt as chat_prompt
from social_data_pipeline.chat.claude import MODELS as CLAUDE_MODELS
from social_data_pipeline.control import files
from social_data_pipeline.gateway import table as gateway_table

GATEWAY_IMAGE = "sdp-gateway"
SANDBOX_IMAGE = "sdp-sandbox"
GATEWAY_DOCKERFILE = "docker/Dockerfile.gateway"
SANDBOX_DOCKERFILE = "docker/Dockerfile.sandbox"
# The Claude Code version this deployment was tested with: the gateway's model ids and `anthropic-beta` values (CLAUDE_MODEL_IDS, BETA_ALLOWED) were measured with it. It is shown beside the installed version and never installed by itself.
CLAUDE_CODE_VERSION = "2.1.328"

STATE_FOLDER = ".sdp"
CHAT_NAME = "chat"
CHAT_FOLDER = os.path.join(STATE_FOLDER, CHAT_NAME)
CONFIG_NAME = "config.json"
CREDENTIAL_NAME = "credential"
TOKEN_NAME = "model.token"
WORK_NAME = "work"
SOCKET_NAME = "socket"
# The deployment's saved starting prompt: `prompt/prompt.json` (`chat.prompt`), absent for the built-in one; the folder is mounted read-only into the sandbox.
PROMPT_NAME = "prompt"
PROMPT_FOLDER = os.path.join(CHAT_FOLDER, PROMPT_NAME)
PROMPT_FILE = os.path.join(PROMPT_FOLDER, chat_prompt.NAME)
PROMPT_RECOVERY = "Set it again (python sdp.py chat prompt --instructions-file=<path> --queue-file=<path>) or go back to the built-in prompt (python sdp.py chat prompt --reset)"
SUBFOLDERS = (CREDENTIAL_NAME, WORK_NAME, SOCKET_NAME, PROMPT_NAME)
# The installed Claude Code (`install_claude_code`): `claude-code/<version>/claude` (0755) and `claude-code/current`, the version in use; the folder is mounted read-only into the sandbox of a `claude-code` chat.
CLAUDE_CODE_NAME = "claude-code"
CLAUDE_CODE_FOLDER = os.path.join(CHAT_FOLDER, CLAUDE_CODE_NAME)
CLAUDE_CODE_RELEASES = "https://downloads.claude.ai/claude-code-releases"
CLAUDE_CODE_CHANNELS = ("stable", "latest")
# `platform.machine()` to the release's platform name (`arm64` is what a Mac reports, whose Docker runs linux-arm64 containers).
CLAUDE_CODE_PLATFORMS = {"x86_64": "linux-x64", "amd64": "linux-x64", "aarch64": "linux-arm64", "arm64": "linux-arm64"}
CLAUDE_CODE_TIMEOUT_SECONDS = 60
CLAUDE_CODE_MANIFEST_MAX_BYTES = 1024 * 1024
CLAUDE_CODE_BINARY_MAX_BYTES = 2 * 1024 * 1024 * 1024
# What a damaged install says to do: the install is the web UI's one click (the terminal's `chat claude-code --install` stays for those who want it).
CLAUDE_CODE_AGAIN = "Install it again in the web UI's Chat window or Settings"
_CLAUDE_CODE_LEFTOVER = re.compile(r"(?:claude|current)\.[0-9a-f]{8}\.tmp")
_SHA256 = re.compile(r"[0-9a-f]{64}")
TOKEN_PATH = os.path.join(CHAT_FOLDER, CREDENTIAL_NAME, TOKEN_NAME)
FOLDER_MODE = 0o700
CONFIG_MAX_BYTES = 64 * 1024

CLAUDE_CODE = "claude-code"
OPENAI_COMPATIBLE = "openai-compatible"
PI = "pi"
BACKENDS = (CLAUDE_CODE, OPENAI_COMPATIBLE, PI)
BACKEND_TEXT = {CLAUDE_CODE: "Claude Code on your own Claude subscription login", OPENAI_COMPATIBLE: "an OpenAI-compatible endpoint", PI: "Pi (connect ChatGPT or OpenAI in Agent settings)"}
DEFAULT_UPSTREAM = "https://openrouter.ai/api/v1"
DEFAULT_CAP_GIB = 10
CAP_MAX_GIB = 10000
CAP_DIGITS = 5
MODEL_MAX = 200
SECRET_MAX = 4096
_VISIBLE = re.compile(r"[\x21-\x7e]+")
# The temporary files `control.files.replace_file` leaves when it is killed between its creation and the rename.
_CONFIG_LEFTOVER = re.compile(r"config\.json\.[0-9a-f]{8}\.tmp")
_TOKEN_LEFTOVER = re.compile(r"model\.token\.[0-9a-f]{8}\.tmp")
NOT_STARTED = "Set up. Start the chat with `python sdp.py chat start`."
CHAT_WINDOW = "The Chat window is in the web UI: start it, or restart it, with `python sdp.py webui start` once the chat runs."


class Refused(Exception):
    """A command or an answer was refused. `message` is one line for the operator, which never holds a secret."""

    def __init__(self, message):
        super().__init__(message)
        self.message = message


# ── the answers ─────────────────────────────────────────────────────────────


def parse_upstream(text):
    """The address of an OpenAI-compatible endpoint: `https://host[:port]/path`, by the rule of the gateway's table, and also without userinfo, query, fragment, `..` or `%` anywhere. Raises Refused."""
    text = str(text).strip()
    for part, what in (("@", "a user name"), ("?", "a query"), ("#", "a fragment"), ("%", "a '%'"), ("..", "'..'")):
        if part in text:
            raise Refused(f"the address may not hold {what}")
    if not text.isascii():
        raise Refused("the address may hold ASCII characters only")
    try:
        gateway_table._upstream(text, "address", "https")
    except gateway_table.ConfigError:
        raise Refused("the address is https://host[:port]/path, the path of segments of letters, digits and '._~-' that do not start with '.'") from None
    return text


def parse_model(text):
    """The model name: 1 to 200 visible ASCII characters, no spaces. Raises Refused."""
    text = str(text).strip()
    if not 1 <= len(text) <= MODEL_MAX or not _VISIBLE.fullmatch(text):
        raise Refused(f"the model name is 1 to {MODEL_MAX} visible ASCII characters, without spaces")
    return text


def parse_cap(text):
    """The soft cap of the work folder in GiB: a whole number from 1 to 10000, typed (at most five digits, checked before the conversion, which refuses more than 4300 digits with an error of its own) or saved as a number. Raises Refused."""
    refused = Refused(f"the cap is a whole number of GiB from 1 to {CAP_MAX_GIB}")
    if isinstance(text, int) and not isinstance(text, bool):
        if not 1 <= text <= CAP_MAX_GIB:
            raise refused
        return text
    text = str(text).strip()
    if not text.isascii() or not text.isdigit() or len(text) > CAP_DIGITS or not 1 <= int(text) <= CAP_MAX_GIB:
        raise refused
    return int(text)


def check_secret(text):
    """The secret, stripped: refused when empty, longer than 4096 characters or holding anything but visible ASCII. The refusal never holds the secret nor its length."""
    text = str(text).strip()
    if not text:
        raise Refused("the secret is empty: nothing was saved")
    if len(text) > SECRET_MAX:
        raise Refused(f"the secret is longer than {SECRET_MAX} characters: nothing was saved")
    if not _VISIBLE.fullmatch(text):
        raise Refused("the secret may hold only visible ASCII characters (no spaces, no other characters): nothing was saved")
    return text


# ── Docker ──────────────────────────────────────────────────────────────────


def build_arguments(root):
    """The two `docker build` argument lists: the gateway's image, then the sandbox's."""
    return [
        ["docker", "build", "-f", os.path.join(root, GATEWAY_DOCKERFILE), "-t", GATEWAY_IMAGE, root],
        ["docker", "build", "-f", os.path.join(root, SANDBOX_DOCKERFILE), "-t", SANDBOX_IMAGE, root],
    ]


def _docker(arguments, *, capture=True, timeout=600, env=None):
    """Run a Docker command: a CompletedProcess (text); `env`, when given, is the whole environment of the command. Raises Refused when Docker cannot be run at all."""
    try:
        return subprocess.run(arguments, capture_output=capture, text=True, timeout=timeout, stdin=subprocess.DEVNULL, env=env)
    except (OSError, subprocess.TimeoutExpired):
        raise Refused("Docker cannot be run, or did not answer in time") from None


def _last_line(result):
    lines = [line.strip() for line in ((result.stderr or "") + "\n" + (result.stdout or "")).splitlines() if line.strip()]
    return (lines or ["(Docker printed nothing)"])[-1]


# ── the state folder ────────────────────────────────────────────────────────


def _subfolder(parent_fd, name, shown, *, create):
    """A descriptor of the folder `name` of the folder `parent_fd`, or None when it is missing and `create` is false. It is opened without following a link and must be a real folder of this user; with `create` it is made when missing, and given mode 0700 either way (the umask does not matter). Raises Refused with `shown`, its path for the operator."""
    if create:
        try:
            os.mkdir(name, FOLDER_MODE, dir_fd=parent_fd)
        except FileExistsError:
            pass
        except OSError:
            raise Refused(f"{shown} could not be made") from None
    try:
        fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=parent_fd)
    except FileNotFoundError:
        if create:
            raise Refused(f"{shown} could not be made") from None
        return None
    except OSError:
        raise Refused(f"{shown} is a link or not a folder: it was left as it is") from None
    try:
        info = os.fstat(fd)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
            raise Refused(f"{shown} is not a folder of yours (another user owns it): it was left as it is")
        if create:
            os.fchmod(fd, FOLDER_MODE)
    except OSError:
        os.close(fd)
        raise Refused(f"{shown} cannot be used") from None
    except BaseException:
        os.close(fd)
        raise
    return fd


@contextlib.contextmanager
def _chat_folder(root, *, create):
    """Yield a descriptor of `.sdp/chat`, or None when `.sdp` or it is missing and `create` is false. `.sdp` is opened by the broker's folder rule (a link or a folder of another user is refused)."""
    try:
        with files.folder(os.path.join(root, STATE_FOLDER), create=create) as state_fd:
            if state_fd is None:
                yield None
                return
            chat_fd = _subfolder(state_fd, CHAT_NAME, CHAT_FOLDER, create=create)
            try:
                yield chat_fd
            finally:
                if chat_fd is not None:
                    os.close(chat_fd)
    except files.BrokerFileError as error:
        raise Refused(f"{STATE_FOLDER}: {error.message}") from None


def _token_present(chat_fd):
    """Whether `credential/model.token` is there (looked at, never read). Raises Refused for a link or anything but a regular file of this user under either name."""
    if chat_fd is None:
        return False
    credential_fd = _subfolder(chat_fd, CREDENTIAL_NAME, os.path.join(CHAT_FOLDER, CREDENTIAL_NAME), create=False)
    if credential_fd is None:
        return False
    try:
        info = os.stat(TOKEN_NAME, dir_fd=credential_fd, follow_symlinks=False)
    except FileNotFoundError:
        return False
    except OSError:
        raise Refused(f"{TOKEN_PATH} cannot be looked at") from None
    finally:
        os.close(credential_fd)
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
        raise Refused(f"{TOKEN_PATH} is not a regular file of yours: it was left as it is")
    return True


def _sweep(folder_fd, pattern):
    """Unlink the regular files of the folder `folder_fd` whose names match `pattern` (leftover temporary files of a replacement), looked at without following a link and never opened; anything else under such a name is left. Returns how many were removed."""
    removed = 0
    for name in os.listdir(folder_fd):
        if pattern.fullmatch(name):
            with contextlib.suppress(FileNotFoundError):
                if stat.S_ISREG(os.stat(name, dir_fd=folder_fd, follow_symlinks=False).st_mode):
                    os.unlink(name, dir_fd=folder_fd)
                    removed += 1
    return removed


def _sweep_token_leftovers(chat_fd):
    """Remove a leftover `model.token.<8 hex>.tmp` of an interrupted write in `credential/` (it would hold a secret)."""
    if chat_fd is None:
        return
    credential_fd = _subfolder(chat_fd, CREDENTIAL_NAME, os.path.join(CHAT_FOLDER, CREDENTIAL_NAME), create=False)
    if credential_fd is None:
        return
    try:
        if _sweep(credential_fd, _TOKEN_LEFTOVER):
            print(f"  Removed a leftover temporary file of an interrupted setup in {os.path.join(CHAT_FOLDER, CREDENTIAL_NAME)}.")
    except OSError:
        raise Refused(f"{os.path.join(CHAT_FOLDER, CREDENTIAL_NAME)} cannot be cleaned of a leftover temporary file") from None
    finally:
        os.close(credential_fd)


def _previous(chat_fd):
    """The saved settings as a dict of the values that still pass the checks of the answers (for the defaults of a new setup), empty when there are none or they cannot be read."""
    if chat_fd is None:
        return {}
    try:
        saved = json.loads(files.read_file(chat_fd, CONFIG_NAME, CONFIG_MAX_BYTES) or b"{}")
    except (files.BrokerFileError, ValueError):
        return {}
    if not isinstance(saved, dict):
        return {}
    found = {}
    for key, parse in (("upstream", parse_upstream), ("model", parse_model), ("work_cap_gib", parse_cap)):
        if isinstance(saved.get(key), (str, int)) and not isinstance(saved.get(key), bool):
            with contextlib.suppress(Refused):
                found[key] = parse(saved[key])
    if saved.get("backend") in BACKENDS:
        found["backend"] = saved["backend"]
    if "legacy_model" in saved:
        legacy = saved["legacy_model"]
        if not isinstance(legacy, str):
            raise Refused("The previous chat model cannot be read")
        found["legacy_model"] = parse_model(legacy) if legacy else ""
    return found


def config_payload(backend, upstream, model, cap, previous):
    """The bytes of `config.json`."""
    saved = {"backend": backend}
    # Before agent selection, null meant the configured endpoint's model or Claude's default. Freeze that meaning before replacing the setup.
    if previous.get("backend"):
        original = previous.get("model", "") if previous["backend"] == OPENAI_COMPATIBLE else ""
        saved["legacy_model"] = previous.get("legacy_model", original)
    if backend == OPENAI_COMPATIBLE:
        saved.update(upstream=upstream, model=model)
    saved.update(work_cap_gib=cap)
    return (json.dumps(saved, indent=2) + "\n").encode("utf-8")


# ── setup ───────────────────────────────────────────────────────────────────


# Pi 1.12.0's openai-codex and openai catalogs. Only the latter takes a user-selected subset.
CODEX_MODELS = (
    "gpt-6.3-astra", "gpt-6.2-sol", "gpt-6.2-astra", "gpt-6.1-terra", "gpt-6.1-sol", "gpt-6-sol", "gpt-6-luna", "gpt-6-astra", "gpt-5.6-terra", "gpt-5.6-sol", "gpt-5.6-luna",
)
API_MODELS = {
    *CODEX_MODELS, "chat-latest", "gpt-4.1", "gpt-4.1-mini", "gpt-4o", "gpt-4o-2024-08-06", "gpt-4o-2024-11-20", "gpt-4o-mini", "gpt-5.1", "gpt-5.2", "gpt-5.2-pro", "gpt-5.3-codex", "gpt-5.4", "gpt-5.4-mini", "gpt-5.4-nano", "gpt-5.4-pro", "gpt-5.5", "gpt-5.5-pro", "gpt-5.6-cyber", "gpt-6-cyber", "gpt-daybreak-blue-latest", "gpt-daybreak-red-latest",
    "gpt-6-astra-healthcare", "gpt-6-luna-healthcare", "gpt-6.1-sol-healthcare", "gpt-6.1-terra-healthcare", "gpt-6.2-astra-healthcare", "gpt-6.2-sol-healthcare", "gpt-6.3-astra-healthcare",
}
AGENTS = "agents"
CATALOG = "agents.json"
PENDING = "pending.json"


@contextlib.contextmanager
def _agent_files(chat_fd):
    """Serialize host changes with the gateway's token refresh. Only the agents subfolder is shared with the gateway."""
    import fcntl

    try:
        with contextlib.ExitStack() as stack:
            credential = _subfolder(chat_fd, CREDENTIAL_NAME, CREDENTIAL_NAME, create=True)
            stack.callback(os.close, credential)
            agents = _subfolder(credential, AGENTS, AGENTS, create=True)
            stack.callback(os.close, agents)
            fcntl.flock(agents, fcntl.LOCK_EX)
            prompt = _prompt_folder(chat_fd, create=True)
            stack.callback(os.close, prompt)
            yield credential, agents, prompt
    except (OSError, ValueError, KeyError, TypeError, RecursionError, files.BrokerFileError):
        raise Refused("Could not update chat connections. Check the settings and try again") from None


def _write_json(folder, name, data):
    files.replace_file(folder, name, json.dumps(data).encode())


def _read_json(folder, name):
    raw = files.read_file(folder, name, CONFIG_MAX_BYTES)
    if raw is None:
        return None
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError
    return data


def _present(folder, name):
    fd = files.open_file(folder, name, os.O_RDONLY)
    if fd is None:
        return False
    os.close(fd)
    return True


def _seed_legacy(credential, agents, settings):
    """Import only the credential bound to the old setup. Never replace an active connection on restart."""
    backend = settings.get("backend")
    if backend == CLAUDE_CODE:
        name, fields = "claude.json", {}
    elif backend == OPENAI_COMPATIBLE and "upstream" in settings and "model" in settings:
        name, fields = "compatible.json", {"upstream": settings["upstream"], "model": settings["model"]}
    else:
        return
    if not _present(agents, name):
        token = files.read_file(credential, TOKEN_NAME, SECRET_MAX)
        if token is not None:
            _write_json(agents, name, {**fields, "token": check_secret(token.decode("ascii"))})


def _api_models(models):
    if not isinstance(models, list) or not 1 <= len(models) <= 16 or not set(models) <= API_MODELS or len(set(models)) != len(models):
        raise Refused("Choose 1 to 16 distinct OpenAI models supported by Pi")
    return models


def _publish(agents, prompt, settings):
    """Publish only model names, never tokens or account data. Keep a compatible endpoint even if setup chose another initial agent."""
    models = list(CLAUDE_MODELS) if _present(agents, "claude.json") else []
    if _present(agents, "codex.json"):
        models.extend(f"codex:{name}" for name in CODEX_MODELS)
    api = _read_json(agents, "api.json")
    if api is not None:
        models.extend(f"api:{name}" for name in _api_models(api["models"]))
    compatible = _read_json(agents, "compatible.json")
    if compatible is not None:
        if settings["backend"] == OPENAI_COMPATIBLE and (settings["model"] != compatible["model"] or settings["upstream"] != compatible["upstream"]):
            raise Refused("The compatible endpoint has changed. Set it up again with a new key")
        settings["compatible"] = {"model": parse_model(compatible["model"]), "upstream": parse_upstream(compatible["upstream"])}
        models.append("compatible:" + settings["compatible"]["model"])
    default = {CLAUDE_CODE: "sonnet", OPENAI_COMPATIBLE: "compatible:" + settings.get("model", ""), PI: "codex:" + CODEX_MODELS[0]}[settings["backend"]]
    _write_json(prompt, CATALOG, {"models": models, "default": default if default in models else next(iter(models), None)})


def connection_setting(root):
    """Read the host's public catalog and pending login link, never the gateway credentials or a sandbox reply."""
    status = {"claude": False, "codex": False, "api": False, "models": [], "login_url": None}
    try:
        with _chat_folder(root, create=False) as chat_fd, contextlib.ExitStack() as stack:
            if chat_fd is None:
                return status
            prompt = _prompt_folder(chat_fd, create=False)
            if prompt is not None:
                stack.callback(os.close, prompt)
                catalog = _read_json(prompt, CATALOG)
                if catalog is not None:
                    models = catalog["models"]
                    if not isinstance(models, list) or len(models) > 64 or not all(isinstance(m, str) and 1 <= len(m) <= 211 and _VISIBLE.fullmatch(m) for m in models):
                        raise ValueError
                    status.update(models=models, claude="sonnet" in models, codex=any(m.startswith("codex:") for m in models), api=any(m.startswith("api:") for m in models))
            credential = _subfolder(chat_fd, CREDENTIAL_NAME, CREDENTIAL_NAME, create=False)
            if credential is not None:
                stack.callback(os.close, credential)
                pending = _read_json(credential, PENDING)
                if pending and pending["pending"]["expires"] > time.time() and isinstance(pending["url"], str) and pending["url"].startswith("https://auth.openai.com/"):
                    status["login_url"] = pending["url"]
    except (Refused, OSError, ValueError, TypeError, KeyError, RecursionError):
        pass
    return status


def connect(root, operation, secret, models):
    """Change one provider under the same lock as refresh. Only the host sees the pending authorization verifier."""
    if operation not in ("login", "finish", "api", "claude", "remove-codex", "remove-api", "remove-claude") or (secret is not None) != (operation in ("finish", "api", "claude")) or (models is not None) != (operation == "api"):
        raise Refused("Check the fields for this connection")
    if secret is not None:
        secret = check_secret(secret)
    if models is not None:
        models = _api_models(models.split())
    with _chat_folder(root, create=False) as chat_fd:
        if chat_fd is None:
            raise Refused("Chat is not set up")
        with _agent_files(chat_fd) as (credential, agents, prompt):
            settings = _previous(chat_fd)
            if "backend" not in settings:
                raise Refused("Chat is not set up")
            _seed_legacy(credential, agents, settings)
            if operation in ("login", "finish"):
                from social_data_pipeline.gateway import codex

                try:
                    if operation == "login":
                        url, pending = codex.begin()
                        _write_json(credential, PENDING, {"url": url, "pending": pending})
                    else:
                        pending = _read_json(credential, PENDING)
                        if not pending:
                            raise ValueError
                        auth = codex.finish(pending["pending"], secret)
                        _write_json(agents, "codex.json", {"auth": auth, "models": CODEX_MODELS})
                        _remove(credential, PENDING, PENDING, folder=False)
                except ValueError:
                    raise Refused("ChatGPT sign-in failed. Start sign-in again") from None
            elif operation == "api":
                _write_json(agents, "api.json", {"token": secret, "models": models})
            elif operation == "claude":
                if settings["backend"] == CLAUDE_CODE:
                    files.replace_file(credential, TOKEN_NAME, secret.encode("ascii"))
                _write_json(agents, "claude.json", {"token": secret})
            else:
                if operation == "remove-claude" and settings["backend"] == CLAUDE_CODE:
                    _remove(credential, TOKEN_NAME, TOKEN_PATH, folder=False)
                if operation == "remove-codex":
                    _remove(credential, PENDING, PENDING, folder=False)
                name = operation.removeprefix("remove-") + ".json"
                _remove(agents, name, name, folder=False)
            _publish(agents, prompt, settings)


def _check_root(root):
    if "," in root or "\n" in root:
        raise Refused("the deployment folder's path holds a comma or a line break, which Docker's mount option cannot take: move the deployment")


def _ask_valid(ask, parse, *arguments, **keywords):
    """Ask until the answer passes `parse`; a refusal is printed and the question asked again."""
    while True:
        answer = ask(*arguments, **keywords)
        try:
            return parse(answer)
        except Refused as refusal:
            print(f"    {refusal.message}.")


def _build_images(root, after_failure):
    """Build both images (`build_arguments`), Docker's output printed as it comes; at a release (`images.image_tag` is a version) pull each published image and tag it with its local name instead, building only when that fails. Raises Refused, ending with `after_failure`, at the first image that could not be built."""
    tag = images.image_tag(root)
    for image, arguments in zip((GATEWAY_IMAGE, SANDBOX_IMAGE), build_arguments(root)):
        if images.fetch(_docker, image, tag):
            continue
        print(f"\n  Building the image {image} ...", flush=True)
        built = _docker(arguments, capture=False, timeout=3600)
        if built.returncode != 0:
            raise Refused(f"the image {image} could not be built (see Docker's output above). {after_failure}")


def _setup(root, ask, ask_choice, ask_bool, ask_secret):
    """`ask_secret(prompt, tag)` asks without echo. The secret is checked, written to its file and dropped; it reaches no output, no argument list and no environment."""
    _check_root(root)
    with _chat_folder(root, create=False) as chat_fd:
        _sweep_token_leftovers(chat_fd)
        previous = _previous(chat_fd)
        stored = _token_present(chat_fd)

    print()
    backend = ask_choice(f"Back end of the chat ({CLAUDE_CODE}: {BACKEND_TEXT[CLAUDE_CODE]}; {OPENAI_COMPATIBLE}: {BACKEND_TEXT[OPENAI_COMPATIBLE]} such as OpenRouter; {PI}: {BACKEND_TEXT[PI]})", list(BACKENDS), default=previous.get("backend", CLAUDE_CODE), tag="chat_backend")
    upstream = model = None
    if backend == CLAUDE_CODE:
        print("  The token comes from running `claude setup-token` on a machine where you are logged in to Claude Code.")
        print("  This uses YOUR Claude subscription, under the vendor's terms for it.")
        secret_prompt = "Claude Code token (not shown as you type)"
    elif backend == OPENAI_COMPATIBLE:
        upstream = _ask_valid(ask, parse_upstream, "Address of the endpoint (https)", previous.get("upstream", DEFAULT_UPSTREAM), tag="chat_upstream")
        model = _ask_valid(ask, parse_model, "Model name", previous.get("model"), tag="chat_model")
        secret_prompt = "API key of the endpoint (not shown as you type)"
    secret = None
    if stored and backend == OPENAI_COMPATIBLE and previous.get("backend") == backend and previous.get("upstream") != upstream:
        print("  The endpoint has changed: a new secret is needed.")
        stored = False
    if stored and backend != PI and previous.get("backend") != backend:
        if previous.get("backend") is None:
            print("  The stored credential's back end is not known (the settings are missing or cannot be read): a new secret is needed.")
        else:
            print(f"  The stored credential is for the back end {previous['backend']}, which does not work with {backend}: a new secret is needed.")
        stored = False
    if backend != PI and (not stored or ask_bool(f"A credential is stored ({TOKEN_PATH}). Replace it?", default=False, tag="chat_replace_credential")):
        secret = check_secret(ask_secret(secret_prompt, "chat_secret"))
    cap = _ask_valid(ask, parse_cap, f"Soft cap of the chats' work folder in GiB (1-{CAP_MAX_GIB})", previous.get("work_cap_gib", DEFAULT_CAP_GIB), tag="chat_work_cap")

    replaced = secret is not None
    with _chat_folder(root, create=True) as chat_fd:
        for name in SUBFOLDERS:
            os.close(_subfolder(chat_fd, name, os.path.join(CHAT_FOLDER, name), create=True))
        with _agent_files(chat_fd) as (credential, agents, prompt):
            if previous != _previous(chat_fd):
                raise Refused("Chat settings changed during setup. Start setup again")
            if previous.get("backend") != backend or secret is None:
                _seed_legacy(credential, agents, previous)
            if backend == OPENAI_COMPATIBLE and secret is None:
                existing = _read_json(agents, "compatible.json")
                if not existing or existing["upstream"] != upstream:
                    raise Refused("The stored key belongs to a different endpoint. Supply a new key")
                if existing["model"] != model:
                    existing["model"] = model
                    _write_json(agents, "compatible.json", existing)
            # Never leave a previous token bound to a different endpoint, even if a write fails halfway through setup.
            if secret is not None or backend == PI:
                _remove(credential, TOKEN_NAME, TOKEN_PATH, folder=False)
            files.replace_file(chat_fd, CONFIG_NAME, config_payload(backend, upstream, model, cap, previous))
            if secret is not None:
                files.replace_file(credential, TOKEN_NAME, secret.encode("ascii"))
            if backend == OPENAI_COMPATIBLE and secret is not None:
                _write_json(agents, "compatible.json", {"upstream": upstream, "model": model, "token": secret})
            elif backend == CLAUDE_CODE and secret is not None:
                _write_json(agents, "claude.json", {"token": secret})
            secret = None
            _publish(agents, prompt, _previous(chat_fd))

    _build_images(root, "The settings are saved: run `python sdp.py chat setup` again")

    print()
    print(f"  Back end: {backend} ({BACKEND_TEXT[backend]})")
    if backend == OPENAI_COMPATIBLE:
        print(f"  Address: {upstream}")
        print(f"  Model: {model}")
    print(f"  Soft cap of the work folder: {cap} GiB")
    if backend != PI:
        print(f"  Credential: {'saved' if replaced else 'kept'} in {TOKEN_PATH}, readable by you only")
    print(f"  {NOT_STARTED}")
    print(f"  {CHAT_WINDOW}")
    return 0


def cmd_setup(root):
    """`sdp chat setup`: ask the back end, its address and model (an OpenAI-compatible one), the secret (without echo) and the work folder's soft cap; write the settings and the credential; build both images. Exit code 0, or 1 with one line."""
    from getpass import getpass

    from social_data_pipeline.setup.utils import ask, ask_bool, ask_choice

    def ask_secret(prompt, tag):
        prefix = f"[{tag}] " if tag and os.environ.get("SDP_TAGGED_MODE") else ""
        return getpass(f"  {prefix}{prompt}: ")

    try:
        return _setup(os.fspath(root), ask, ask_choice, ask_bool, ask_secret)
    except Refused as refusal:
        print(f"  Error: {refusal.message}")
        return 1


# ── unsetup ─────────────────────────────────────────────────────────────────


_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
# How many times a folder is listed again after its names ran out, to catch entries made meanwhile; beyond that it is left as "kept changing".
RELIST_PASSES = 3


def _enter(parent_fd, name, info):
    """Open the folder `name` of `parent_fd` (whose `lstat` is `info`, a folder of ours) to empty it: it is given mode 0700 first without following a link (so a folder of mode 000 or 0500 can be listed and emptied), then opened without following a link and checked to be the same folder. None when it changed in between (a link swapped in: the change of mode can then fail with ValueError or NotImplementedError rather than OSError) or cannot be opened."""
    try:
        os.chmod(name, FOLDER_MODE, dir_fd=parent_fd, follow_symlinks=False)
        fd = os.open(name, _DIRECTORY_FLAGS, dir_fd=parent_fd)
    except (OSError, ValueError, NotImplementedError):
        return None
    opened = os.fstat(fd)
    if (opened.st_dev, opened.st_ino) != (info.st_dev, info.st_ino):
        os.close(fd)
        return None
    return fd


class _Frame:
    """A folder of the walk: its identity, its name in the folder above, the names still to look at, the names left in it on purpose, how often it was listed again."""

    def __init__(self, info, name, names):
        self.identity = (info.st_dev, info.st_ino)
        self.name = name
        self.names = names
        self.kept = set()
        self.passes = 0


def _remove_tree(parent_fd, name, shown):
    """Remove the folder `name` of `parent_fd` and everything in it, without recursion and without following a link: one descriptor at a time, each step relative to the folder above; the rest of each folder's listing waits on a stack of name lists, so every name is read about once; a file, a FIFO, a socket or a link is unlinked and never opened; each folder is made 0700 before it is listed; the way back up is `..` of the folder emptied, checked against the folder it came from. Not entered, and left: a folder on another file system, one of another user, one that changed between its look and its opening, one that kept changing (listed again more than `RELIST_PASSES` times). Raises Refused naming how many entries were left, or when the tree moved under the walk."""
    top = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    fd = _enter(parent_fd, name, top)
    if fd is None:
        raise Refused(f"{shown} changed while it was removed: it was left as it is")
    left = 0
    try:
        stack = [_Frame(top, name, os.listdir(fd))]
        while stack:
            frame = stack[-1]
            if frame.names:
                entry = frame.names.pop()
                try:
                    info = os.stat(entry, dir_fd=fd, follow_symlinks=False)
                    if not stat.S_ISDIR(info.st_mode):
                        os.unlink(entry, dir_fd=fd)
                        continue
                except FileNotFoundError:
                    continue
                child = _enter(fd, entry, info) if info.st_dev == top.st_dev and info.st_uid == os.geteuid() else None
                if child is None:
                    frame.kept.add(entry)
                    left += 1
                    continue
                os.close(fd)
                fd = child
                stack.append(_Frame(info, entry, os.listdir(fd)))
                continue
            again = [entry for entry in os.listdir(fd) if entry not in frame.kept]
            if again:
                if frame.passes < RELIST_PASSES:
                    frame.passes += 1
                    frame.names = again
                    continue
                frame.kept.update(again)
                left += len(again)
            stack.pop()
            if not stack:
                break
            up = os.open("..", _DIRECTORY_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = up
            if (os.fstat(fd).st_dev, os.fstat(fd).st_ino) != stack[-1].identity:
                raise Refused(f"{shown} moved while it was removed: what is left was left as it is")
            if frame.kept:
                stack[-1].kept.add(frame.name)
                continue
            try:
                os.rmdir(frame.name, dir_fd=fd)
            except FileNotFoundError:
                pass
            except OSError:
                stack[-1].kept.add(frame.name)
                left += 1
    finally:
        os.close(fd)
    if left:
        raise Refused(f"{shown}: {left} {'entry' if left == 1 else 'entries'} could not be removed (on another file system, of another user, or changing while it was removed) and were left as they are")
    os.rmdir(name, dir_fd=parent_fd)


def _remove(parent_fd, name, shown, *, folder):
    """Remove the file or the folder `name` of the folder `parent_fd` without following a link (a folder by `_remove_tree`). Returns True when it was removed, False when there was none. Raises Refused for a link or the wrong kind in its place, or one of another user, which are left as they are."""
    try:
        info = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        return False
    kind_ok = stat.S_ISDIR(info.st_mode) if folder else stat.S_ISREG(info.st_mode)
    if not kind_ok or info.st_uid != os.geteuid():
        raise Refused(f"{shown} is a link, not a {'folder' if folder else 'file'} or not yours: it was left as it is")
    try:
        if folder:
            _remove_tree(parent_fd, name, shown)
        else:
            os.unlink(name, dir_fd=parent_fd)
    except OSError:
        raise Refused(f"{shown} could not be removed") from None
    return True


def cmd_unsetup(root, confirm, confirm_work):
    """`sdp chat unsetup`: say what is removed; after `confirm()` says yes, refuse while a container of the chat exists for this deployment (exit code 1, nothing removed); else remove the two images, `config.json`, `credential/`, `socket/`, `gateway/` and `claude-code/` (the installed Claude Code) of `.sdp/chat`; `work/` (all chats and their files) only when `confirm_work()` also says yes; `prompt/` without a word when it is empty (a saved starting prompt stays); leftover temporary files beside `config.json`; `.sdp/chat` itself when it is then empty (else one line says how many other entries stayed). A missing piece is not an error. Exit code 0, or 1 when something could not be removed."""
    root = os.fspath(root)
    print(f"  This removes the images {GATEWAY_IMAGE} and {SANDBOX_IMAGE}, the chat's settings and credential, and the installed Claude Code ({CHAT_FOLDER}: {CONFIG_NAME}, {CREDENTIAL_NAME}/, {SOCKET_NAME}/, {GATEWAY_NAME}/, {CLAUDE_CODE_NAME}/).")
    if not confirm():
        print("  Nothing was removed.")
        return 0
    try:
        present = [name for name in CONTAINERS if _ours(_state(name), root)]
    except Refused as refusal:
        print(f"  Error: {refusal.message}: nothing was removed")
        return 1
    if present:
        print(f"  Error: the chat's container {' and '.join(present)} exists: stop it first: python sdp.py chat stop")
        return 1
    with_work = confirm_work()
    failed = False
    for image in (GATEWAY_IMAGE, SANDBOX_IMAGE):
        try:
            result = _docker(["docker", "image", "rm", image])
        except Refused as refusal:
            print(f"  Error: the image {image} could not be removed: {refusal.message}")
            failed = True
            continue
        if result.returncode == 0:
            print(f"  Removed the image {image}.")
        elif "no such image" in _last_line(result).lower():
            print(f"  There was no image {image}.")
        else:
            failed = True
            print(f"  Error: the image {image} could not be removed: {_last_line(result)}")
    names = [(CONFIG_NAME, False), (CREDENTIAL_NAME, True), (SOCKET_NAME, True), (GATEWAY_NAME, True), (CLAUDE_CODE_NAME, True)] + ([(WORK_NAME, True)] if with_work else [])
    try:
        with files.folder(os.path.join(root, STATE_FOLDER)) as state_fd:
            chat_fd = None if state_fd is None else _subfolder(state_fd, CHAT_NAME, CHAT_FOLDER, create=False)
            if chat_fd is None:
                print(f"  There was no {CHAT_FOLDER} to remove.")
                return 1 if failed else 0
            try:
                for name, folder in names:
                    shown = os.path.join(CHAT_FOLDER, name)
                    try:
                        if _remove(chat_fd, name, shown, folder=folder):
                            print(f"  Removed {shown}.")
                    except Refused as refusal:
                        print(f"  Error: {refusal.message}")
                        failed = True
                if _sweep(chat_fd, _CONFIG_LEFTOVER):
                    print(f"  Removed leftover temporary files of an interrupted setup in {CHAT_FOLDER}.")
                try:
                    prompt = _prompt_folder(chat_fd, create=False)
                    if prompt is not None:
                        try:
                            _remove(prompt, CATALOG, CATALOG, folder=False)
                        finally:
                            os.close(prompt)
                except Refused as refusal:
                    print(f"  Error: {refusal.message}")
                    failed = True
                # The folder of the saved starting prompt goes only when it is empty (no prompt was saved): a saved prompt stays, like the chats.
                with contextlib.suppress(OSError):
                    os.rmdir(PROMPT_NAME, dir_fd=chat_fd)
                left = os.listdir(chat_fd)
            finally:
                os.close(chat_fd)
            if not left:
                os.rmdir(CHAT_NAME, dir_fd=state_fd)
                print(f"  Removed {CHAT_FOLDER}.")
            else:
                if WORK_NAME in left and not with_work:
                    print(f"  Kept {os.path.join(CHAT_FOLDER, WORK_NAME)} (the chats and their files).")
                others = len([entry for entry in left if entry != WORK_NAME or with_work])
                if others:
                    print(f"  {CHAT_FOLDER} was not removed: {others} other {'entry' if others == 1 else 'entries'} stayed in it.")
    except files.BrokerFileError:
        print(f"  Error: {STATE_FOLDER} is a link or not a folder of yours: {CHAT_FOLDER} was left as it is")
        failed = True
    except Refused as refusal:
        print(f"  Error: {refusal.message}")
        failed = True
    except OSError:
        print(f"  Error: {CHAT_FOLDER} could not be removed")
        failed = True
    return 1 if failed else 0


# ── start, stop, status ─────────────────────────────────────────────────────


GATEWAY_CONTAINER = "sdp-gateway"
SANDBOX_CONTAINER = "sdp-sandbox"
CONTAINERS = (GATEWAY_CONTAINER, SANDBOX_CONTAINER)
NETWORK = "sdp-chat"
UP_NETWORK = "sdp-chat-up"
NETWORKS = (NETWORK, UP_NETWORK)
ROOT_LABEL = "sdp.chat.root"
GATEWAY_NAME = "gateway"
GATEWAY_FOLDER = os.path.join(CHAT_FOLDER, GATEWAY_NAME)
GATEWAY_MOUNT = "/run/sdp-gateway"
CREDENTIAL_MOUNT = "/run/sdp-credential"
WORK_MOUNT = "/work"
SOCKET_MOUNT = "/run/sdp-chat"
# The runner's default folder of the saved starting prompt (`chat.runner.PROMPT_DEFAULT`); Docker makes the mount point in the read-only root.
PROMPT_MOUNT = "/run/sdp-chat-prompt"
CLAUDE_CODE_MOUNT = chat_claude.INSTALL_FOLDER
GATEWAY_ENV = "SDP_CHAT_GATEWAY"
MODEL_PORT = 8080
# How long `start` waits for the gateway to say that every listener listens.
GATEWAY_WAIT_SECONDS = 15
LOG_TAIL_LINES = 20
# The compose project of the deployment (`name:` of docker-compose.yml) and the labels Compose gives its containers.
COMPOSE_PROJECT = "sdp"
PROJECT_LABEL = "com.docker.compose.project"
SERVICE_LABEL = "com.docker.compose.service"
WORKING_DIR_LABEL = "com.docker.compose.project.working_dir"
ONEOFF_LABEL = "com.docker.compose.oneoff"
# One line per container: its id, its working folder label and its service label, each a JSON string, so that no label value can forge a second line or a field.
COMPOSE_FORMAT = '[{{json .ID}},{{json (.Label "com.docker.compose.project.working_dir")}},{{json (.Label "com.docker.compose.service")}}]'
# The word `key_template` prints when the key is set.
KEY_SET = "read-only-user-set"
# The `anthropic-beta` values the gateway lets through for Claude Code, measured from the requests of Claude Code 2.1.328 (CLAUDE_CODE_VERSION, the tested version); another installed version may need this list measured again (the gateway drops a value that is not here).
BETA_ALLOWED = (
    "claude-code-20250219",
    "oauth-2025-04-20",
    "interleaved-thinking-2025-05-14",
    "context-management-2025-06-27",
    "per-turn-control-2026-07-01",
    "mid-conversation-tool-changes-2026-07-01",
    "thinking-token-count-2026-05-13",
    "effort-2025-11-24",
    "thinking-display-updates-2026-08-18",
    "extended-cache-ttl-2025-04-11",
)
# The model ids Claude Code 2.1.328 (CLAUDE_CODE_VERSION, the tested version) sends for each of the models a chat may be given (`CLAUDE_MODELS`, the runner's allow-list): measured with the pinned binary against a stand-in API, with the runner's own command line plus `--model` (`opus` sent `claude-opus-5-5`, `sonnet` `claude-sonnet-5-5`, `haiku` `claude-haiku-5-5`; without `--model` it sent `claude-sonnet-5-5`, and no other model was named in any request). The gateway forwards no other model; another installed version may send another id, which the gateway then refuses.
CLAUDE_MODEL_IDS = {"opus": "claude-opus-5-5", "sonnet": "claude-sonnet-5-5", "haiku": "claude-haiku-5-5"}
WALK_LIMIT = 1_000_000
# The IPv4 gateway mode that leaves this machine without an address on `sdp-chat` (measured on Docker 29.5.3: the bridge then has no IPv4 address and the network's IPAM config no gateway; containers on it still reach each other).
ISOLATED_OPTION = "com.docker.network.bridge.gateway_mode_ipv4=isolated"
NEWER_DOCKER = "This Docker cannot keep the machine itself off the chat's network; a newer Docker is needed"
SETUP_FIRST = "  Set it up first: python sdp.py chat setup"
NOT_RUNNING = "its MCP server does not run"
NO_READER = "its MCP server is not on a read-only user"
# The query scheduler (compose service `jobs`): the assistant's endpoint behind a secret that `start` keeps in the scheduler's control folder and copies into the gateway's folder.
JOBS_SERVICE = "jobs"
QUEUE_ALIAS = "sdp-chat-jobs"
QUEUE_PORT = 8004
QUEUE_PATHS = ("/assistant/mcp", "/assistant/results/")
QUEUE_ENV = "SDP_CHAT_QUEUE"
QUEUE_SECRET_NAME = "assistant.secret"
JOBS_CONTROL = os.path.join("data", "jobs", "control")
QUEUE_SECRET_PATH = os.path.join(JOBS_CONTROL, QUEUE_SECRET_NAME)
QUEUE_SECRET_MAX = 256
_QUEUE_SECRET = re.compile(r"[0-9a-f]{64,256}")
DEFAULT_JOBS_PORT = 8050
ENV_MAX_BYTES = 1024 * 1024
# The query time limit of the chat's copies of the MongoDB and StarRocks MCP servers: the key of the deployment's `.env` (the compose file gives it to the copies as MCP_QUERY_TIMEOUT_SECONDS), its default and bound, and the sandbox's environment entry for it.
QUERY_KEY = "CHAT_QUERY_TIMEOUT_SECONDS"
DEFAULT_QUERY_SECONDS = 90
QUERY_SECONDS_MAX = 3600
QUERY_ENV = "SDP_CHAT_QUERY_SECONDS"
# The switch of generated chat titles: the key of the deployment's `.env` (absent or empty: on), its two values, and the sandbox's environment entry for it, which the runner reads at its start.
AUTO_TITLE_KEY = "CHAT_AUTO_TITLE"
AUTO_TITLE_VALUES = ("on", "off")
AUTO_TITLE_ENV = "SDP_CHAT_AUTO_TITLE"
# How long `start` lets Compose wait for a copy to run.
COPY_WAIT_SECONDS = 60
# The label the mongo and starrocks MCP Dockerfiles give an image that honours the query time limit (an image built before it ignores the limit silently).
QUERY_LABEL = "sdp.query-limit"
DATABASE_FIX = "To give the chat a database: set it up with authentication and a read-only user (python sdp.py db setup), set up its MCP server (python sdp.py db setup-mcp) and start it (python sdp.py db start); then run python sdp.py chat start again."


@dataclass(frozen=True)
class Database:
    """An MCP service of the compose file: the database's name, the service, the environment key of its read-only user (set by `db setup-mcp` when the database has one), the gateway's port for it, the server's own port and the paths it serves, and the compose service of the chat's own copy of the server with the query time limit ("" for none: the chat then uses the shared server)."""

    name: str
    service: str
    key: str
    port: int
    server_port: int
    paths: tuple
    chat_service: str = ""

    @property
    def alias(self):
        return f"sdp-chat-{self.name}-mcp"

    @property
    def chat_profile(self):
        return self.chat_service.replace("-", "_")

    def image(self, tag):
        """The image of the shared service at the tag `tag` (`images.image_tag`), as `docker-compose.yml` names it, which the chat's copy runs."""
        return images.published(f"sdp-{self.service}", tag)


DATABASES = (
    Database("postgres", "postgres-mcp", "POSTGRES_MCP_USER", 8001, 8000, ("/sse", "/messages/")),
    Database("mongo", "mongo-mcp", "MCP_MONGODB_USER", 8002, 3000, ("/mcp",), "chat-mongo-mcp"),
    Database("starrocks", "starrocks-mcp", "STARROCKS_MCP_USER", 8003, 9000, ("/mcp",), "chat-starrocks-mcp"),
)


def key_template(key):
    """The `docker container inspect` template that prints `KEY_SET` when the container's environment has the entry `key` with a value that is not empty, and nothing else: the environment holds the database's passwords, so it is walked inside Docker and no entry is printed."""
    return '{{range .Config.Env}}{{if and (ne . "%s=") (eq (index (split . "=") 0) "%s")}}%s{{end}}{{end}}' % (key, key, KEY_SET)


def compose_listing(service, every=False):
    """The `docker ps` argument list of the running containers of the compose service `service` of the project `sdp` (one-off `compose run` containers left out); with `every`, those in any state."""
    return ["docker", "ps", *(["-a"] if every else []), "--no-trunc", "--filter", f"label={PROJECT_LABEL}={COMPOSE_PROJECT}", "--filter", f"label={SERVICE_LABEL}={service}", "--filter", f"label={ONEOFF_LABEL}=False", "--format", COMPOSE_FORMAT]


def compose_containers(output, root):
    """The (container id, service) of the lines of `output` (as `COMPOSE_FORMAT` prints them) whose working folder is an absolute path that resolves to the deployment folder `root`; any other line is passed over."""
    here = os.path.realpath(root)
    found = []
    for line in output.splitlines():
        try:
            fields = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if not isinstance(fields, list) or len(fields) != 3 or not all(isinstance(item, str) for item in fields):
            continue
        container, folder, service = fields
        if re.fullmatch(r"[0-9a-f]{64}", container) and os.path.isabs(folder) and os.path.realpath(folder) == here:
            found.append((container, service))
    return found


def copy_arguments(root, db):
    """The `docker compose` argument list that starts the chat's copy of the MCP server of `db` (its compose service `db.chat_service`) in the deployment folder `root`: the database's profile with the copy's own (Compose checks the copy's `depends_on`), not its dependencies (the database runs: its shared server does), and waits until it runs (a copy whose entrypoint refuses fails the call)."""
    return ["docker", "compose", "--project-directory", root, "--profile", db.name, "--profile", db.chat_profile, "up", "--detach", "--no-deps", "--wait", "--wait-timeout", str(COPY_WAIT_SECONDS), db.chat_service]


def gateway_address(subnet, network_gateway=""):
    """The gateway container's address on `sdp-chat`: the second host address of the IPv4 subnet `subnet`, or the third when the second is the network's own gateway `network_gateway` (`sdp-chat` is made without one, so it is empty; a network with one is still given an address beside it). Raises Refused for anything but an IPv4 subnet with room for it."""
    try:
        network = ipaddress.IPv4Network(subnet)
    except ValueError:
        raise Refused(f"the network {NETWORK} has no IPv4 subnet: remove it with `docker network rm {NETWORK}` and start again") from None
    for offset in (2, 3):
        if offset < network.num_addresses - 1 and str(network.network_address + offset) != network_gateway:
            return str(network.network_address + offset)
    raise Refused(f"the subnet of the network {NETWORK} has no room for the gateway: remove it with `docker network rm {NETWORK}` and start again")


def gateway_config(listen, settings, databases, queue_port=None):
    """Model listeners use separate credentials. The optional compatible route is fixed to its configured upstream and model."""
    listeners = [
        {"port": MODEL_PORT, "kind": gateway_table.MODEL_ANTHROPIC, "beta_allowed": list(BETA_ALLOWED), "tool_types_allowed": [], "models": [CLAUDE_MODEL_IDS[name] for name in CLAUDE_MODELS]},
        {"port": 8081, "kind": "codex"},
        {"port": 8082, "kind": "openai-responses"},
    ]
    compatible = settings if settings["backend"] == OPENAI_COMPATIBLE else settings.get("compatible")
    if compatible:
        listeners.append({"port": 8083, "kind": gateway_table.MODEL_OPENAI, "upstream": compatible["upstream"], "model": compatible["model"]})
    listeners.extend({"port": db.port, "kind": gateway_table.MCP, "upstream": f"http://{db.alias}:{db.server_port}", "paths": list(db.paths)} for db in databases)
    if queue_port is not None:
        listeners.append({"port": QUEUE_PORT, "kind": gateway_table.MCP, "upstream": f"http://{QUEUE_ALIAS}:{queue_port}", "paths": list(QUEUE_PATHS), "secret_file": f"{GATEWAY_MOUNT}/{QUEUE_SECRET_NAME}"})
    return {"listen": listen, "agents_dir": f"{CREDENTIAL_MOUNT}/{AGENTS}", "listeners": listeners}


def _confined(name, root, uid, gid):
    return [
        "docker", "create", "--name", name, "--label", f"{ROOT_LABEL}={root}", "--restart", "no",
        "--user", f"{uid}:{gid}", "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
    ]


def gateway_arguments(root, uid, gid, address):
    """The `docker create` argument list of the gateway: on `sdp-chat` at `address` (it is connected to `sdp-chat-up` before it starts), its config folder read-only and only the agents folder writable for token refresh, no published port, no environment."""
    return [
        *_confined(GATEWAY_CONTAINER, root, uid, gid),
        "--pids-limit", "128", "--memory", "256m", "--tmpfs", "/tmp:rw,noexec,nosuid,nodev,size=16m",
        "--network", NETWORK, "--ip", address,
        "--mount", f"type=bind,source={os.path.join(root, GATEWAY_FOLDER)},target={GATEWAY_MOUNT},readonly",
        "--mount", f"type=bind,source={os.path.join(root, CHAT_FOLDER, CREDENTIAL_NAME, AGENTS)},target={CREDENTIAL_MOUNT}/{AGENTS}",
        GATEWAY_IMAGE,
    ]


def sandbox_arguments(root, uid, gid, address, backend, databases, cap, model=None, queue=False, query_seconds=None, auto_title=True, legacy_model=None):
    """The `docker create` argument list of the sandbox: on `sdp-chat` only, the work folder and the chat's socket folder mounted read-write, the folder of the saved starting prompt (`.sdp/chat/prompt`, the folder and not its file, so a replaced file is seen at once) read-only at PROMPT_MOUNT, the folder of the installed Claude Code (`.sdp/chat/claude-code`, likewise the folder, so an install is used from the next turn on; the container runs as the operator's uid, which owns it) read-only at CLAUDE_CODE_MOUNT, and nothing else, no published port; its environment is the gateway's address, `HOME`, and for the runner the back end, the names of the attached databases (`databases`), the work folder's soft cap in GiB, for `openai-compatible` the model's name (`model`), the models a chat may be given (`SDP_CHAT_MODELS`: `CLAUDE_MODELS`, or the one model of an OpenAI-compatible back end), with `queue` `SDP_CHAT_QUEUE=1` (the gateway's port 8004 reaches the query scheduler) with `query_seconds` `SDP_CHAT_QUERY_SECONDS` (the query time limit of the chat's MongoDB and StarRocks servers), and always `SDP_CHAT_AUTO_TITLE` (`on` or `off` from `auto_title`: whether a new chat gets a title made by the model), none of them a secret. Docker's init runs as its first process, so that what a turn's processes leave behind is reaped."""
    return [
        *_confined(SANDBOX_CONTAINER, root, uid, gid),
        "--init", "--pids-limit", "512", "--memory", "4g", "--tmpfs", "/tmp:rw,nosuid,nodev,size=1g",
        "--network", NETWORK,
        "--mount", f"type=bind,source={os.path.join(root, CHAT_FOLDER, WORK_NAME)},target={WORK_MOUNT}",
        "--mount", f"type=bind,source={os.path.join(root, CHAT_FOLDER, SOCKET_NAME)},target={SOCKET_MOUNT}",
        "--mount", f"type=bind,source={os.path.join(root, PROMPT_FOLDER)},target={PROMPT_MOUNT},readonly",
        "--mount", f"type=bind,source={os.path.join(root, CLAUDE_CODE_FOLDER)},target={CLAUDE_CODE_MOUNT},readonly",
        "-e", "SDP_CHAT_AGENTS=1",
        *(["-e", f"SDP_CHAT_LEGACY_MODEL={legacy_model}"] if legacy_model is not None else []),
        "-e", f"{GATEWAY_ENV}={address}", "-e", f"HOME={WORK_MOUNT}",
        "-e", f"SDP_CHAT_BACKEND={backend}", "-e", f"SDP_CHAT_DATABASES={','.join(databases)}", "-e", f"SDP_CHAT_CAP_GIB={cap}",
        *(["-e", f"SDP_CHAT_MODEL={model}"] if backend == OPENAI_COMPATIBLE else []),
        "-e", f"SDP_CHAT_MODELS={model if backend == OPENAI_COMPATIBLE else ','.join(CLAUDE_MODELS) if backend == CLAUDE_CODE else ''}",
        *(["-e", f"{QUEUE_ENV}=1"] if queue else []),
        *(["-e", f"{QUERY_ENV}={query_seconds}"] if query_seconds is not None else []),
        "-e", f"{AUTO_TITLE_ENV}={'on' if auto_title else 'off'}",
        SANDBOX_IMAGE,
    ]


def _check_docker_mapping():
    from social_data_pipeline.webui_host import user_mapping

    result = _docker(["docker", "info", "--format", "{{json .SecurityOptions}}"])
    if result.returncode != 0:
        raise Refused(f"Docker cannot be asked about itself: {_last_line(result)}")
    try:
        options = json.loads(result.stdout)
    except ValueError:
        raise Refused("Docker's answer about its security options cannot be read") from None
    mapping = user_mapping(options if isinstance(options, list) else [])
    if mapping is not None:
        raise Refused(f"Docker {'runs rootless' if mapping == 'rootless' else 'remaps user ids (userns-remap)'}: the sandbox's files would land on this machine owned by another user, and the gateway could not read your credential. The chat needs Docker without user-id mapping")


def _state(name):
    """(status, root label) of the container `name`, or None when there is none."""
    result = _docker(["docker", "container", "inspect", "--format", "{{json .State.Status}}\n{{json .Config.Labels}}", name])
    if result.returncode != 0:
        listing = _docker(["docker", "ps", "-a", "--filter", f"name=^/{name}$", "--format", "{{.ID}}"])
        if listing.returncode != 0:
            raise Refused(f"Docker cannot be asked about the container {name}: {_last_line(listing)}")
        if listing.stdout.strip():
            raise Refused(f"Docker cannot say what the container {name} is: {_last_line(result)}")
        return None
    status_text, _, labels_text = result.stdout.strip().partition("\n")
    try:
        status, labels = json.loads(status_text), json.loads(labels_text) or {}
    except ValueError:
        raise Refused(f"Docker's answer about the container {name} cannot be read") from None
    return status, labels.get(ROOT_LABEL) if isinstance(labels, dict) else None


def _ours(state, root):
    return state is not None and state[1] == root


def _network_root(name):
    """The root label of the network `name` ('' for none), or None when there is no such network."""
    listing = _docker(["docker", "network", "ls", "--format", "{{.Name}}"])
    if listing.returncode != 0:
        raise Refused(f"Docker cannot list its networks: {_last_line(listing)}")
    if name not in listing.stdout.split():
        return None
    result = _docker(["docker", "network", "inspect", "--format", "{{json .Labels}}", name])
    try:
        labels = json.loads(result.stdout) if result.returncode == 0 else None
    except ValueError:
        labels = None
    if result.returncode != 0:
        raise Refused(f"Docker cannot say what the network {name} is: {_last_line(result)}")
    return labels.get(ROOT_LABEL, "") if isinstance(labels, dict) else ""


def internal_network_arguments(root, subnet=None):
    """The `docker network create` argument list of `sdp-chat`: internal (no route out), and IPv4 only (`--ipv6=false`, against a daemon whose default network options enable IPv6), with the IPv4 gateway mode `isolated`, so that this machine has no address on it (a plain internal bridge gives the machine the network's gateway address, through which the sandbox could reach every service of the machine that listens on all addresses); with `subnet`, made with that subnet."""
    return ["docker", "network", "create", "--internal", "--ipv6=false", "-o", ISOLATED_OPTION, *(["--subnet", subnet] if subnet else []), "--label", f"{ROOT_LABEL}={root}", NETWORK]


def isolated_subnet(internal, options, ipam):
    """The IPv4 subnet of `sdp-chat` from its read-back (`docker network inspect`: `.Internal`, `.Options`, `.IPAM.Config`, decoded). Raises Refused unless it is internal, carries the isolated gateway mode, has no IPv6 entry (the isolated mode is IPv4's), and has one IPv4 subnet and no gateway in its IPAM config (an older Docker can store the option and still give the machine an address)."""
    key, _, value = ISOLATED_OPTION.partition("=")
    entries = [entry for entry in ipam if isinstance(entry, dict)] if isinstance(ipam, list) else []
    subnets = [entry["Subnet"] for entry in entries if isinstance(entry.get("Subnet"), str) and ":" not in entry["Subnet"]]
    if any(":" in str(entry.get("Subnet", "")) or ":" in str(entry.get("Gateway", "")) for entry in entries):
        raise Refused(f"the network {NETWORK} came back with IPv6, and the chat needs an IPv4-only network (the isolated gateway mode keeps this machine off it for IPv4 only). Check whether Docker's default network options enable IPv6 (`default-network-opts` in the daemon's configuration)")
    if internal is not True:
        raise Refused(f"the network {NETWORK} was not made internal. {NEWER_DOCKER}")
    if not isinstance(options, dict) or options.get(key) != value:
        raise Refused(f"the network {NETWORK} was not made with the gateway mode {value}. {NEWER_DOCKER}")
    if any(entry.get("Gateway") for entry in entries):
        raise Refused(f"the network {NETWORK} was made with a gateway address of this machine on it. {NEWER_DOCKER}")
    if len(subnets) != 1:
        raise Refused(f"the network {NETWORK} has no single IPv4 subnet")
    return subnets[0]


def _try(arguments):
    """`_docker`, with Docker that cannot be run at all turned into a failed result (for clean-up, which goes on after a failure)."""
    try:
        return _docker(arguments)
    except Refused as refusal:
        return subprocess.CompletedProcess(arguments, 1, "", refusal.message)


def _gone(result):
    text = _last_line(result).lower()
    return "no such container" in text or "is not connected" in text or "not found" in text or "no such network" in text


def _take_down(network):
    """Disconnect every container of the network `network`, in any state (a container left attached to a network that is then removed can no longer start), then remove the network. A container or a network that is gone is no error. Returns the lines of what failed."""
    listing = _try(["docker", "ps", "-a", "--no-trunc", "--filter", f"network={network}", "--format", "{{.ID}}"])
    if listing.returncode != 0:
        return [f"the containers on the network {network} cannot be listed: {_last_line(listing)}"]
    problems = []
    for container in listing.stdout.split():
        result = _try(["docker", "network", "disconnect", network, container])
        if result.returncode != 0 and not _gone(result):
            problems.append(f"a container could not be detached from the network {network}: {_last_line(result)}")
    removed = _try(["docker", "network", "rm", network])
    if removed.returncode != 0 and not _gone(removed):
        problems.append(f"the network {network} could not be removed: {_last_line(removed)}")
    return problems


def _remove_gateway_config(root):
    """Remove `.sdp/chat/gateway/config.json` and the gateway's copy of the scheduler's secret (both written at each start); a missing one is no error."""
    with _chat_folder(root, create=False) as chat_fd:
        gateway_fd = None if chat_fd is None else _subfolder(chat_fd, GATEWAY_NAME, GATEWAY_FOLDER, create=False)
        if gateway_fd is None:
            return
        try:
            for name in (CONFIG_NAME, QUEUE_SECRET_NAME):
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(name, dir_fd=gateway_fd)
        finally:
            os.close(gateway_fd)


def _write_gateway_secret(root, secret):
    """Write the gateway's copy of the scheduler's secret, `.sdp/chat/gateway/assistant.secret` (0600), which the gateway reads from its read-only mount of that folder."""
    with _chat_folder(root, create=False) as chat_fd:
        gateway_fd = _subfolder(chat_fd, GATEWAY_NAME, GATEWAY_FOLDER, create=True)
        try:
            files.replace_file(gateway_fd, QUEUE_SECRET_NAME, (secret + "\n").encode("ascii"))
        except files.BrokerFileError as error:
            raise Refused(f"{GATEWAY_FOLDER}: {error.message}") from None
        finally:
            os.close(gateway_fd)


def _write_gateway_config(root, config):
    try:
        gateway_table.parse(config)
    except gateway_table.ConfigError as error:
        raise Refused(f"the gateway's config would not load ({error})") from None
    payload = (json.dumps(config, indent=2) + "\n").encode("utf-8")
    with _chat_folder(root, create=False) as chat_fd:
        gateway_fd = _subfolder(chat_fd, GATEWAY_NAME, GATEWAY_FOLDER, create=True)
        try:
            files.replace_file(gateway_fd, CONFIG_NAME, payload)
        except files.BrokerFileError as error:
            raise Refused(f"{GATEWAY_FOLDER}: {error.message}") from None
        finally:
            os.close(gateway_fd)


def _settings_or_refuse(root):
    """The saved settings, checked as setup checks its answers. Raises Refused when they, the token, the work folder or the socket folder are missing."""
    with _chat_folder(root, create=False) as chat_fd:
        settings = _previous(chat_fd)
        if settings.get("backend") is None or "work_cap_gib" not in settings or (settings["backend"] == OPENAI_COMPATIBLE and not {"upstream", "model"} <= settings.keys()):
            raise Refused(f"the chat is not set up ({os.path.join(CHAT_FOLDER, CONFIG_NAME)} is missing or cannot be used).\n{SETUP_FIRST}")
        with _agent_files(chat_fd) as (credential, agents, prompt):
            if settings["backend"] != PI and not _token_present(chat_fd) and not _present(prompt, CATALOG):
                raise Refused(f"no credential is stored ({TOKEN_PATH}).\n{SETUP_FIRST}")
            _seed_legacy(credential, agents, settings)
            _publish(agents, prompt, settings)
        for name in (WORK_NAME, SOCKET_NAME):
            fd = _subfolder(chat_fd, name, os.path.join(CHAT_FOLDER, name), create=False)
            if fd is None:
                raise Refused(f"{os.path.join(CHAT_FOLDER, name)} is missing.\n{SETUP_FIRST}")
            os.close(fd)
    return settings


def _find_databases(root):
    """([(Database, container id)] of the databases to attach, [(Database, why)] of the others): a database is attached when its MCP service has exactly one running container of this deployment and that container's read-only user key is set (looked at with `key_template`, which prints nothing of the environment)."""
    attached, left = [], []
    for db in DATABASES:
        listing = _docker(compose_listing(db.service))
        if listing.returncode != 0:
            raise Refused(f"Docker cannot list the databases' containers: {_last_line(listing)}")
        found = [container for container, service in compose_containers(listing.stdout, root) if service == db.service]
        if len(found) != 1:
            left.append((db, NOT_RUNNING if not found else "more than one container of its MCP server runs"))
            continue
        result = _docker(["docker", "container", "inspect", "--format", key_template(db.key), found[0]])
        if result.returncode != 0:
            left.append((db, NOT_RUNNING))
        elif result.stdout.strip() != KEY_SET:
            left.append((db, NO_READER))
        else:
            attached.append((db, found[0]))
    return attached, left


def env_value(root, name):
    """The value of the key `name` of the deployment's `.env` as `sdp` reads it (lines `KEY=value`, spaces around stripped, `#` lines skipped, the last one wins), "" when there is no file or no such line. The file holds passwords: only that one value is kept, and nothing of the file is printed. Raises Refused when the file cannot be read or is larger than 1 MiB."""
    try:
        with open(os.path.join(root, ".env"), "rb") as env:
            data = env.read(ENV_MAX_BYTES + 1)
    except FileNotFoundError:
        return ""
    except OSError:
        raise Refused("the deployment's .env cannot be read") from None
    if len(data) > ENV_MAX_BYTES:
        raise Refused("the deployment's .env is larger than 1 MiB")
    value = ""
    for line in data.decode("utf-8", "replace").splitlines():
        line = line.strip()
        key, sep, rest = line.partition("=")
        if line and not line.startswith("#") and sep and key.strip() == name:
            value = rest.strip()
    return value


def jobs_port(root):
    """The scheduler's port: `JOBS_PORT` of the deployment's `.env` (`env_value`), 8050 when there is no file, no such line or an empty value (as Compose's `${JOBS_PORT:-8050}`). Raises Refused for a value that is not a port."""
    value = env_value(root, "JOBS_PORT")
    if not value:
        return DEFAULT_JOBS_PORT
    if not re.fullmatch(r"[0-9]{1,5}", value) or not 1 <= int(value) <= 65535:
        raise Refused("JOBS_PORT in the deployment's .env is not a port number")
    return int(value)


def query_seconds(root):
    """The query time limit of the chat's copies of the MongoDB and StarRocks MCP servers: `CHAT_QUERY_TIMEOUT_SECONDS` of the deployment's `.env` (`env_value`), 90 when there is no file, no such line or an empty value (as the compose file's `${CHAT_QUERY_TIMEOUT_SECONDS:-90}`). Raises Refused, naming the key, for a value that is not a whole number of seconds from 1 to 3600."""
    return _query_from_value(env_value(root, QUERY_KEY))


def _query_from_value(value):
    if not value:
        return DEFAULT_QUERY_SECONDS
    if not re.fullmatch(r"[0-9]{1,4}", value) or not 1 <= int(value) <= QUERY_SECONDS_MAX:
        raise Refused(f"{QUERY_KEY} in the deployment's .env is not a whole number of seconds from 1 to {QUERY_SECONDS_MAX}. Set it again: python sdp.py chat query-limit <seconds>")
    return int(value)


def parse_query_seconds(text):
    """The query time limit typed at `chat query-limit`: a whole number of seconds from 1 to 3600, written in digits only, else None."""
    if not isinstance(text, str) or not re.fullmatch(r"[0-9]{1,4}", text) or not 1 <= int(text) <= QUERY_SECONDS_MAX:
        return None
    return int(text)


def query_setting(root):
    """The query time limit as `chat settings` and `chat query-limit` show it: {"seconds": the limit the chat's copies get at their next start (None when it cannot be told), "default": whether `.env` sets none (the default then applies), "default_seconds", "max_seconds", "problem": why there is no limit to show (a value that is not a whole number of seconds from 1 to 3600, a `.env` that cannot be read), else None}. Only that one value of `.env` is read. Never raises."""
    data = {"seconds": None, "default": False, "default_seconds": DEFAULT_QUERY_SECONDS, "max_seconds": QUERY_SECONDS_MAX, "problem": None}
    try:
        value = env_value(root, QUERY_KEY)
        data["seconds"], data["default"] = _query_from_value(value), not value
    except Refused as refusal:
        data["problem"] = refusal.message
    except Exception as error:
        data["problem"] = f"the deployment's .env cannot be read ({type(error).__name__})"
    return data


def auto_title(root):
    """Whether a new chat gets a title made by the chat's model: `CHAT_AUTO_TITLE` of the deployment's `.env` (`env_value`), on when there is no file, no such line or an empty value. Raises Refused, naming the key and the command that sets it, for any value but `on` or `off`."""
    return _auto_title_from_value(env_value(root, AUTO_TITLE_KEY))


def _auto_title_from_value(value):
    if not value:
        return True
    if value not in AUTO_TITLE_VALUES:
        raise Refused(f"{AUTO_TITLE_KEY} in the deployment's .env is neither on nor off. Set it again: python sdp.py chat auto-title on|off")
    return value == "on"


def auto_title_setting(root):
    """The switch of generated chat titles as `chat auto-title` and the web UI show it: {"on": whether the sandbox gets it on at its next start (None when it cannot be told), "default": whether `.env` sets none (on then applies), "problem": why there is no setting to show (a value that is neither on nor off, a `.env` that cannot be read), else None}. Only that one value of `.env` is read. Never raises."""
    data = {"on": None, "default": False, "problem": None}
    try:
        value = env_value(root, AUTO_TITLE_KEY)
        data["on"], data["default"] = _auto_title_from_value(value), not value
    except Refused as refusal:
        data["problem"] = refusal.message
    except Exception as error:
        data["problem"] = f"the deployment's .env cannot be read ({type(error).__name__})"
    return data


def _prompt_folder(chat_fd, *, create):
    return _subfolder(chat_fd, PROMPT_NAME, PROMPT_FOLDER, create=create)


def saved_prompt(root):
    """The deployment's saved starting prompt as the pair (instructions, queue), or None when there is none (no `.sdp/chat/prompt/prompt.json`: the built-in prompt). Raises Refused, naming the file and how to recover, for a file that is a link, not a regular file of this user, larger than 64 KiB or not a starting prompt (`chat.prompt.parse`)."""
    with _chat_folder(root, create=False) as chat_fd:
        prompt_fd = None if chat_fd is None else _prompt_folder(chat_fd, create=False)
        if prompt_fd is None:
            return None
        try:
            data = files.read_file(prompt_fd, chat_prompt.NAME, chat_prompt.FILE_MAX_BYTES)
        except files.BrokerFileError as error:
            raise Refused(f"{PROMPT_FILE} cannot be read ({error.message}). {PROMPT_RECOVERY}") from None
        finally:
            os.close(prompt_fd)
    if data is None:
        return None
    try:
        return chat_prompt.parse(data)
    except ValueError as error:
        raise Refused(f"{PROMPT_FILE} is not a starting prompt: {error}. {PROMPT_RECOVERY}") from None


def prompt_setting(root):
    """The starting prompt as `chat prompt` and the web UI show it: {"saved": {"instructions", "queue"} of the saved prompt or None (the built-in one is in force), "builtin": {"instructions", "queue"} (`chat.claude`'s INSTRUCTIONS and QUEUE_INSTRUCTIONS), "facts": {"deployment", "queue"} (DEPLOYMENT_FACTS and QUEUE_FACTS, which every chat gets and no one edits), "max_bytes": the most bytes of each part, "problem": why the saved prompt cannot be shown (the file cannot be read or is not a starting prompt), else None}. A malformed file is a problem, never the built-in prompt. Never raises."""
    data = {"saved": None, "builtin": {"instructions": chat_claude.INSTRUCTIONS, "queue": chat_claude.QUEUE_INSTRUCTIONS}, "facts": {"deployment": chat_claude.DEPLOYMENT_FACTS, "queue": chat_claude.QUEUE_FACTS}, "max_bytes": chat_prompt.TEXT_MAX_BYTES, "problem": None}
    try:
        pair = saved_prompt(root)
        if pair is not None:
            data["saved"] = {"instructions": pair[0], "queue": pair[1]}
    except Refused as refusal:
        data["problem"] = refusal.message
    except Exception as error:
        data["problem"] = f"{PROMPT_FILE} cannot be read ({type(error).__name__}). {PROMPT_RECOVERY}"
    return data


def save_prompt(root, instructions, queue):
    """Write the deployment's starting prompt, `.sdp/chat/prompt/prompt.json`, in one step (`control.files.replace_file`, mode 0600), making `.sdp/chat/prompt` when it is missing. Raises ValueError for a part that is not one (`chat.prompt.encode`) before anything is written, and Refused when the folder or the file cannot be used."""
    payload = chat_prompt.encode(instructions, queue)
    with _chat_folder(root, create=True) as chat_fd:
        prompt_fd = _prompt_folder(chat_fd, create=True)
        try:
            files.replace_file(prompt_fd, chat_prompt.NAME, payload)
        except files.BrokerFileError as error:
            raise Refused(f"{PROMPT_FILE} could not be written: {error.message}") from None
        finally:
            os.close(prompt_fd)


def reset_prompt(root):
    """Remove the deployment's saved starting prompt, so new chats get the built-in one. Returns whether there was a file to remove (no folder or no file is no error). Raises Refused when the folder or the file cannot be used."""
    with _chat_folder(root, create=False) as chat_fd:
        prompt_fd = None if chat_fd is None else _prompt_folder(chat_fd, create=False)
        if prompt_fd is None:
            return False
        try:
            os.unlink(chat_prompt.NAME, dir_fd=prompt_fd)
        except FileNotFoundError:
            return False
        except OSError:
            raise Refused(f"{PROMPT_FILE} could not be removed") from None
        finally:
            os.close(prompt_fd)
    return True


# ── Claude Code ─────────────────────────────────────────────────────────────


def _claude_code_folder(chat_fd, *, create):
    return _subfolder(chat_fd, CLAUDE_CODE_NAME, CLAUDE_CODE_FOLDER, create=create)


def _current_version(folder_fd):
    """The version `current` names, or None when there is none. Raises Refused for a file that is not a version or whose binary is missing."""
    shown = os.path.join(CLAUDE_CODE_FOLDER, chat_claude.CURRENT_NAME)
    try:
        data = files.read_file(folder_fd, chat_claude.CURRENT_NAME, chat_claude.CURRENT_MAX_BYTES)
    except files.BrokerFileError as error:
        raise Refused(f"{shown} cannot be read ({error.message}). {CLAUDE_CODE_AGAIN}") from None
    if data is None:
        return None
    version = data.decode("ascii", "replace").removesuffix("\n")
    if not chat_claude.VERSION.fullmatch(version):
        raise Refused(f"{shown} does not name a version. {CLAUDE_CODE_AGAIN}")
    try:
        info = os.stat(os.path.join(version, chat_claude.BINARY_NAME), dir_fd=folder_fd, follow_symlinks=False)
    except OSError:
        info = None
    if info is None or not stat.S_ISREG(info.st_mode):
        raise Refused(f"the installed Claude Code {version} is missing from {CLAUDE_CODE_FOLDER}. {CLAUDE_CODE_AGAIN}")
    return version


def installed_claude_code(root):
    """The installed Claude Code version (`.sdp/chat/claude-code/current`), or None when none is installed. Local only, no network. Raises Refused for a pointer that cannot be read, does not name a version, or names one whose binary is missing."""
    with _chat_folder(root, create=False) as chat_fd:
        folder_fd = None if chat_fd is None else _claude_code_folder(chat_fd, create=False)
        if folder_fd is None:
            return None
        try:
            return _current_version(folder_fd)
        finally:
            os.close(folder_fd)


def claude_code_setting(root):
    """Claude Code as `chat claude-code` and the web UI show it: {"installed": the installed version or None, "tested": CLAUDE_CODE_VERSION (the version the gateway's lists were measured with), "problem": why the installed version cannot be told, else None}. Local only, no network. Never raises."""
    data = {"installed": None, "tested": CLAUDE_CODE_VERSION, "problem": None}
    try:
        data["installed"] = installed_claude_code(root)
    except Refused as refusal:
        data["problem"] = refusal.message
    except Exception as error:
        data["problem"] = f"{CLAUDE_CODE_FOLDER} cannot be read ({type(error).__name__})"
    return data


def is_claude_code_request(text):
    """Whether `text` is a version `install_claude_code` takes: `stable`, `latest` or an exact version (`chat.claude.VERSION`)."""
    return isinstance(text, str) and (text in CLAUDE_CODE_CHANNELS or chat_claude.VERSION.fullmatch(text) is not None)


def claude_code_platform(machine=None):
    """The release's platform name for this machine (`platform.machine()`). Raises Refused for any other machine."""
    machine = platform.machine() if machine is None else machine
    found = CLAUDE_CODE_PLATFORMS.get(machine.lower())
    if found is None:
        raise Refused(f"Claude Code is published for x86_64 and arm64 Linux only, and this machine is {machine or 'of an unknown kind'}: nothing was installed")
    return found


def _open_url(url):
    """The response to a GET of `url` (a file-like object to read and close). The one network call of the install; a test replaces it."""
    return urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "social-data-pipeline"}), timeout=CLAUDE_CODE_TIMEOUT_SECONDS)


def _fetch(url, limit, what):
    """The body of a GET of `url`, at most `limit` bytes. Raises Refused naming `what`."""
    try:
        with _open_url(url) as response:
            data = response.read(limit + 1)
    except Exception as error:
        raise Refused(f"{what} could not be read from {url} ({type(error).__name__}): nothing was installed") from None
    if len(data) > limit:
        raise Refused(f"{what} at {url} is larger than {limit} bytes: nothing was installed")
    return data


def _resolve_version(requested):
    """The exact version of `requested`: itself, or the version the release site names for a channel."""
    if requested not in CLAUDE_CODE_CHANNELS:
        return requested
    url = f"{CLAUDE_CODE_RELEASES}/{requested}"
    version = _fetch(url, chat_claude.CURRENT_MAX_BYTES, f"the {requested} version").decode("ascii", "replace").strip()
    if not chat_claude.VERSION.fullmatch(version):
        raise Refused(f"the release site's answer for {requested} ({url}) is not a version: nothing was installed")
    return version


def _release(version, platform_name):
    """(size, SHA-256) of the binary of `version` for `platform_name`, from the release's `manifest.json`."""
    url = f"{CLAUDE_CODE_RELEASES}/{version}/manifest.json"
    data = _fetch(url, CLAUDE_CODE_MANIFEST_MAX_BYTES, f"the manifest of Claude Code {version}")
    try:
        entry = json.loads(data.decode("utf-8"))["platforms"][platform_name]
        size, checksum = entry["size"], entry["checksum"]
    except (UnicodeDecodeError, ValueError, RecursionError, KeyError, TypeError):
        raise Refused(f"the manifest of Claude Code {version} ({url}) names no binary for {platform_name}: nothing was installed") from None
    if not (isinstance(size, int) and not isinstance(size, bool) and 0 < size <= CLAUDE_CODE_BINARY_MAX_BYTES) or not (isinstance(checksum, str) and _SHA256.fullmatch(checksum)):
        raise Refused(f"the manifest of Claude Code {version} ({url}) gives no usable size and SHA-256 for {platform_name}: nothing was installed")
    return size, checksum


def _download(folder_fd, url, size, checksum, temporary):
    """Download `url` into the new file `temporary` of `folder_fd` (made exclusively, mode 0755), reading at most `size` + 1 bytes; raises Refused unless exactly `size` bytes with SHA-256 `checksum` arrived."""
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o755, dir_fd=folder_fd)
    try:
        os.fchmod(fd, 0o755)
        digest, got = hashlib.sha256(), 0
        try:
            with _open_url(url) as response:
                while got <= size:
                    chunk = response.read(min(1024 * 1024, size + 1 - got))
                    if not chunk:
                        break
                    got += len(chunk)
                    digest.update(chunk)
                    view = memoryview(chunk)
                    while view:
                        view = view[os.write(fd, view):]
        except Exception as error:
            raise Refused(f"the download of {url} failed ({type(error).__name__}): nothing was installed") from None
        if got != size:
            raise Refused(f"the download of {url} has {'more' if got > size else 'fewer'} bytes than the release manifest says ({size}): nothing was installed")
        if digest.hexdigest() != checksum:
            raise Refused(f"the download of {url} is not the binary the release manifest names (its SHA-256 differs): nothing was installed")
        os.fsync(fd)
    finally:
        os.close(fd)


def install_claude_code(root, requested):
    """Install Claude Code `requested` (`stable`, `latest` or an exact version): checked before any address is made; a channel resolved to its version through the release site; the release's `manifest.json` read for this machine's platform (`claude_code_platform`); the binary downloaded to a temporary file in `.sdp/chat/claude-code/` and checked for its size and SHA-256; only then moved to `<version>/claude` (0755) and `current` switched to it in one step (`control.files.replace_file`). A failure at any step installs nothing and leaves `current` as it was. After the switch every other version's folder is removed (a turn that runs keeps its open binary). Returns (version, previous version or None, lines of what could not be cleaned up). Raises Refused."""
    if not is_claude_code_request(requested):
        raise Refused("the version must be stable, latest or an exact version such as 2.1.328: nothing was installed")
    platform_name = claude_code_platform()
    version = _resolve_version(requested)
    size, checksum = _release(version, platform_name)
    url = f"{CLAUDE_CODE_RELEASES}/{version}/{platform_name}/{chat_claude.BINARY_NAME}"
    print(f"  Downloading Claude Code {version} for {platform_name} ({size / 1e6:.0f} MB) from {CLAUDE_CODE_RELEASES} ...", flush=True)
    with _chat_folder(root, create=True) as chat_fd:
        folder_fd = _claude_code_folder(chat_fd, create=True)
        try:
            with contextlib.suppress(OSError):
                _sweep(folder_fd, _CLAUDE_CODE_LEFTOVER)
            previous = _current_version_or_none(folder_fd)
            temporary = f"{chat_claude.BINARY_NAME}.{secrets.token_hex(4)}.tmp"
            try:
                _download(folder_fd, url, size, checksum, temporary)
                version_fd = _subfolder(folder_fd, version, os.path.join(CLAUDE_CODE_FOLDER, version), create=True)
                try:
                    os.rename(temporary, chat_claude.BINARY_NAME, src_dir_fd=folder_fd, dst_dir_fd=version_fd)
                finally:
                    os.close(version_fd)
                try:
                    files.replace_file(folder_fd, chat_claude.CURRENT_NAME, f"{version}\n".encode("ascii"))
                except files.BrokerFileError as error:
                    if version != previous:
                        with contextlib.suppress(Refused, OSError):
                            _remove_tree(folder_fd, version, os.path.join(CLAUDE_CODE_FOLDER, version))
                    raise Refused(f"{os.path.join(CLAUDE_CODE_FOLDER, chat_claude.CURRENT_NAME)} could not be written ({error.message}): nothing was installed") from None
            except OSError:
                raise Refused(f"Claude Code {version} could not be stored in {CLAUDE_CODE_FOLDER}: nothing was installed") from None
            finally:
                with contextlib.suppress(OSError):
                    os.unlink(temporary, dir_fd=folder_fd)
            problems = []
            try:
                others = [name for name in os.listdir(folder_fd) if name != version and chat_claude.VERSION.fullmatch(name)]
            except OSError:
                others, problems = [], [f"{CLAUDE_CODE_FOLDER} could not be listed to remove the other versions"]
            for name in others:
                try:
                    _remove(folder_fd, name, os.path.join(CLAUDE_CODE_FOLDER, name), folder=True)
                except Refused as refusal:
                    problems.append(refusal.message)
        finally:
            os.close(folder_fd)
    return version, previous, problems


def _current_version_or_none(folder_fd):
    """`_current_version`, None when it cannot be told (a damaged pointer is replaced by the install)."""
    try:
        return _current_version(folder_fd)
    except Refused:
        return None


def _find_queue(root):
    """((the scheduler's container id, its port), None) when exactly one container of the compose service `jobs` of this deployment runs, else (None, why)."""
    listing = _docker(compose_listing(JOBS_SERVICE))
    if listing.returncode != 0:
        return None, f"Docker cannot list the query scheduler's container: {_last_line(listing)}"
    found = [container for container, service in compose_containers(listing.stdout, root) if service == JOBS_SERVICE]
    if not found:
        return None, "the query scheduler does not run (python sdp.py db start jobs)"
    if len(found) > 1:
        return None, "more than one container of the query scheduler runs"
    try:
        return (found[0], jobs_port(root)), None
    except Refused as refusal:
        return None, refusal.message


def _read_queue_secret(control_fd):
    """The secret in `assistant.secret` of the control folder when it is a valid one (a regular file of this user, not open to the group or others, of 64 to 256 lowercase hex digits after stripping), None when there is none or it is not valid (it is then replaced). Raises Refused for a link or anything but a regular file of this user in its place, which is left as it is."""
    try:
        info = os.stat(QUEUE_SECRET_NAME, dir_fd=control_fd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    except OSError:
        raise Refused(f"{QUEUE_SECRET_PATH} cannot be looked at") from None
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
        raise Refused(f"{QUEUE_SECRET_PATH} is a link or not a regular file of yours: it was left as it is")
    if info.st_mode & 0o077:
        return None
    try:
        data = files.read_file(control_fd, QUEUE_SECRET_NAME, QUEUE_SECRET_MAX)
    except files.BrokerFileError:
        return None
    value = (data or b"").decode("ascii", "replace").strip()
    return value if _QUEUE_SECRET.fullmatch(value) else None


def _queue_secret(root):
    """The scheduler's secret for the assistant, made when needed: `data/jobs/control` must be a real folder of this user (not a link; the scheduler makes it) without access for the group or others; a valid `assistant.secret` in it is kept, else one of 32 random bytes as hex is written (0600, a temporary file renamed, no link followed). Raises Refused with why the queue cannot be used. The secret is never printed."""
    try:
        with files.folder(os.path.join(root, JOBS_CONTROL)) as control_fd:
            if control_fd is None:
                raise Refused(f"{JOBS_CONTROL} is missing (the scheduler makes it when the data folder is yours)")
            if os.fstat(control_fd).st_mode & 0o077:
                raise Refused(f"{JOBS_CONTROL} is open to the group or to others")
            secret = _read_queue_secret(control_fd)
            if secret is None:
                secret = secrets.token_hex(32)
                try:
                    files.replace_file(control_fd, QUEUE_SECRET_NAME, (secret + "\n").encode("ascii"))
                except files.BrokerFileError:
                    raise Refused(f"{QUEUE_SECRET_PATH} could not be written") from None
            return secret
    except files.BrokerFileError:
        raise Refused(f"{JOBS_CONTROL} is a link or not a folder of yours") from None
    except OSError:
        raise Refused(f"{JOBS_CONTROL} cannot be used") from None


def label_arguments(db, tag):
    """The `docker image inspect` argument list that prints the query-limit label of the image the chat's copy of `db`'s server runs at the tag `tag` (empty when it has none)."""
    return ["docker", "image", "inspect", "--format", '{{index .Config.Labels "%s"}}' % QUERY_LABEL, db.image(tag)]


def _check_copy_image(root, db):
    """Raise Refused when the image of the chat's copy of `db`'s server (at the tag of the deployment folder `root`) was built before the limit (no `QUERY_LABEL`: it would ignore the limit silently), naming the build command. A missing image is built first (`docker compose --profile <db> --profile <db>_mcp build <service>` in `root`, with the tag in Compose's environment and Docker's output printed as it comes), as `db start` builds it; it is refused, naming the build command, when that fails or still leaves no image with the label."""
    tag = images.image_tag(root)
    labelled = _docker(label_arguments(db, tag))
    if labelled.returncode != 0:
        print(f"  Building the image {db.image(tag)} of the MCP server of {db.name} (it is missing) ...", flush=True)
        built = _docker(["docker", "compose", "--project-directory", root, "--profile", db.name, "--profile", f"{db.name}_mcp", "build", db.service], capture=False, timeout=3600, env={**os.environ, images.TAG_VARIABLE: tag})
        if built.returncode == 0:
            labelled = _docker(label_arguments(db, tag))
    if labelled.returncode != 0 or labelled.stdout.strip() != "1":
        what = "is missing" if labelled.returncode != 0 else "was built before the query time limit and would ignore it"
        variable = "" if tag == images.LOCAL_TAG else f"{images.TAG_VARIABLE}={tag} "
        raise Refused(f"the image {db.image(tag)} of the MCP server of {db.name} {what}. Build it: {variable}docker compose --profile {db.name} --profile {db.name}_mcp build {db.service}, then run python sdp.py chat start again")


def _start_copy(root, db, seconds):
    """Start the chat's copy of the MCP server of `db` with the query time limit `seconds` (given to Compose as `CHAT_QUERY_TIMEOUT_SECONDS`, so that the value checked here is the one the copy gets, whatever the shell exports) and return its container id. Raises Refused when the image is missing and could not be built, or was built before the limit (`_check_copy_image`), or when the copy did not start or its container cannot be found."""
    _check_copy_image(root, db)
    result = _docker(copy_arguments(root, db), env={**os.environ, QUERY_KEY: str(seconds), images.TAG_VARIABLE: images.image_tag(root)})
    if result.returncode != 0:
        raise Refused(f"the chat's copy of the MCP server of {db.name} ({db.chat_service}) did not start: {_last_line(result)}")
    listing = _step(compose_listing(db.chat_service), f"the chat's copy of the MCP server of {db.name} cannot be found")
    found = [container for container, service in compose_containers(listing.stdout, root) if service == db.chat_service]
    if len(found) != 1:
        raise Refused(f"the chat's copy of the MCP server of {db.name} ({db.chat_service}) {'does not run' if not found else 'runs more than once'}")
    return found[0]


def _remove_copy(root, db):
    """Remove every container of the chat's copy of the MCP server of `db` of this deployment, in any state. Returns (how many were removed, the lines of what failed); one that is gone is no error."""
    listing = _try(compose_listing(db.chat_service, every=True))
    if listing.returncode != 0:
        return 0, [f"the containers of the chat's copy of the MCP server of {db.name} cannot be listed: {_last_line(listing)}"]
    removed, problems = 0, []
    for container, service in compose_containers(listing.stdout, root):
        if service != db.chat_service:
            continue
        result = _try(["docker", "rm", "--force", container])
        if result.returncode == 0:
            removed += 1
        elif not _gone(result):
            problems.append(f"the chat's copy of the MCP server of {db.name} could not be removed: {_last_line(result)}")
    return removed, problems


def _running_copies(root):
    """The databases whose chat copy of the MCP server runs now for this deployment, in the order of DATABASES. Raises Refused when Docker cannot list them."""
    running = []
    for db in DATABASES:
        if not db.chat_service:
            continue
        listing = _step(compose_listing(db.chat_service), f"Docker cannot list the chat's copy of the MCP server of {db.name}")
        if any(service == db.chat_service for _, service in compose_containers(listing.stdout, root)):
            running.append(db)
    return running


def _recreate_copies(root, seconds):
    """When the chat of this deployment runs (its gateway runs), start each of its copies of the MCP servers that runs now again with the query time limit `seconds` and attach it again under its alias; the gateway, the sandbox and the networks are left as they are. Every image is checked before any copy is removed. Returns (whether the chat runs, the names of the databases done, the lines of what failed)."""
    state = _state(GATEWAY_CONTAINER)
    if not (_ours(state, root) and state[0] == "running"):
        return False, [], []
    running = _running_copies(root)
    for db in running:
        _check_copy_image(root, db)
    done, problems = [], []
    for db in running:
        lost = f"The chat cannot read {db.name} until it is started again: python sdp.py chat stop, then python sdp.py chat start"
        failed = _remove_copy(root, db)[1]
        if failed:
            problems += [f"{line}. It keeps its old limit until: python sdp.py chat stop, then python sdp.py chat start" for line in failed]
            continue
        try:
            container = _start_copy(root, db, seconds)
            _step(["docker", "network", "connect", "--alias", db.alias, UP_NETWORK, container], f"the chat's copy of the MCP server of {db.name} could not be attached again")
        except Refused as refusal:
            problems.append(f"{refusal.message}. {lost}")
            continue
        done.append(db.name)
    return True, done, problems


def apply_query_limit(root, seconds):
    """The part of `sdp chat query-limit <seconds>` after `.env` was written: when the chat runs, its copies of the MongoDB and StarRocks MCP servers that run now are started again with the new limit and attached again (`_recreate_copies`); the gateway and the sandbox are not stopped, so a running turn goes on, and the sandbox's own waits follow at the next `chat start`. Prints what it did. Exit code 0 when nothing failed, 1 with the reason and the recovery otherwise."""
    root = os.fspath(root)
    try:
        runs, done, problems = _recreate_copies(root, seconds)
    except Refused as refusal:
        print(f"  Error: {refusal.message}")
        print(f"  The new limit is written to .env; it takes effect on the chat's databases at the next start: python sdp.py chat stop, then python sdp.py chat start (or run python sdp.py chat query-limit {seconds} again).")
        return 1
    if not runs:
        print("  The chat is not running: the new limit takes effect at the next python sdp.py chat start.")
        return 0
    for name in done:
        print(f"  {name}: the chat's MCP server was started again with the new limit.")
    if not done and not problems:
        print("  The chat runs without its own MongoDB or StarRocks MCP server: nothing was restarted.")
    for line in problems:
        print(f"  Error: {line}")
    print("  The gateway and the sandbox were not restarted: running chats go on, and keep their own client-side waits until python sdp.py chat stop, then python sdp.py chat start.")
    return 1 if problems else 0


def _step(arguments, what):
    result = _docker(arguments)
    if result.returncode != 0:
        raise Refused(f"{what}: {_last_line(result)}")
    return result


def _make_networks(root, made):
    """Make `sdp-chat-up` and the internal `sdp-chat`; returns the gateway's address on `sdp-chat`. `docker create --ip` needs a network whose subnet was given when it was made (on older Docker versions; 29 also takes one Docker picked), so `sdp-chat` is made once to let Docker pick a free subnet, read, removed, and made again with that subnet."""
    _step(["docker", "network", "create", "--driver", "bridge", "--label", f"{ROOT_LABEL}={root}", UP_NETWORK], f"the network {UP_NETWORK} could not be made")
    made.append(UP_NETWORK)
    made_internal = _docker(internal_network_arguments(root))
    if made_internal.returncode != 0:
        said = _last_line(made_internal)
        if "gateway_mode_ipv4" in said:
            raise Refused(f"Docker refused to make the network {NETWORK} with the machine kept off it. {NEWER_DOCKER}. Docker said: {said}")
        raise Refused(f"the chat's network could not be made: {said}")
    made.append(NETWORK)
    subnet = _subnet()
    _step(["docker", "network", "rm", NETWORK], f"the network {NETWORK} could not be made again with its subnet")
    made.remove(NETWORK)
    _step(internal_network_arguments(root, subnet), f"the network {NETWORK} could not be made again with its subnet {subnet}")
    made.append(NETWORK)
    if _subnet() != subnet:
        raise Refused(f"the network {NETWORK} was not made with the subnet {subnet}")
    return gateway_address(subnet)


def _subnet():
    """The IPv4 subnet of `sdp-chat`, read back and checked by `isolated_subnet`."""
    result = _step(["docker", "network", "inspect", "--format", "{{json .Internal}}\n{{json .Options}}\n{{json .IPAM.Config}}", NETWORK], f"the network {NETWORK} cannot be looked at")
    try:
        internal, options, ipam = (json.loads(line) for line in result.stdout.strip().split("\n"))
    except ValueError:
        raise Refused(f"Docker's answer about the network {NETWORK} cannot be read") from None
    return isolated_subnet(internal, options, ipam)


def _wait_for_gateway(listeners):
    """Wait until the gateway says that each of its `listeners` listens. Raises Refused with its last lines when it ended (it refuses a config it cannot use with its own message, which holds no secret) or did not listen in time."""
    deadline = time.monotonic() + GATEWAY_WAIT_SECONDS
    while True:
        state = _state(GATEWAY_CONTAINER)
        logs = _docker(["docker", "logs", "--tail", str(LOG_TAIL_LINES), GATEWAY_CONTAINER])
        text = (logs.stdout or "") + (logs.stderr or "")
        if state is not None and state[0] == "running" and text.count(" listening on port ") >= listeners:
            return
        if state is None or state[0] != "running" or time.monotonic() > deadline:
            lines = "".join(f"\n    {line}" for line in text.splitlines()[-LOG_TAIL_LINES:])
            raise Refused(f"the gateway {'ended right after its start' if state is None or state[0] != 'running' else f'did not listen within {GATEWAY_WAIT_SECONDS} s'}. Its last lines:{lines}")
        time.sleep(0.2)


def _undo(root, made):
    """Remove what a start made (`made`: container and network names and the compose services of the copies started, in the order made); the databases are detached with the network."""
    problems = []
    copies = {db.chat_service: db for db in DATABASES if db.chat_service}
    for name in reversed(made):
        if name in copies:
            problems += _remove_copy(root, copies[name])[1]
        elif name in CONTAINERS:
            result = _try(["docker", "rm", "--force", name])
            if result.returncode != 0 and not _gone(result):
                problems.append(f"the container {name} could not be removed: {_last_line(result)}")
        else:
            problems += _take_down(name)
    return problems + _gateway_config_removed(root)


def _gateway_config_removed(root):
    """`_remove_gateway_config`, its failure turned into a line of what failed."""
    try:
        _remove_gateway_config(root)
    except Refused as refusal:
        return [refusal.message]
    except OSError:
        return [f"{os.path.join(GATEWAY_FOLDER, CONFIG_NAME)} could not be removed"]
    return []


def _start(root, uid, gid):
    _check_root(root)
    settings = _settings_or_refuse(root)
    # Agent settings can install Claude Code after start, including on a Pi-only deployment.
    with _chat_folder(root, create=False) as chat_fd:
        os.close(_claude_code_folder(chat_fd, create=True))
    seconds = query_seconds(root)
    titles = auto_title(root)
    for image in (GATEWAY_IMAGE, SANDBOX_IMAGE):
        if _docker(["docker", "image", "inspect", "--format", "{{.Id}}", image]).returncode != 0:
            raise Refused(f"the image {image} is missing.\n{SETUP_FIRST}")
    _check_docker_mapping()
    states = {name: _state(name) for name in CONTAINERS}
    networks = {name: _network_root(name) for name in NETWORKS}
    for name, state in states.items():
        if state is not None and not _ours(state, root):
            raise Refused(f"a container named {name} exists that this deployment did not start (another deployment's chat): it was left as it is")
        if state is not None and state[0] == "running":
            raise Refused(f"the chat already runs (its container {name} runs). To start it again: python sdp.py chat stop, then python sdp.py chat start")
    for name, owner in networks.items():
        if owner is not None and owner != root:
            raise Refused(f"a network named {name} exists that this deployment did not make (another deployment's chat): it was left as it is")
    attached, left = _find_databases(root)
    if not attached:
        lines = "".join(f"\n    {db.name}: {why}" for db, why in left)
        raise Refused(f"no database can be read by the chat:{lines}\n  {DATABASE_FIX}")
    queue, queue_why = _find_queue(root)
    secret = None
    if queue is not None:
        try:
            secret = _queue_secret(root)
        except Refused as refusal:
            queue, queue_why = None, refusal.message
    for name, state in states.items():
        if state is not None:
            _step(["docker", "rm", "--force", name], f"the leftover container {name} could not be removed")
            print(f"  Removed the leftover container {name} of an earlier start.")
    for name, owner in networks.items():
        if owner is not None:
            problems = _take_down(name)
            if problems:
                raise Refused(f"the leftover network {name} of an earlier start could not be removed:" + "".join(f"\n    {line}" for line in problems))
            print(f"  Removed the leftover network {name} of an earlier start.")

    made = []
    try:
        address = _make_networks(root, made)
        if queue is not None:
            _write_gateway_secret(root, secret)
        secret = None
        config = gateway_config(address, settings, [db for db, _ in attached], queue[1] if queue is not None else None)
        _write_gateway_config(root, config)
        _step(gateway_arguments(root, uid, gid, address), "the gateway's container could not be created")
        made.append(GATEWAY_CONTAINER)
        _step(["docker", "network", "connect", UP_NETWORK, GATEWAY_CONTAINER], f"the gateway could not be connected to the network {UP_NETWORK}")
        _step(["docker", "start", GATEWAY_CONTAINER], "the gateway did not start")
        _wait_for_gateway(len(config["listeners"]))
        for db, container in attached:
            if db.chat_service:
                made.append(db.chat_service)
                container = _start_copy(root, db, seconds)
            _step(["docker", "network", "connect", "--alias", db.alias, UP_NETWORK, container], f"the MCP server of {db.name} could not be attached")
        if queue is not None:
            _step(["docker", "network", "connect", "--alias", QUEUE_ALIAS, UP_NETWORK, queue[0]], "the query scheduler could not be attached")
        _step(sandbox_arguments(root, uid, gid, address, settings["backend"], [db.name for db, _ in attached], settings["work_cap_gib"], settings.get("model"), queue=queue is not None, query_seconds=seconds, auto_title=titles, legacy_model=settings.get("legacy_model")), "the sandbox's container could not be created")
        made.append(SANDBOX_CONTAINER)
        _step(["docker", "start", SANDBOX_CONTAINER], "the sandbox did not start")
        after = _state(SANDBOX_CONTAINER)
        if after is None or after[0] != "running":
            raise Refused("the sandbox ended right after its start")
    except Refused as failure:
        problems = _undo(root, made)
        print(f"  Error: {failure.message}")
        for line in problems:
            print(f"  Error: {line}")
        print("  What this start made was removed." if not problems else "  What this start made was removed, except what the lines above name.")
        return 1

    print("  The chat is started.")
    print(f"  Back end: {settings['backend']} ({BACKEND_TEXT[settings['backend']]})")
    print(f"  The chat can read: {', '.join(db.name for db, _ in attached)}")
    for db, why in left:
        print(f"    {db.name}: left out: {why}")
    if left:
        print(f"  {DATABASE_FIX}")
    print(f"  Query time limit: {seconds} s on MongoDB and StarRocks, enforced by the database ({QUERY_KEY} in .env, default {DEFAULT_QUERY_SECONDS}). PostgreSQL ignores it (its MCP server keeps its own limit: 30 s in restricted mode, the default).")
    if queue is not None:
        print("  The query queue is attached: the assistant can submit queries to the scheduler (each is approved by its target's auto-accept when that is on, otherwise it waits for a person's approval), see its own and fetch their results.")
    else:
        print(f"  The assistant cannot use the query queue: {queue_why}.")
    print(f"  {CHAT_WINDOW}")
    return 0


def cmd_start(root):
    """`sdp chat start`: make the two networks, write the gateway's config, start the gateway, start the chat's copies of the MongoDB and StarRocks MCP servers (with the query time limit of `CHAT_QUERY_TIMEOUT_SECONDS`) and attach the databases, start the sandbox. Exit code 0 when it was started, 1 with the reason otherwise (what it made is then removed)."""
    try:
        return _start(os.fspath(root), os.getuid(), os.getgid())
    except Refused as refusal:
        print(f"  Error: {refusal.message}")
        return 1


def cmd_stop(root):
    """`sdp chat stop`: stop and remove both containers and the chat's copies of the MCP servers, detach the databases, remove both networks. Exit code 0 when the chat ran, 1 when nothing ran or something could not be removed."""
    try:
        return _stop(os.fspath(root))
    except Refused as refusal:
        print(f"  Error: {refusal.message}")
        return 1


def cmd_rebuild(root):
    """`sdp chat rebuild`: from the saved settings, with no question, build both images as setup does, then stop the chat (when it runs) and start it. A failed build stops nothing. Exit code: start's, or 1 with one line when the chat is not set up or an image could not be built."""
    root = os.fspath(root)
    try:
        _check_root(root)
        _settings_or_refuse(root)
        _build_images(root, "The running chat was not touched")
    except Refused as refusal:
        print(f"  Error: {refusal.message}")
        return 1
    print()
    # Stop's exit code 1 for a chat that did not run is no failure here; when something of the chat could not be stopped, start refuses and says why.
    cmd_stop(root)
    return cmd_start(root)


def _stop(root):
    states = {name: _state(name) for name in CONTAINERS}
    networks = {name: _network_root(name) for name in NETWORKS}
    foreign = [name for name, state in states.items() if state is not None and not _ours(state, root)] + [name for name, owner in networks.items() if owner is not None and owner != root]
    if foreign:
        print(f"  Error: {' and '.join(foreign)} {'belongs' if len(foreign) == 1 else 'belong'} to another deployment's chat: nothing was stopped")
        return 1
    ran = any(state is not None and state[0] == "running" for state in states.values())
    problems = []
    for name in (SANDBOX_CONTAINER, GATEWAY_CONTAINER):
        if states[name] is None:
            continue
        if states[name][0] == "running":
            stopped = _try(["docker", "stop", "-t", "10", name])
            if stopped.returncode != 0 and not _gone(stopped):
                problems.append(f"the container {name} could not be stopped: {_last_line(stopped)}")
        removed = _try(["docker", "rm", "--force", name])
        if removed.returncode != 0 and not _gone(removed):
            problems.append(f"the container {name} could not be removed: {_last_line(removed)}")
    copies = 0
    for db in DATABASES:
        if db.chat_service:
            count, failed = _remove_copy(root, db)
            copies, problems = copies + count, problems + failed
    for name in (UP_NETWORK, NETWORK):
        if networks[name] is not None:
            problems += _take_down(name)
    problems += _gateway_config_removed(root)
    for line in problems:
        print(f"  Error: {line}")
    if problems:
        return 1
    if not ran:
        left = copies or any(state is not None for state in states.values()) or any(owner is not None for owner in networks.values())
        print("  The chat is not running." + (" What an earlier start left was removed." if left else ""))
        return 1
    print("  The chat has stopped. The databases are detached from it.")
    return 0


def measure(folder_fd, limit=None):
    """(the sum of the sizes of the regular files under the folder `folder_fd`, True), or (the sum so far, False) when it holds more than `limit` entries (`WALK_LIMIT` by default) or the tree moved under the walk. Names are counted when they are listed, so no more than `limit` are held (and one more read to tell that there are more). Iterative and one descriptor at a time: each folder is opened relative to the one above without following a link and checked to be the folder that was looked at; the way back up is `..`, checked against the folder it came from; a link is counted as an entry and never followed; a folder that cannot be opened is passed over."""
    limit = WALK_LIMIT if limit is None else limit
    fd = os.dup(folder_fd)
    total = seen = 0

    def names(fd):
        """The names of the folder `fd`, at most what is left of the bound (they are counted here); None when it holds more (one more name is read to tell)."""
        nonlocal seen
        with os.scandir(fd) as entries:
            listed = [entry.name for entry in itertools.islice(entries, limit - seen)]
            if len(listed) == limit - seen and next(entries, None) is not None:
                return None
        seen += len(listed)
        return listed

    try:
        info = os.fstat(fd)
        first = names(fd)
        if first is None:
            return total, False
        stack = [((info.st_dev, info.st_ino), first)]
        while stack:
            pending = stack[-1][1]
            if pending:
                name = pending.pop()
                try:
                    entry = os.stat(name, dir_fd=fd, follow_symlinks=False)
                except OSError:
                    continue
                if stat.S_ISREG(entry.st_mode):
                    total += entry.st_size
                if not stat.S_ISDIR(entry.st_mode):
                    continue
                try:
                    child = os.open(name, _DIRECTORY_FLAGS, dir_fd=fd)
                except OSError:
                    continue
                opened = os.fstat(child)
                try:
                    if (opened.st_dev, opened.st_ino) != (entry.st_dev, entry.st_ino):
                        raise OSError()
                    listing = names(child)
                except OSError:
                    os.close(child)
                    continue
                if listing is None:
                    os.close(child)
                    return total, False
                os.close(fd)
                fd = child
                stack.append(((entry.st_dev, entry.st_ino), listing))
                continue
            stack.pop()
            if not stack:
                break
            up = os.open("..", _DIRECTORY_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = up
            if (os.fstat(fd).st_dev, os.fstat(fd).st_ino) != stack[-1][0]:
                return total, False
    finally:
        os.close(fd)
    return total, True


def _size_text(size):
    for unit, factor in (("GiB", 1 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)):
        if size >= factor:
            return f"{size / factor:.1f} {unit}"
    return f"{size} B"


def _work_line(root, cap):
    try:
        with _chat_folder(root, create=False) as chat_fd:
            work_fd = None if chat_fd is None else _subfolder(chat_fd, WORK_NAME, os.path.join(CHAT_FOLDER, WORK_NAME), create=False)
            if work_fd is None:
                return "Work folder: missing"
            try:
                size, complete = measure(work_fd)
            finally:
                os.close(work_fd)
    except (Refused, OSError) as error:
        return f"Work folder: cannot be measured ({error.message if isinstance(error, Refused) else 'it cannot be read'})"
    of_cap = f"the soft cap of {cap} GiB" if cap else "no saved soft cap"
    if not complete:
        return f"Work folder: more than {_size_text(size)} (more than {WALK_LIMIT:,} entries, or it changed while it was measured; not all counted), against {of_cap}"
    over = " (over the soft cap)" if cap and size > cap * (1 << 30) else ""
    return f"Work folder: {_size_text(size)} of {of_cap}{over}"


def _started_ports(root):
    """The ports of the MCP listeners of the gateway's config (written at start)."""
    try:
        with _chat_folder(root, create=False) as chat_fd:
            gateway_fd = None if chat_fd is None else _subfolder(chat_fd, GATEWAY_NAME, GATEWAY_FOLDER, create=False)
            if gateway_fd is None:
                return set()
            try:
                table = gateway_table.parse(json.loads(files.read_file(gateway_fd, CONFIG_NAME, CONFIG_MAX_BYTES) or b"null"))
            finally:
                os.close(gateway_fd)
    except (Refused, files.BrokerFileError, gateway_table.ConfigError, ValueError):
        return set()
    return {lst.port for lst in table.listeners if lst.kind == gateway_table.MCP}


def _started_databases(root):
    """The names of the databases the gateway's config (written at start) has a listener for."""
    ports = _started_ports(root)
    return [db.name for db in DATABASES if db.port in ports]


def cmd_status(root):
    """`sdp chat status`: whether each container runs, the back end, the databases attached now (and those dropped since the start), whether the query scheduler is attached now, the work folder's size against the soft cap. Exit code 0 when both containers run, 1 otherwise."""
    root = os.fspath(root)
    running = {}
    for name, shown in ((GATEWAY_CONTAINER, "Gateway"), (SANDBOX_CONTAINER, "Sandbox")):
        try:
            state = _state(name)
        except Refused as refusal:
            print(f"  Error: {refusal.message}")
            state = None
        running[name] = _ours(state, root) and state[0] == "running"
        foreign = state is not None and not _ours(state, root)
        print(f"  {shown}: {'running' if running[name] else 'not running'}{f' (a container named {name} belongs to another deployment)' if foreign else ''}")
    try:
        with _chat_folder(root, create=False) as chat_fd:
            settings = _previous(chat_fd)
    except Refused as refusal:
        print(f"  Error: {refusal.message}")
        settings = {}
    backend = settings.get("backend")
    print(f"  Back end: {f'{backend} ({BACKEND_TEXT[backend]})' if backend else 'not set up'}")
    if backend is None:
        print(SETUP_FIRST)
    if running[GATEWAY_CONTAINER]:
        try:
            listing = _docker(["docker", "ps", "--no-trunc", "--filter", f"network={UP_NETWORK}", "--filter", f"label={PROJECT_LABEL}={COMPOSE_PROJECT}", "--format", COMPOSE_FORMAT])
        except Refused as refusal:
            listing = subprocess.CompletedProcess([], 1, "", refusal.message)
        if listing.returncode != 0:
            print(f"  Error: Docker cannot say which databases are attached: {_last_line(listing)}")
        else:
            services = {service for _, service in compose_containers(listing.stdout, root)}
            now = [db.name for db in DATABASES if db.service in services or db.chat_service in services]
            print(f"  Databases the chat can read now: {', '.join(now) or 'none'}")
            for name in _started_databases(root):
                if name not in now:
                    print(f"    {name}: dropped since the start (its container was stopped or replaced). To attach it again: python sdp.py chat stop, then python sdp.py chat start")
            queue_now = JOBS_SERVICE in services
            print(f"  Query queue for the assistant: {'attached' if queue_now else 'not attached'}")
            if not queue_now and QUEUE_PORT in _started_ports(root):
                print("    the query scheduler: dropped since the start (its container was stopped or replaced). To attach it again: python sdp.py chat stop, then python sdp.py chat start")
    print(f"  {_work_line(root, settings.get('work_cap_gib'))}")
    return 0 if all(running.values()) else 1
