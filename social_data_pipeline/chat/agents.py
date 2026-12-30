"""The live deployment catalog and dispatch of a turn or title to exactly one agent."""

import json
import os
import re
import tempfile

from . import claude, openai

PI_MODEL = re.compile(r"(codex|api|compatible):[\x21-\x7e]{1,200}")
PI_COMMAND = ["node", os.path.join(os.path.dirname(__file__), "pi.mjs")]


def pi_request(gateway, model, question, system, *, tools=(), history=(), limit=1, title=False):
    route, _, name = model.partition(":")
    return (json.dumps({"gateway": gateway, "route": route, "id": name, "question": question, "system": system, "tools": tools, "history": history, "limit": limit, "title": title}) + "\n").encode("ascii")


class Pi(openai.OpenAICompatible):
    def turn(self, *args, **kwargs):
        process, translator = super().turn(*args, **kwargs)
        process.env["SDP_CHAT_PI"] = "1"
        return process, translator

    def title(self, text, seconds=claude.TITLE_SECONDS):
        data = pi_request(self.gateway, self.model, text, claude.TITLE_INSTRUCTION, title=True)
        with tempfile.TemporaryDirectory(prefix="sdp-title-") as folder:
            env = {"PATH": claude.PATH, "HOME": folder, "TMPDIR": folder, "PI_OFFLINE": "1"}
            return claude.title_of(claude.run_bounded(PI_COMMAND, env, folder, data, seconds))


class Agents:
    name = "agents"

    def __init__(self, gateway, databases, folder, legacy_model, *, queue=False, query_seconds=None):
        self.folder = folder
        self.legacy_model = legacy_model
        self.claude = claude.ClaudeCode(gateway, databases, queue=queue, query_seconds=query_seconds)
        self.transcript = self.claude.transcript

    def catalog(self):
        """The host replaces this file on a read-only mount. Missing or invalid means no choices."""
        try:
            with open(os.path.join(self.folder, "agents.json"), encoding="utf-8") as file:
                doc = json.load(file)
            models, default = doc["models"], doc["default"]
            if isinstance(models, list) and len(models) <= 64 and all(isinstance(m, str) and (m in claude.MODELS or PI_MODEL.fullmatch(m)) for m in models) and default in models:
                return tuple(models), default
        except (OSError, ValueError, TypeError, KeyError, RecursionError):
            pass
        return (), None

    def saved_model(self, model, migrated, *, resume=False, history=False):
        if migrated:
            if isinstance(model, str) and (model in claude.MODELS or PI_MODEL.fullmatch(model)):
                return model
            return None
        # A Claude session is stronger evidence than the deployment's old default. Legacy API ids can themselves resemble aliases or route prefixes.
        if resume:
            return model if model in claude.MODELS else "sonnet"
        if model is None:
            if self.legacy_model:
                return "compatible:" + self.legacy_model
            # History identifies an API chat but not its endpoint model. Never infer that from today's connected, potentially paid choices.
            return None if history else "sonnet"
        if model in claude.MODELS and not history and model != self.legacy_model:
            return model
        if isinstance(model, str) and PI_MODEL.fullmatch("compatible:" + model):
            return "compatible:" + model
        return None

    def select(self, model):
        if model in claude.MODELS:
            return self.claude
        return Pi(self.claude.gateway, model, self.claude.databases, queue=self.claude.queue, query_seconds=self.claude.query_seconds)

    def title(self, text, seconds, model):
        backend = self.select(model)
        if backend is self.claude:
            return backend.title(text, seconds, model)
        return backend.title(text, seconds)
