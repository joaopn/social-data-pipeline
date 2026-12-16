"""Tests for `db recover-password --regenerate-ro` and the keep-existing
RO password default on setup reconfigure.

These close the "lost RO credentials" gap: without an RO regeneration
path, the only recovery for a missing or known-leaked `.ro_credentials`
was a full `db unsetup` + `db setup` cycle.

Pinned behavior:
- `_regenerate_ro_credentials_for` writes a fresh password atomically to
  every target DB's data path (one shared password — same model as setup).
- `cmd_db_recover_password --regenerate-ro` writes new cred files inside
  each DB branch before the final restart so the entrypoint's RO sync
  block applies the new password without an extra round-trip.
- `cmd_db_recover_password` without the flag leaves cred files alone
  (the flag is the only opt-in for RO regeneration).
- `_needs_admin_password` (used by recover-password's gate) covers the
  "jobs UI auth on, no DB auth" case so jobs-only installs have a
  recovery path.
- Setup reconfigure flow defaults the RO password to "keep existing"
  rather than silently rotating it on every `db setup` re-run.

Bug class: silent rotation, missing recovery paths.
"""

from __future__ import annotations

import subprocess

import sdp


# ── _regenerate_ro_credentials_for ─────────────────────────────────────────


def test_regenerate_ro_writes_given_password(monkeypatch, tmp_path):
    """Passing an explicit password writes that password to each target's data path."""
    pg_path = tmp_path / "pg"
    pg_path.mkdir()
    monkeypatch.setattr(
        sdp, "load_env",
        lambda: {"PGDATA_PATH": str(pg_path)},
    )

    out = sdp._regenerate_ro_credentials_for(["postgres"], password="explicit-pw")

    assert out == "explicit-pw"
    assert (pg_path / ".ro_credentials").read_text() == "explicit-pw\n"


def test_regenerate_ro_generates_password_when_omitted(monkeypatch, tmp_path):
    """Omitting `password` triggers `secrets.token_urlsafe(24)` and returns it."""
    pg_path = tmp_path / "pg"
    pg_path.mkdir()
    monkeypatch.setattr(
        sdp, "load_env",
        lambda: {"PGDATA_PATH": str(pg_path)},
    )

    out = sdp._regenerate_ro_credentials_for(["postgres"])

    # token_urlsafe(24) decodes to 32 base64url characters.
    assert isinstance(out, str)
    assert len(out) >= 30
    assert (pg_path / ".ro_credentials").read_text() == out + "\n"


def test_regenerate_ro_writes_to_multiple_targets(monkeypatch, tmp_path):
    """One shared password is written to every target's data path."""
    pg = tmp_path / "pg"
    mg = tmp_path / "mg"
    sr = tmp_path / "sr"
    for p in (pg, mg, sr):
        p.mkdir()
    monkeypatch.setattr(
        sdp, "load_env",
        lambda: {
            "PGDATA_PATH": str(pg),
            "MONGO_DATA_PATH": str(mg),
            "STARROCKS_DATA_PATH": str(sr),
        },
    )

    sdp._regenerate_ro_credentials_for(
        ["postgres", "mongo", "starrocks"], password="shared",
    )

    for p in (pg, mg, sr):
        assert (p / ".ro_credentials").read_text() == "shared\n"


# ── cmd_db_recover_password integration ────────────────────────────────────


def test_recover_password_with_regenerate_ro_writes_cred_files(monkeypatch, tmp_path):
    """`recover-password --regenerate-ro` writes new .ro_credentials for
    each DB with auth + ro_user. The file must be in place *before* the
    final restart so the entrypoint's RO sync block reads the new pw."""
    pg_path = tmp_path / "pg"
    pg_path.mkdir()

    monkeypatch.setattr(sdp, "ROOT", tmp_path)
    monkeypatch.setattr(sdp, "CONFIG_DIR", tmp_path / "config")
    (tmp_path / "config" / "postgres").mkdir(parents=True)
    # Recovery leaves pg_hba.local.conf alone; it is written here as setup writes it.
    (tmp_path / "config" / "postgres" / "pg_hba.local.conf").write_text(
        "host all all 0.0.0.0/0 scram-sha-256\n"
    )

    monkeypatch.setattr(
        sdp, "load_env",
        lambda: {"PGDATA_PATH": str(pg_path), "POSTGRES_PORT": "5432", "DB_NAME": "datasets"},
    )
    monkeypatch.setattr(sdp, "_needs_admin_password", lambda: True)
    monkeypatch.setattr(sdp, "_get_configured_db_services", lambda: ["postgres"])
    monkeypatch.setattr(
        sdp, "_load_db_yaml",
        lambda name: {"auth": True, "ro_username": "readonly"},
    )

    # Simulate the user typing a fresh admin password.
    monkeypatch.setattr("sdp.getpass", lambda prompt="": "new-admin-pw")
    # Stub out compose + subprocess so we don't actually start containers.
    monkeypatch.setattr(
        sdp, "docker_compose",
        lambda *a, **kw: subprocess.CompletedProcess(args=a, returncode=0),
    )
    monkeypatch.setattr(
        subprocess, "run",
        lambda *a, **kw: subprocess.CompletedProcess(a, 0, stdout="", stderr=""),
    )

    args = type("A", (), {"regenerate_ro": True})()
    rc = sdp.cmd_db_recover_password(args)

    assert rc == 0
    cred = pg_path / ".ro_credentials"
    assert cred.exists()
    # New password is non-empty and not the admin password (different secret).
    content = cred.read_text().strip()
    assert content
    assert content != "new-admin-pw"


def test_recover_password_without_regenerate_ro_does_not_touch_cred(monkeypatch, tmp_path):
    """Without `--regenerate-ro`, the cred file must NOT be rewritten —
    the flag is the only opt-in for RO regeneration."""
    pg_path = tmp_path / "pg"
    pg_path.mkdir()
    (pg_path / ".ro_credentials").write_text("preserved-ro-pw\n")

    monkeypatch.setattr(sdp, "ROOT", tmp_path)
    monkeypatch.setattr(sdp, "CONFIG_DIR", tmp_path / "config")
    (tmp_path / "config" / "postgres").mkdir(parents=True)
    (tmp_path / "config" / "postgres" / "pg_hba.local.conf").write_text("trust\n")

    monkeypatch.setattr(
        sdp, "load_env",
        lambda: {"PGDATA_PATH": str(pg_path), "POSTGRES_PORT": "5432", "DB_NAME": "datasets"},
    )
    monkeypatch.setattr(sdp, "_needs_admin_password", lambda: True)
    monkeypatch.setattr(sdp, "_get_configured_db_services", lambda: ["postgres"])
    monkeypatch.setattr(
        sdp, "_load_db_yaml",
        lambda name: {"auth": True, "ro_username": "readonly"},
    )
    monkeypatch.setattr("sdp.getpass", lambda prompt="": "new-admin-pw")
    monkeypatch.setattr(
        sdp, "docker_compose",
        lambda *a, **kw: subprocess.CompletedProcess(args=a, returncode=0),
    )
    monkeypatch.setattr(
        subprocess, "run",
        lambda *a, **kw: subprocess.CompletedProcess(a, 0, stdout="", stderr=""),
    )

    args = type("A", (), {"regenerate_ro": False})()
    rc = sdp.cmd_db_recover_password(args)

    assert rc == 0
    assert (pg_path / ".ro_credentials").read_text() == "preserved-ro-pw\n"


def test_postgres_recovery_writes_no_trust_rule_and_no_password_in_argv(monkeypatch, tmp_path):
    """Bug class: recovery that opens the published port to anyone, or shows the new password in the host's process list. PostgreSQL recovery sets the password over the local socket: `pg_hba.local.conf` is never rewritten (not even during the run), and the password reaches psql only through the exec's environment."""
    monkeypatch.setattr(sdp, "ROOT", tmp_path)
    monkeypatch.setattr(sdp, "CONFIG_DIR", tmp_path / "config")
    hba = tmp_path / "config" / "postgres" / "pg_hba.local.conf"
    hba.parent.mkdir(parents=True)
    original = b"local all all trust\nhost all all 0.0.0.0/0 scram-sha-256\n"
    hba.write_bytes(original)
    monkeypatch.setattr(sdp, "load_env", lambda: {"PGDATA_PATH": str(tmp_path), "POSTGRES_PORT": "55432", "DB_NAME": "datasets"})
    monkeypatch.setattr(sdp, "_needs_admin_password", lambda: True)
    monkeypatch.setattr(sdp, "_get_configured_db_services", lambda: ["postgres"])
    monkeypatch.setattr(sdp, "_load_db_yaml", lambda name: {"auth": True})
    monkeypatch.setattr("sdp.getpass", lambda prompt="": "made-up-new-pw")
    calls, seen_hba = [], []

    def record(argv, kwargs):
        calls.append((list(argv), kwargs))
        seen_hba.append(hba.read_bytes())
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    monkeypatch.setattr(sdp, "docker_compose", lambda *a: record(["docker", "compose", *a], {}))
    monkeypatch.setattr(subprocess, "run", lambda argv, **kw: record(argv, kw))

    assert sdp.cmd_db_recover_password(type("A", (), {"regenerate_ro": False})()) == 0

    assert hba.read_bytes() == original and set(seen_hba) == {original}
    assert not (hba.parent / "pg_hba.local.conf.recovery_bak").exists()
    assert not any("made-up-new-pw" in " ".join(argv) for argv, _ in calls)
    alter = [(argv, kw) for argv, kw in calls if "ALTER USER postgres" in (kw.get("input") or "")]
    assert len(alter) == 1
    argv, kw = alter[0]
    assert argv[argv.index("-e") + 1] == "SDP_NEW_PASSWORD" and kw["env"]["SDP_NEW_PASSWORD"] == "made-up-new-pw"
    # The entrypoint re-sets the password at start, so recovery ends with the container recreated.
    assert [argv for argv, _ in calls if argv[:2] == ["docker", "compose"] and "--profile" in argv][-2:] == [
        ["docker", "compose", "--profile", "postgres", "down", "--timeout", "30"],
        ["docker", "compose", "--profile", "postgres", "up", "-d"],
    ]


def test_starrocks_recovery_failure_restores_conf_and_restarts_with_auth(monkeypatch, tmp_path):
    """Bug class: a failed recovery that leaves StarRocks running with auth checks off, or serving them on a published port. The auth-off server is a one-off `run` (no published ports) reached on its own port 9030, the password is escaped as the entrypoint escapes it, and after a failed ALTER the original `fe.local.conf` is back, byte for byte, before the auth-off container is stopped and removed (so an interrupted stop cannot leave auth checks off), and StarRocks is started on it."""
    monkeypatch.setattr(sdp, "ROOT", tmp_path)
    monkeypatch.setattr(sdp, "CONFIG_DIR", tmp_path / "config")
    fe_conf = tmp_path / "config" / "starrocks" / "fe.local.conf"
    fe_conf.parent.mkdir(parents=True)
    original = b"sys_log_level = INFO\n"
    fe_conf.write_bytes(original)
    monkeypatch.setattr(sdp, "load_env", lambda: {"STARROCKS_PORT": "59030", "STARROCKS_DATA_PATH": str(tmp_path)})
    monkeypatch.setattr(sdp, "_needs_admin_password", lambda: True)
    monkeypatch.setattr(sdp, "_get_configured_db_services", lambda: ["starrocks"])
    monkeypatch.setattr(sdp, "_load_db_yaml", lambda name: {"auth": True})
    monkeypatch.setattr("sdp.getpass", lambda prompt="": "made\\up'pw")
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    compose, alters, events = [], [], []

    def compose_call(*args):
        compose.append((args, b"enable_auth_check = false" in fe_conf.read_bytes()))
        events.append((args[2], compose[-1][1]))
        return subprocess.CompletedProcess(args, 0)

    def run(argv, **kw):
        if argv[:2] in (["docker", "stop"], ["docker", "rm"]) and "sdp-starrocks-recovery" in argv:
            events.append((argv[1], b"enable_auth_check = false" in fe_conf.read_bytes()))
        if argv[:2] == ["docker", "inspect"]:
            return subprocess.CompletedProcess(argv, 0, stdout="running healthy\n", stderr="")
        if "ALTER USER root" in " ".join(argv) + (kw.get("input") or ""):
            alters.append((list(argv), kw.get("input")))
            return subprocess.CompletedProcess(argv, 1, stdout="", stderr="")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    monkeypatch.setattr(sdp, "docker_compose", compose_call)
    monkeypatch.setattr(subprocess, "run", run)

    assert sdp.cmd_db_recover_password(type("A", (), {"regenerate_ro": False})()) == 1

    assert fe_conf.read_bytes() == original
    assert not (fe_conf.parent / "fe.local.conf.recovery_bak").exists()
    assert [args for args, auth_off in compose if auth_off] == [("--profile", "starrocks", "run", "-d", "--no-deps", "--name", "sdp-starrocks-recovery", "starrocks")]
    assert compose[-1] == (("--profile", "starrocks", "up", "-d"), False)
    assert events[-3:] == [("stop", False), ("rm", False), ("up", False)]
    (argv, sql), = alters
    assert argv[argv.index("-P") + 1] == "9030" and "made\\\\up''pw" in sql


def test_starrocks_recovery_repairs_a_conf_left_by_a_killed_run(monkeypatch, tmp_path):
    """Bug class: a killed recovery that leaves auth checks off for every later start, or a repair that throws away what was edited since. Recovery removes only the auth-off block a killed run appended, keeps a later edit of `fe.local.conf`, and deletes the stale backup instead of restoring it."""
    monkeypatch.setattr(sdp, "ROOT", tmp_path)
    monkeypatch.setattr(sdp, "CONFIG_DIR", tmp_path / "config")
    fe_conf = tmp_path / "config" / "starrocks" / "fe.local.conf"
    fe_conf.parent.mkdir(parents=True)
    (fe_conf.parent / "fe.local.conf.recovery_bak").write_text("sys_log_level = INFO\n")
    fe_conf.write_text("sys_log_level = INFO\n\n# TEMPORARY — auth bypass for password recovery\nenable_auth_check = false\nqe_max_connection = 512\n")
    monkeypatch.setattr(sdp, "load_env", lambda: {"STARROCKS_PORT": "59030", "STARROCKS_DATA_PATH": str(tmp_path)})
    monkeypatch.setattr(sdp, "_needs_admin_password", lambda: True)
    monkeypatch.setattr(sdp, "_get_configured_db_services", lambda: ["starrocks"])
    monkeypatch.setattr(sdp, "_load_db_yaml", lambda name: {"auth": True})
    monkeypatch.setattr("sdp.getpass", lambda prompt="": "made-up-pw")
    monkeypatch.setattr("time.sleep", lambda seconds: None)
    monkeypatch.setattr(sdp, "docker_compose", lambda *a: subprocess.CompletedProcess(a, 0))
    monkeypatch.setattr(subprocess, "run", lambda argv, **kw: subprocess.CompletedProcess(argv, 0, stdout="running healthy\n" if argv[:2] == ["docker", "inspect"] else "", stderr=""))

    assert sdp.cmd_db_recover_password(type("A", (), {"regenerate_ro": False})()) == 0

    assert fe_conf.read_text() == "sys_log_level = INFO\nqe_max_connection = 512\n"
    assert not (fe_conf.parent / "fe.local.conf.recovery_bak").exists()


# ── mongo recovery container config alignment ──────────────────────────────
#
# Twice now the recovery mongod has drifted from the real mongod's storage
# config and silently corrupted the dataset:
#  - first miss: --directoryperdb absent → mongod refused to open the
#    existing dataset (visible failure; still bad UX)
#  - second miss: zstd journalCompressor/blockCompressor absent → the
#    recovery container wrote snappy-compressed journal entries that the
#    real mongod (configured for zstd) could not decompress on next start,
#    leaving WiredTiger fatally broken
#
# Root cause class: re-encoding the real container's invocation as a
# bespoke flag list. The fix is to mount mongod.conf and load it via
# --config, so any future config change in the real container is picked
# up by recovery automatically. These tests pin that contract and ban the
# CLI flags that would re-open the drift door.


def _capture_recover_password_calls(monkeypatch, tmp_path, mongo_path):
    """Run cmd_db_recover_password through the mongo branch and return every
    captured subprocess.run argv (so individual tests can assert against
    the docker-run-recovery-container call shape)."""
    monkeypatch.setattr(sdp, "ROOT", tmp_path)
    monkeypatch.setattr(sdp, "CONFIG_DIR", tmp_path / "config")
    # Real mongod.conf must exist on disk — the recovery code refuses to
    # start without it (better failure mode than docker bind-mounting an
    # auto-created empty dir as the config file).
    (tmp_path / "config" / "mongo").mkdir(parents=True)
    (tmp_path / "config" / "mongo" / "mongod.conf").write_text(
        "storage:\n  directoryPerDB: true\n  wiredTiger:\n"
        "    engineConfig:\n      journalCompressor: zstd\n"
        "    collectionConfig:\n      blockCompressor: zstd\n"
    )
    # A pg_hba.local.conf is required by the PG branch's safety check —
    # we disable PG below via _get_configured_db_services, so this is
    # belt-and-suspenders.
    (tmp_path / "config" / "postgres").mkdir(parents=True, exist_ok=True)

    monkeypatch.setattr(
        sdp, "load_env",
        lambda: {
            "MONGO_DATA_PATH": str(mongo_path),
            "MONGO_ADMIN_USER": "admin",
            "MONGO_CACHE_SIZE_GB": "1",
        },
    )
    monkeypatch.setattr(sdp, "_needs_admin_password", lambda: True)
    monkeypatch.setattr(sdp, "_get_configured_db_services", lambda: ["mongo"])
    monkeypatch.setattr(
        sdp, "_load_db_yaml",
        lambda name: {"auth": True, "ro_username": "readonly"} if name == "mongo" else {},
    )
    monkeypatch.setattr("sdp.getpass", lambda prompt="": "new-admin-pw")
    monkeypatch.setattr(
        sdp, "docker_compose",
        lambda *a, **kw: subprocess.CompletedProcess(args=a, returncode=0),
    )

    captured = []

    def fake_run(*args, **kwargs):
        captured.append(args[0] if args else [])
        return subprocess.CompletedProcess(
            args[0] if args else [], 0, stdout="", stderr=""
        )

    monkeypatch.setattr(subprocess, "run", fake_run)

    args = type("A", (), {"regenerate_ro": False})()
    rc = sdp.cmd_db_recover_password(args)
    return rc, captured


def _recovery_run_argv(captured):
    """The single `docker run -d ... sdp-mongo-recovery ...` call argv."""
    matches = [
        argv for argv in captured
        if isinstance(argv, list)
        and len(argv) >= 3
        and argv[0:3] == ["docker", "run", "-d"]
        and "sdp-mongo-recovery" in argv
    ]
    assert len(matches) == 1, (
        f"Expected exactly one recovery container creation, got {len(matches)}:\n"
        f"{matches}"
    )
    return matches[0]


def test_mongo_recovery_loads_real_mongod_conf(monkeypatch, tmp_path):
    """The recovery container must read the real config/mongo/mongod.conf
    so storage layout + compressors stay in sync with the running mongo.

    Without this, any future config knob added to mongod.conf (a new
    compressor, FCV pin, journal format change, …) silently diverges in
    the recovery container and corrupts the dataset on the next real
    start. The mount + --config invocation is the only thing keeping the
    two in lockstep.
    """
    mongo_path = tmp_path / "mongo"
    (mongo_path / "db").mkdir(parents=True)
    rc, captured = _capture_recover_password_calls(monkeypatch, tmp_path, mongo_path)
    assert rc == 0

    argv = _recovery_run_argv(captured)

    # The config file is mounted from the host into the same container
    # path the real compose service uses (docker-compose.yml line 220).
    expected_mount = (
        f"{tmp_path / 'config' / 'mongo' / 'mongod.conf'}"
        f":/etc/mongo/config/mongod.conf:ro"
    )
    assert expected_mount in argv, (
        f"mongod.conf not bind-mounted into recovery container. argv:\n{argv}"
    )

    # mongod is invoked with --config pointing at that same path.
    assert "--config" in argv, "mongod must be started with --config"
    config_idx = argv.index("--config")
    assert argv[config_idx + 1] == "/etc/mongo/config/mongod.conf", (
        f"--config must point at the mounted mongod.conf, got: "
        f"{argv[config_idx + 1]}"
    )


def test_mongo_recovery_does_not_pass_drift_prone_cli_flags(monkeypatch, tmp_path):
    """Pin the ban: no CLI flag that duplicates / overrides a mongod.conf
    setting may appear in the recovery container's argv. Every such flag
    is a future drift incident waiting to happen — `--directoryperdb`
    drifted, `--journalCompressor` would have drifted, and so on. If a
    future contributor adds one, they must instead update mongod.conf
    so the real and recovery containers stay in lockstep.

    --wiredTigerCacheSizeGB is the documented exception: it is sourced
    from .env (MONGO_CACHE_SIZE_GB) and mirrors the wrapper's behavior
    at config/mongo/entrypoint-wrapper.sh line 14.
    """
    mongo_path = tmp_path / "mongo"
    (mongo_path / "db").mkdir(parents=True)
    _, captured = _capture_recover_password_calls(monkeypatch, tmp_path, mongo_path)

    argv = _recovery_run_argv(captured)
    forbidden = [
        # Storage layout — drifted once already.
        "--directoryperdb",
        # Listening config — comes from mongod.conf:net.bindIp.
        "--bind_ip",
        # Compressors — drifted once already.
        "--journalCompressor",
        "--wiredTigerJournalCompressor",
        "--blockCompressor",
        "--wiredTigerCollectionBlockCompressor",
        # Engine — pinning to the wrong default would corrupt on restart.
        "--storageEngine",
    ]
    leaked = [flag for flag in forbidden if flag in argv]
    assert not leaked, (
        f"Forbidden mongod CLI flags in recovery argv: {leaked}\n"
        f"These belong in config/mongo/mongod.conf so the recovery and "
        f"real containers stay in lockstep.\n"
        f"Full argv:\n{argv}"
    )


def test_mongo_recovery_aborts_when_mongod_conf_missing(monkeypatch, tmp_path):
    """When config/mongo/mongod.conf is missing, the recovery flow must
    abort cleanly rather than letting docker auto-create an empty bind-
    mount source dir at the host path. Without this check, a missing
    config file would silently morph into a directory and the recovery
    container would fail later with a confusing 'is a directory' error.
    """
    mongo_path = tmp_path / "mongo"
    (mongo_path / "db").mkdir(parents=True)

    monkeypatch.setattr(sdp, "ROOT", tmp_path)
    monkeypatch.setattr(sdp, "CONFIG_DIR", tmp_path / "config")
    # Deliberately NOT creating config/mongo/mongod.conf.
    (tmp_path / "config" / "postgres").mkdir(parents=True)

    monkeypatch.setattr(
        sdp, "load_env",
        lambda: {
            "MONGO_DATA_PATH": str(mongo_path),
            "MONGO_ADMIN_USER": "admin",
            "MONGO_CACHE_SIZE_GB": "1",
        },
    )
    monkeypatch.setattr(sdp, "_needs_admin_password", lambda: True)
    monkeypatch.setattr(sdp, "_get_configured_db_services", lambda: ["mongo"])
    monkeypatch.setattr(
        sdp, "_load_db_yaml",
        lambda name: {"auth": True, "ro_username": "readonly"},
    )
    monkeypatch.setattr("sdp.getpass", lambda prompt="": "new-admin-pw")
    monkeypatch.setattr(
        sdp, "docker_compose",
        lambda *a, **kw: subprocess.CompletedProcess(args=a, returncode=0),
    )

    captured = []

    def fake_run(*args, **kwargs):
        captured.append(args[0] if args else [])
        return subprocess.CompletedProcess(
            args[0] if args else [], 0, stdout="", stderr=""
        )

    monkeypatch.setattr(subprocess, "run", fake_run)

    rc = sdp.cmd_db_recover_password(type("A", (), {"regenerate_ro": False})())
    assert rc == 1

    # The recovery container must NOT have been created.
    recovery_runs = [
        argv for argv in captured
        if isinstance(argv, list) and "sdp-mongo-recovery" in argv
        and argv[0:3] == ["docker", "run", "-d"]
    ]
    assert recovery_runs == [], (
        f"Recovery container created despite missing mongod.conf:\n{recovery_runs}"
    )


def test_recover_password_gate_covers_jobs_only_auth(monkeypatch):
    """The gate is `_needs_admin_password`, which is True when only the
    jobs UI has auth on (no DB auth). This gives jobs-only installs a
    recovery path for the admin password — they share it with the jobs
    UI even though no DB requires it."""
    monkeypatch.setattr(sdp, "_is_auth_enabled", lambda: False)
    monkeypatch.setattr(sdp, "_is_jobs_auth_enabled", lambda: True)

    # _needs_admin_password ORs both, so the gate must let us through.
    assert sdp._needs_admin_password() is True


# ── setup reconfigure: keep existing RO password by default ────────────────
#
# We test `_resolve_ro_password` directly rather than the full
# `run_questionnaire` flow. The questionnaire has dozens of unrelated
# prompts (PGTune paste, mongo cache, SR FE heap, …) that would have to
# be mocked one-by-one and that change every time setup grows a new
# question. The keep-existing-RO logic lives in the helper, so we pin
# its contract there and trust the questionnaire to call it.


def test_resolve_ro_returns_existing_when_kept(monkeypatch, tmp_path):
    """Same username + cred file present + user accepts default → keep.
    Closes the silent-rotation default that re-rolled the password on
    every `db setup` re-run.
    """
    from social_data_pipeline.setup import db as db_setup

    pg_path = tmp_path / "pg"
    pg_path.mkdir()
    (pg_path / ".ro_credentials").write_text("preserved-ro-pw\n")

    prompts = []

    def fake_ask_bool(label, default, tag=None):
        prompts.append((tag, default))
        return default  # accept whatever the default is

    monkeypatch.setattr(db_setup, "ask_bool", fake_ask_bool)

    pw = db_setup._resolve_ro_password(
        "readonly",
        {
            "auth_enabled": True,
            "ro_username": "readonly",
            "pgdata_path": str(pg_path),
        },
    )

    assert pw == "preserved-ro-pw"
    # Pinned: the new keep-existing prompt fires with default True.
    assert ("db_ro_keep_existing", True) in prompts
    # Auto-generate prompt must not be reached — keep-existing is the only path.
    assert ("db_ro_auto_password", True) not in prompts


def test_resolve_ro_username_changed_skips_keep_prompt(monkeypatch, tmp_path):
    """A username change is a different DB role; the existing password
    doesn't apply. The keep-existing prompt is suppressed entirely and
    the existing auto-generate path runs.
    """
    from social_data_pipeline.setup import db as db_setup

    pg_path = tmp_path / "pg"
    pg_path.mkdir()
    (pg_path / ".ro_credentials").write_text("preserved-ro-pw\n")

    prompts = []
    monkeypatch.setattr(
        db_setup, "ask_bool",
        lambda label, default, tag=None: prompts.append(tag) or default,
    )
    monkeypatch.setattr(
        db_setup, "ask_password",
        lambda *a, tag=None, **kw: "explicit-pw",
    )

    pw = db_setup._resolve_ro_password(
        "newname",  # ← changed
        {
            "auth_enabled": True,
            "ro_username": "readonly",
            "pgdata_path": str(pg_path),
        },
    )

    assert "db_ro_keep_existing" not in prompts
    # Auto-generate fires (default True), returns a token_urlsafe-shaped string.
    assert pw != "preserved-ro-pw"
    assert len(pw) >= 30


def test_resolve_ro_no_existing_file_uses_auto_generate(monkeypatch, tmp_path):
    """No `.ro_credentials` on disk → keep-existing prompt suppressed,
    auto-generate runs as before. Pins that the new branch is purely
    additive: fresh installs see the same UX they always did.
    """
    from social_data_pipeline.setup import db as db_setup

    prompts = []
    monkeypatch.setattr(
        db_setup, "ask_bool",
        lambda label, default, tag=None: prompts.append(tag) or default,
    )

    pw = db_setup._resolve_ro_password(
        "readonly",
        {"auth_enabled": True, "ro_username": "readonly", "pgdata_path": str(tmp_path)},
    )

    assert "db_ro_keep_existing" not in prompts
    assert "db_ro_auto_password" in prompts
    assert len(pw) >= 30


def test_resolve_ro_keep_declined_falls_through_to_auto_generate(monkeypatch, tmp_path):
    """Existing password present but user declines keep → auto-generate
    runs (covers the operator who explicitly wants a fresh password).
    """
    from social_data_pipeline.setup import db as db_setup

    pg_path = tmp_path / "pg"
    pg_path.mkdir()
    (pg_path / ".ro_credentials").write_text("preserved-ro-pw\n")

    answers = {"db_ro_keep_existing": False, "db_ro_auto_password": True}

    def fake_ask_bool(label, default, tag=None):
        return answers.get(tag, default)

    monkeypatch.setattr(db_setup, "ask_bool", fake_ask_bool)

    pw = db_setup._resolve_ro_password(
        "readonly",
        {
            "auth_enabled": True,
            "ro_username": "readonly",
            "pgdata_path": str(pg_path),
        },
    )

    assert pw != "preserved-ro-pw"
    assert len(pw) >= 30
