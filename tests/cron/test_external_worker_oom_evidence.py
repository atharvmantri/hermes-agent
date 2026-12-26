"""Regression for truthful OOM causes on adopted cron worker failures (#176740)."""

import subprocess
from types import SimpleNamespace

from cron import scheduler_worker_failure


def test_external_worker_oom_journal_is_scoped_and_classified(monkeypatch):
    calls = []

    def run(command, **kwargs):
        calls.append((command, kwargs))
        return SimpleNamespace(stdout="Failed with result 'oom-kill'\n")

    monkeypatch.setattr(scheduler_worker_failure.subprocess, "run", run)

    assert scheduler_worker_failure.external_worker_was_oom_killed("hermes-worker-test.scope")
    assert calls == [
        (
            ["journalctl", "--user", "--unit=hermes-worker-test.scope", "--no-pager", "--output=cat"],
            {"capture_output": True, "text": True, "timeout": 2, "check": False},
        )
    ]


def test_external_worker_oom_journal_unavailable_keeps_generic_cause(monkeypatch):
    def run(*_args, **_kwargs):
        raise subprocess.TimeoutExpired("journalctl", 2)

    monkeypatch.setattr(scheduler_worker_failure.subprocess, "run", run)

    assert not scheduler_worker_failure.external_worker_was_oom_killed("hermes-worker-test.scope")
    assert "cgroup OOM killer" in scheduler_worker_failure.external_worker_exited_reason(
        -15, oom_killed=True
    )
    assert "cgroup OOM killer" not in scheduler_worker_failure.external_worker_exited_reason(-15)
