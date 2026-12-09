"""Slurm scheduler against fake `sbatch`, `scancel` and `sacct` commands.

Each fake command is a script put first in `PATH`, answering from environment variables
prefixed with its name: `<NAME>_STDOUT`, `<NAME>_STDERR`, `<NAME>_EXIT` and `<NAME>_SLEEP`.
"""

from __future__ import annotations

import os
from types import SimpleNamespace
from typing import TYPE_CHECKING

import pytest

from sirocco.engines.standalone import scheduler
from sirocco.engines.standalone.scheduler import JobStatus, SchedulerCommandError, Slurm, SubmissionRejectedError

if TYPE_CHECKING:
    from pathlib import Path

FAKE_COMMAND = """#!/bin/bash
sleep "${{{name}_SLEEP:-0}}"
printf '%s' "${{{name}_STDERR:-}}" >&2
printf '%s' "${{{name}_STDOUT:-}}"
exit "${{{name}_EXIT:-0}}"
"""


@pytest.fixture
def fake_slurm(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Directory of the fake slurm commands, put first in `PATH`"""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for command in ("sbatch", "scancel", "sacct"):
        script = bin_dir / command
        script.write_text(FAKE_COMMAND.format(name=command.upper()))
        script.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    return bin_dir


def submit(tmp_path: Path, **env: str) -> str:
    """Submit a task through the fake `sbatch`, answering from `env`"""
    task_handler = SimpleNamespace(
        task=SimpleNamespace(label="task"), submit_filename="run.sh", get_rundir=lambda: tmp_path
    )
    return Slurm().submit_to_scheduler(task_handler, parent_ids=[], env={**os.environ, **env})  # ty: ignore[invalid-argument-type]


@pytest.mark.usefixtures("fake_slurm")
def test_submit(tmp_path):
    assert submit(tmp_path, SBATCH_STDOUT="1234\n") == "1234"


@pytest.mark.usefixtures("fake_slurm")
def test_submit_rejected(tmp_path):
    with pytest.raises(SubmissionRejectedError, match="Invalid account"):
        submit(
            tmp_path,
            SBATCH_STDERR="sbatch: error: Batch job submission failed: Invalid account or account/partition combination specified",
            SBATCH_EXIT="1",
        )


@pytest.mark.usefixtures("fake_slurm")
@pytest.mark.parametrize(
    "stderr",
    [
        "sbatch: error: Batch job submission failed: Socket timed out on send/recv operation",
        "sbatch: error: Batch job submission failed: Unable to contact slurm controller (connect failure)",
    ],
)
def test_submit_lost(tmp_path, stderr):
    """A communication failure may have created a job: not a rejection"""
    with pytest.raises(SchedulerCommandError) as error:
        submit(tmp_path, SBATCH_STDERR=stderr, SBATCH_EXIT="1")
    assert not isinstance(error.value, SubmissionRejectedError)


@pytest.mark.usefixtures("fake_slurm")
def test_submit_timeout(tmp_path, monkeypatch):
    """A timed out submission may have created a job: not a rejection"""
    monkeypatch.setattr(scheduler, "COMMAND_TIMEOUT", 0.1)
    with pytest.raises(SchedulerCommandError, match="timed out") as error:
        submit(tmp_path, SBATCH_SLEEP="5")
    assert not isinstance(error.value, SubmissionRejectedError)


@pytest.mark.usefixtures("fake_slurm")
@pytest.mark.parametrize(
    ("sacct_state", "status"),
    [
        ("PENDING", JobStatus.WAITING),
        ("RUNNING", JobStatus.RUNNING),
        ("COMPLETED", JobStatus.COMPLETED),
        ("CANCELLED by 1000", JobStatus.FAILED),
        ("", JobStatus.UNKNOWN),
    ],
)
def test_job_status(sacct_state, status, monkeypatch):
    monkeypatch.setenv("SACCT_STDOUT", sacct_state)
    assert Slurm().job_status("1234") == status


@pytest.mark.usefixtures("fake_slurm")
def test_job_status_query_failed(monkeypatch):
    monkeypatch.setenv("SACCT_EXIT", "1")
    with pytest.raises(SchedulerCommandError):
        Slurm().job_status("1234")


@pytest.mark.usefixtures("fake_slurm")
@pytest.mark.parametrize("sacct_state", ["COMPLETED", "CANCELLED by 1000", ""])
def test_cancel_finished(sacct_state, monkeypatch):
    """Cancelling jobs that are finished or unknown to slurm is not an error"""
    monkeypatch.setenv("SCANCEL_STDERR", "scancel: error: Invalid job id specified")
    monkeypatch.setenv("SCANCEL_EXIT", "1")
    monkeypatch.setenv("SACCT_STDOUT", sacct_state)
    Slurm().cancel(["1234", "1235"])


@pytest.mark.usefixtures("fake_slurm")
def test_cancel_failed(monkeypatch):
    monkeypatch.setenv("SCANCEL_STDERR", "scancel: error: Kill job error on job id 1234: Access/permission denied")
    monkeypatch.setenv("SCANCEL_EXIT", "1")
    monkeypatch.setenv("SACCT_STDOUT", "RUNNING")
    with pytest.raises(SchedulerCommandError, match="permission denied"):
        Slurm().cancel(["1234"])


def test_cancel_nothing():
    """No scancel call, which would fail without job id"""
    Slurm().cancel([])
