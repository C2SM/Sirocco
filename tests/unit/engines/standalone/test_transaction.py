"""Transactions of the standalone engine: lock, holder liveness and commits."""

from __future__ import annotations

import json
import logging
import multiprocessing
import subprocess
import sys
from dataclasses import replace
from typing import TYPE_CHECKING, ClassVar

import pytest

from sirocco.engines.standalone import CommandOutcome, Outcome, Transaction, WorkflowState, WorkflowStatus
from sirocco.engines.standalone.scheduler import JOBID_ENV_VAR, SCHEDULER_ENV_VAR, Scheduler, UnknownJobError
from sirocco.engines.standalone.state import STATE_FILE_NAME, StateEntry, TaskStatus
from sirocco.engines.standalone.transaction import (
    CONTROL_DIR_NAME,
    LOCK_FILE_NAME,
    HolderJob,
    HolderProcess,
    Liveness,
    Lock,
    LockHolder,
)

if TYPE_CHECKING:
    from multiprocessing.synchronize import Event
    from pathlib import Path

    from sirocco.engines.standalone.plugin_handlers import PluginHandler


class StatusScheduler(Scheduler):
    """Scheduler only answering job status queries, from `statuses`"""

    jobid_variable = "STATUS_JOB_ID"
    statuses: ClassVar[dict[str, TaskStatus]] = {}

    def get_status(self, jobid: str) -> TaskStatus:
        if jobid not in self.statuses:
            raise UnknownJobError(jobid)
        return self.statuses[jobid]

    def header_lines(self, task_handler: PluginHandler, stdouterr_mode="overwrite") -> list[str]:
        raise NotImplementedError

    def submit_to_scheduler(self, task_handler, parent_ids, env, dependency_type="ALL_COMPLETED") -> str:
        raise NotImplementedError

    def cancel(self, jobid: str) -> None:
        raise NotImplementedError


@pytest.fixture
def status_scheduler(monkeypatch: pytest.MonkeyPatch) -> type[StatusScheduler]:
    monkeypatch.setitem(Scheduler.scheduler_classes, "status", StatusScheduler)
    monkeypatch.setattr(StatusScheduler, "statuses", {})
    return StatusScheduler


def lock_path(run_root: Path) -> Path:
    return run_root / CONTROL_DIR_NAME / LOCK_FILE_NAME


def place_lock(run_root: Path, holder: LockHolder) -> None:
    """Put a lock held by `holder` in place, as if another process held it"""
    lock_path(run_root).parent.mkdir(parents=True, exist_ok=True)
    assert Lock(path=lock_path(run_root)).try_acquire(holder)


def dead_pid() -> int:
    process = subprocess.Popen([sys.executable, "-c", "pass"])
    process.wait()
    return process.pid


def test_lock_holds_holder(tmp_path):
    with Transaction.begin(tmp_path, "stop --cool-down", wait=0, transaction="request-1") as transaction:
        record = json.loads(lock_path(tmp_path).read_text())
        assert record["command"] == "stop --cool-down"
        assert record["transaction"] == "request-1"
        assert record["id"] == transaction.holder.id
        assert record["job"] is None  # Not started by a Sirocco job script
        assert transaction.state is None
    assert not lock_path(tmp_path).exists()
    assert list(lock_path(tmp_path).parent.iterdir()) == []  # No temporary file left


def test_lock_released_on_error(tmp_path):
    with pytest.raises(RuntimeError), Transaction.begin(tmp_path, "start", wait=0):
        raise RuntimeError
    assert not lock_path(tmp_path).exists()


def test_busy_while_held(tmp_path, caplog):
    logger = logging.getLogger("test_busy_while_held")
    caplog.set_level(logging.INFO, logger=logger.name)
    with Transaction.begin(tmp_path, "restart", wait=0):
        with (
            pytest.raises(CommandOutcome, match="busy with `sirocco restart`") as outcome,
            Transaction.begin(tmp_path, "stop", wait=0.2, logger=logger),
        ):
            pass
        assert outcome.value.outcome == Outcome.BUSY
    assert "Waiting for `sirocco restart`" in caplog.text


def test_retries_sharing_a_transaction_id(tmp_path):
    """A retried remote request shares the transaction id of the first attempt, but not its lock"""
    with Transaction.begin(tmp_path, "stop", wait=0, transaction="request-1"):
        with (
            pytest.raises(CommandOutcome) as outcome,
            Transaction.begin(tmp_path, "stop", wait=0, transaction="request-1"),
        ):
            pass
        assert outcome.value.outcome == Outcome.BUSY


def test_lock_left_by_dead_process(tmp_path):
    holder = LockHolder.from_current_process("continue")
    holder = replace(holder, process=replace(holder.process, pid=dead_pid(), start="other-boot:0"))
    place_lock(tmp_path, holder)
    with (
        pytest.raises(CommandOutcome, match="which no longer runs") as outcome,
        Transaction.begin(tmp_path, "stop", wait=10),
    ):
        pass
    assert outcome.value.outcome == Outcome.NEEDS_RECOVERY
    assert lock_path(tmp_path).exists()  # Never taken over automatically


def try_lock(path: Path, start: Event, results: multiprocessing.Queue) -> None:
    start.wait()
    results.put(Lock(path=path).try_acquire(LockHolder.from_current_process("start")))


def test_lock_race(tmp_path):
    lock_path(tmp_path).parent.mkdir(parents=True)
    start = multiprocessing.Event()
    results: multiprocessing.Queue = multiprocessing.Queue()
    processes = [multiprocessing.Process(target=try_lock, args=(lock_path(tmp_path), start, results)) for _ in range(8)]
    for process in processes:
        process.start()
    start.set()
    for process in processes:
        process.join()
    assert sorted(results.get() for _ in processes) == [False] * 7 + [True]


@pytest.mark.parametrize(
    ("job", "status", "liveness"),
    [
        (HolderJob(scheduler="status", jobid="12"), TaskStatus.RUNNING, Liveness.ALIVE),
        (HolderJob(scheduler="status", jobid="12"), TaskStatus.WAITING, Liveness.ALIVE),
        (HolderJob(scheduler="status", jobid="12"), TaskStatus.COMPLETED, Liveness.DEAD),
        (HolderJob(scheduler="status", jobid="12"), TaskStatus.FAILED, Liveness.DEAD),
        (HolderJob(scheduler="status", jobid="12"), None, Liveness.DEAD),  # unknown to the scheduler
        (HolderJob(scheduler="unregistered", jobid="12"), TaskStatus.COMPLETED, Liveness.UNKNOWN),
        (None, None, Liveness.UNKNOWN),  # interactive command on another host
    ],
)
def test_holder_on_another_host(job, status, liveness, status_scheduler):
    if status is not None:
        status_scheduler.statuses["12"] = status
    holder = LockHolder.from_current_process("continue")
    holder = replace(holder, process=replace(holder.process, host="another-host"), job=job)
    assert holder.liveness() == liveness


def test_holder_on_this_host():
    process = HolderProcess.from_current_process()
    assert process.liveness() == Liveness.ALIVE
    assert replace(process, pid=dead_pid()).liveness() == Liveness.DEAD
    if process.start is not None:  # Linux: a reused pid has another start
        assert replace(process, start="other-boot:0").liveness() == Liveness.DEAD


@pytest.mark.usefixtures("status_scheduler")
def test_job_holder(monkeypatch):
    """Only a process started by a Sirocco job script records a job"""
    monkeypatch.setenv(JOBID_ENV_VAR, "12")
    monkeypatch.setenv(SCHEDULER_ENV_VAR, "status")
    assert LockHolder.from_current_process("continue").job == HolderJob(scheduler="status", jobid="12")


def test_commits(tmp_path):
    with Transaction.begin(tmp_path, "start", wait=0, transaction="first") as transaction:
        first = transaction.commit(WorkflowState(status=WorkflowStatus.RUNNING))
    assert first.committed_by is not None
    assert (first.revision, first.committed_by["transaction"]) == (1, "first")
    assert first.run_id is not None
    with Transaction.begin(tmp_path, "stop", wait=0) as transaction:
        assert transaction.state == first
        second = transaction.commit(replace(transaction.state, status=WorkflowStatus.STOPPED))
    assert WorkflowState.read(tmp_path / STATE_FILE_NAME) == second
    assert second.committed_by is not None
    assert (second.run_id, second.revision, second.committed_by["command"]) == (first.run_id, 2, "stop")
    assert sorted(path.name for path in tmp_path.iterdir()) == [CONTROL_DIR_NAME, STATE_FILE_NAME]  # no tmp file


@pytest.mark.parametrize(
    ("sirocco_jobid", "front", "status"),
    [
        ("99", [[{"task": {"coordinates": {}, "jobid": "12"}}]], WorkflowStatus.RUNNING),
        ("_NO_ID_", [[{"task": {"coordinates": {}, "jobid": "12"}}]], WorkflowStatus.STOPPED),
        ("_NO_ID_", [[]], WorkflowStatus.COMPLETED),
    ],
)
def test_state_without_header(sirocco_jobid, front, status, tmp_path):
    """State files of earlier versions read as revision 0 of an unnamed run"""
    state_file = tmp_path / STATE_FILE_NAME
    state_file.write_text(
        json.dumps({"sirocco_jobid": sirocco_jobid, "completed_tasks": [], "cool_down_tasks": [], "front": front})
    )
    state = WorkflowState.read(state_file)
    assert state is not None
    assert (state.run_id, state.revision, state.status) == (None, 0, status)
    with Transaction.begin(tmp_path, "stop", wait=0) as transaction:
        committed = transaction.commit(replace(state, status=WorkflowStatus.STOPPED))
    assert committed.revision == 1
    assert committed.run_id is not None


def test_state_entry_label():
    entry = StateEntry(name="icon", coordinates={"date": "2026-01-01T00:00:00", "member": 2}, jobid="12")
    assert entry.label == "icon__date_2026-01-01T00-00-00__member_2"
