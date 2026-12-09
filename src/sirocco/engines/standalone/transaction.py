"""Commands of the standalone engine run as transactions.

Every command that changes a workflow (`start`, `continue`, `restart`, `stop`) runs as one
transaction:

1. acquire the lock, waiting while another transaction potentially holds it,
2. load the committed state and check the preconditions of the command,
3. submit and cancel jobs,
4. commit the new state atomically, i.e. readers see the previous state or the new one, never
   a partial one, even after a crash,
5. release the lock.

Read-only commands never take the lock: the state file is always complete.

The lock is the file `run/.sirocco/lock`. It is created with its content in one step, by hard
linking a fully written temporary file, so it is never seen empty or half written. It holds a
`LockHolder`, from which other processes tell whether its holder is still alive, by checking
its process or job rather than how long ago the lock was taken or last refreshed by its
holder. Nothing takes over a lock automatically: a lock left by a dead holder is reported.
"""

from __future__ import annotations

import enum
import json
import os
import socket
import time
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self

import sirocco
from sirocco.engines.standalone.scheduler import Scheduler, UnknownJobError
from sirocco.engines.standalone.state import (
    RUN_ROOT_NAME,
    STATE_FILE_NAME,
    InvalidStateError,
    TaskStatus,
    WorkflowState,
)

if TYPE_CHECKING:
    import logging
    from collections.abc import Generator

CONTROL_DIR_NAME = ".sirocco"
LOCK_FILE_NAME = "lock"
MAX_WAIT_STEP = 30.0  # Longest pause between two attempts to acquire the lock, in seconds
STARTTIME_FIELD = 22  # Field of `/proc/<pid>/stat` holding the process start, in clock ticks since boot (proc(5))


class Liveness(enum.Enum):
    """Whether the holder of the lock still runs"""

    ALIVE = "alive"
    DEAD = "dead"
    UNKNOWN = "unknown"


class Outcome(enum.Enum):
    """How a command ended"""

    DONE = "done"  # committed
    NO_OP = "no-op"  # nothing to do
    REFUSED = "refused"  # precondition not met
    BUSY = "busy"  # lock still held by an alive or unknown holder after waiting
    NEEDS_RECOVERY = "needs recovery"  # lock left by a dead holder
    ABORTED = "aborted"  # failed

    @property
    def exit_code(self) -> int:
        """Exit code of the command, distinct for each outcome that is not a success

        2 is left out, as it is the exit code of command line usage errors.
        """
        match self:
            case Outcome.DONE | Outcome.NO_OP:
                return 0
            case Outcome.ABORTED:
                return 1
            case Outcome.REFUSED:
                return 3
            case Outcome.BUSY:
                return 4
            case Outcome.NEEDS_RECOVERY:
                return 5


class CommandOutcome(Exception):  # noqa: N818 (not an error for all outcomes)
    """Ends a command early with `outcome`, e.g. a refused or no-op command"""

    def __init__(self, outcome: Outcome, message: str) -> None:
        super().__init__(message)
        self.outcome = outcome


def process_start(pid: int) -> str | None:
    """Start of process `pid`: boot id and start time in clock ticks since boot, `None` if unknown

    Both come from `/proc` (Linux only) and involve no wall clock, so that a clock change can't
    make a live process look dead.
    """
    try:
        boot_id = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return None
    # Fields are numbered from 1 as in proc(5). The process name, 2nd field, is in parentheses and may itself
    # contain spaces and parentheses: the fields after its last `)` are the 3rd one onwards. E.g. for a process
    # named `my) prog`, with start time 3342050:
    #   1234 (my) prog) S 1 1234 1234 0 -1 4194304 147 0 0 0 0 0 0 0 20 0 1 0 3342050 6852608 ...
    fields_from_3rd = stat.rpartition(")")[2].split()
    start_ticks = fields_from_3rd[STARTTIME_FIELD - 3]
    return f"{boot_id}:{start_ticks}"


@dataclass(kw_only=True, frozen=True)
class HolderProcess:
    """Process holding the lock: `pid` on `host`, with its `start` to rule out a reused pid"""

    host: str
    pid: int
    start: str | None  # see `process_start`

    @classmethod
    def from_current_process(cls) -> Self:
        return cls(host=socket.gethostname(), pid=os.getpid(), start=process_start(os.getpid()))

    def liveness(self) -> Liveness:
        """Whether the process still runs, only meaningful on its `host`"""
        if self.start is None:
            return Liveness.UNKNOWN  # Recorded without `/proc`, e.g. not on Linux
        return Liveness.ALIVE if process_start(self.pid) == self.start else Liveness.DEAD


@dataclass(kw_only=True, frozen=True)
class HolderJob:
    """Sirocco job running the holder, whose life its scheduler can tell from anywhere"""

    scheduler: str
    jobid: str

    @classmethod
    def from_current_process(cls) -> Self | None:
        """Job of the current process if started by a Sirocco job script (see `Scheduler.current_jobid()`)"""
        if (jobid := Scheduler.current_jobid()) is None or (scheduler := Scheduler.current_scheduler()) is None:
            return None
        return cls(scheduler=scheduler, jobid=jobid)

    def liveness(self) -> Liveness:
        """Whether the job still runs, as its scheduler tells

        A job the scheduler doesn't know anymore is finished, a failed status query counts as alive.
        """
        if (scheduler_class := Scheduler.scheduler_classes.get(self.scheduler)) is None:
            return Liveness.UNKNOWN
        try:
            status = scheduler_class().get_status(self.jobid)
        except UnknownJobError:
            return Liveness.DEAD
        except Exception:  # noqa: BLE001 (any failure of the query)
            return Liveness.ALIVE
        return Liveness.ALIVE if status in (TaskStatus.WAITING, TaskStatus.RUNNING) else Liveness.DEAD


@dataclass(kw_only=True, frozen=True)
class LockHolder:
    """Who holds the lock and why"""

    id: str  # unique id of this acquisition
    transaction: str  # transaction id, shared by retries of the same request: never decides who holds the lock
    command: str
    process: HolderProcess
    job: HolderJob | None  # only for a process started by a Sirocco job script
    started_at: str  # UTC, for information only
    sirocco_version: str

    @classmethod
    def from_current_process(cls, command: str, transaction: str | None = None) -> Self:
        """Holder for the current process, running `command` as `transaction` (new id if not given)"""
        return cls(
            id=uuid.uuid4().hex,
            transaction=transaction or uuid.uuid4().hex,
            command=command,
            process=HolderProcess.from_current_process(),
            job=HolderJob.from_current_process(),
            started_at=datetime.now(UTC).isoformat(timespec="seconds"),
            sirocco_version=sirocco.__version__,
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Self:
        """Holder from its `asdict` form"""
        job = data.pop("job")
        return cls(
            process=HolderProcess(**data.pop("process")),
            job=HolderJob(**job) if job is not None else None,
            **data,
        )

    def describe(self) -> str:
        where = f"{self.process.host}, pid {self.process.pid}"
        if self.job is not None:
            where += f", job {self.job.jobid}"
        return f"`sirocco {self.command}` ({where}, since {self.started_at})"

    def liveness(self) -> Liveness:
        """Whether the holder still runs, decided without clocks"""
        if self.process.host == socket.gethostname():
            return self.process.liveness()
        if self.job is not None:
            return self.job.liveness()
        return Liveness.UNKNOWN  # e.g. an interactive command on another login node


@dataclass(kw_only=True, frozen=True)
class Lock:
    """Exclusive lock of a workflow, held by at most one transaction"""

    path: Path

    def try_acquire(self, holder: LockHolder) -> bool:
        """Create the lock held by `holder`, `False` if it is held already"""
        tmp_path = self.path.with_name(f"{holder.id}.tmp")
        with tmp_path.open("w") as stream:
            json.dump(asdict(holder), stream)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            self.path.hardlink_to(tmp_path)
        except FileExistsError:
            # NFS can report a lost reply to a successful link as a failure: the link count tells
            return tmp_path.stat().st_nlink == 2  # noqa: PLR2004 (2 for the temporary file + the lock)
        else:
            return True
        finally:
            tmp_path.unlink()

    def read(self) -> LockHolder | None:
        """Current holder of the lock, `None` if the lock is free"""
        try:
            return LockHolder.from_dict(json.loads(self.path.read_text()))
        except FileNotFoundError:
            return None

    def release(self) -> None:
        self.path.unlink()


@dataclass(kw_only=True)
class Transaction:
    """One command changing a workflow, holding its lock

    Created by `begin`. `state` is the committed state, read under the lock (`None` before `start`,
    or when `begin` didn't read it).
    """

    config_rootdir: Path
    holder: LockHolder
    state: WorkflowState | None

    @property
    def run_root(self) -> Path:
        return self.config_rootdir / RUN_ROOT_NAME

    @property
    def state_file(self) -> Path:
        return self.run_root / STATE_FILE_NAME

    @classmethod
    @contextmanager
    def begin(
        cls,
        config_rootdir: Path,
        command: str,
        *,
        wait: float,
        logger: logging.Logger | None = None,
        transaction: str | None = None,
        read_state: bool = True,
    ) -> Generator[Self]:
        """Run `command` as a transaction on the workflow whose config directory is `config_rootdir`

        Waits up to `wait` seconds while an alive or unknown holder has the lock, then ends as
        `busy`. Ends as `needs recovery` at once if the holder is dead. Without `read_state`, the
        committed state is not read, e.g. to clean up a workflow whose state can't be read.
        """
        run_root = config_rootdir / RUN_ROOT_NAME
        lock = Lock(path=run_root / CONTROL_DIR_NAME / LOCK_FILE_NAME)
        lock.path.parent.mkdir(parents=True, exist_ok=True)
        candidate_holder = LockHolder.from_current_process(command, transaction)
        deadline = time.monotonic() + wait
        pause = 1.0
        waiting_for_id: str | None = None
        while not lock.try_acquire(candidate_holder):
            if (existing_holder := lock.read()) is None:
                continue  # Released in the meantime
            if (liveness := existing_holder.liveness()) is Liveness.DEAD:
                msg = (
                    f"The workflow lock {lock.path} was left by {existing_holder.describe()}, which no longer runs. "
                    "Make sure none of the jobs it may have submitted is left, then remove the lock."
                )
                raise CommandOutcome(Outcome.NEEDS_RECOVERY, msg)
            if (remaining := deadline - time.monotonic()) <= 0:
                msg = f"The workflow is busy with {existing_holder.describe()} ({liveness.value}), please retry later."
                raise CommandOutcome(Outcome.BUSY, msg)
            if logger is not None and waiting_for_id != existing_holder.id:
                logger.info(f"Waiting for {existing_holder.describe()} to finish ...")  # noqa: G004
                waiting_for_id = existing_holder.id
            time.sleep(min(pause, remaining))
            pause = min(2 * pause, MAX_WAIT_STEP)
        try:
            # Read only now, under the lock: another transaction may have committed while waiting
            try:
                state = WorkflowState.read(run_root / STATE_FILE_NAME) if read_state else None
            except InvalidStateError as error:
                msg = (
                    f"{error}. Make sure no job of the workflow still runs, then start it again with --cleanup --force."
                )
                raise CommandOutcome(Outcome.REFUSED, msg) from error
            yield cls(config_rootdir=config_rootdir, holder=candidate_holder, state=state)
        finally:
            lock.release()

    def commit(self, state: WorkflowState) -> WorkflowState:
        """Commit `state`, the next revision of the committed state, or the first one of a new run"""
        committed = replace(
            state,
            run_id=(self.state.run_id if self.state is not None else None) or uuid.uuid4().hex,
            revision=(self.state.revision if self.state is not None else 0) + 1,
            committed_by={
                "transaction": self.holder.transaction,
                "command": self.holder.command,
                "time": datetime.now(UTC).isoformat(timespec="seconds"),
            },
        )
        committed.write(self.state_file)
        self.state = committed
        return committed

    def discard_state(self) -> None:
        """Delete the state file, the workflow then counts as not started"""
        self.state_file.unlink(missing_ok=True)
        self.state = None
