"""Standalone orchestration of a core workflow.

`StandaloneEngine` wraps a `core.Workflow` by composition. The workflow is
the graph, built once per sirocco command from the config. The engine adds
what only the standalone orchestration needs:

- the job id of each task and the propagating front (see `state.py`),
- the task handlers (see `plugin_handlers/`) and the data paths they resolve
  (see `tables.py`),
- the cool-down task list,
- the scheduler and the special `SiroccoContinueTask`.

The front holds references to the graph's own `core.Task` objects, so no
engine-side copy of the graph exists.

Each command runs in a transaction (see `transaction.py`), which holds the lock and
commits the state. The commands that move the front forward (`start`, `continue`,
`restart`) are engine methods, as they need the graph. `stop` and the cleanup of
`start --cleanup` are functions working on the state file alone, so that they work
even when the config is broken or no longer matches the state. So are the checks of
the preconditions of each command, which run before the config is parsed.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import sys
from colorsys import hls_to_rgb
from dataclasses import dataclass, field, replace
from functools import cached_property
from typing import TYPE_CHECKING, Any, Literal, Self, assert_never

from termcolor import colored

from sirocco.core.workflow import Workflow
from sirocco.engines.standalone.plugin_handlers import SiroccoContinueTask
from sirocco.engines.standalone.scheduler import DEPENDENCY_TYPE_T, STDOUTERR_MODE_T, JobStatus, Scheduler
from sirocco.engines.standalone.state import (
    COMPLETED,
    NO_ID,
    RUN_ROOT_NAME,
    STATE_FILE_NAME,
    Front,
    JobIdTable,
    TaskRecord,
    WorkflowState,
    WorkflowStatus,
)
from sirocco.engines.standalone.tables import DataPathTable, TaskHandlerTable
from sirocco.engines.standalone.transaction import CONTROL_DIR_NAME, CommandOutcome, Outcome
from sirocco.parsing.cycling import OneOffPoint
from sirocco.parsing.yaml_data_models import ConfigSiroccoTask, ConfigWorkflow

if TYPE_CHECKING:
    from pathlib import Path

    from sirocco import core
    from sirocco.engines.standalone.transaction import Transaction

type LOG_TYPE_T = Literal["std", "tee"]
type STOP_MODE_T = Literal["cancel", "cool-down"]
type POINT_STATUS_T = Literal["COMPLETED", "FRONT", "FAILED"]


class StatusPoint:
    BASE = "●"
    HUE_FRONT = 216
    COLOR_COMPLETED = (0, 191, 91)
    COLOR_FAILED = (255, 87, 87)

    @classmethod
    def from_status(cls, status: POINT_STATUS_T, rank: int | None = None) -> str:
        # We generate the colored point in this classmethod and not as class variables otherwise
        # they are defined at import time so that termcolor would not take into account the controlling
        # environment variables FORCE_COLOR and NO_COLOR
        match status:
            case "COMPLETED":
                return colored(cls.BASE, cls.COLOR_COMPLETED)  # type: ignore
            case "FAILED":
                return colored(cls.BASE, cls.COLOR_FAILED)  # type: ignore
            case "FRONT":
                if rank is None:
                    msg = "rank is required when asking for a 'FRONT' StatusPoint"
                    raise ValueError(msg)
                # lightness between 0.7 and 0.3
                lightness = 0.7 - min(rank, 3) / 3 * 0.4
                rgb_norm = hls_to_rgb(cls.HUE_FRONT / 360, lightness, 1)
                return colored(cls.BASE, tuple(round(v * 255) for v in rgb_norm))  # type: ignore
            case _:
                assert_never(status)


def get_logger(log_type: LOG_TYPE_T, config_rootdir: Path) -> logging.Logger:
    """Get the logger of a command, configured anew at each call

    - either for stdout/stderr
    - or for both stdout/stderr and sirocco log file (like tee)

    Call it once per command and pass the logger down: the handlers of a previous call, maybe for another
    `config_rootdir`, are removed.
    """
    logger = logging.getLogger(log_type)
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()
    log_formatter = logging.Formatter("[%(levelname)s]  %(message)s")

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(log_formatter)

    logger.setLevel(logging.INFO)
    logger.addHandler(console_handler)

    if log_type == "tee":
        file_handler = logging.FileHandler(config_rootdir / SiroccoContinueTask.STDOUTERR_FILENAME)
        file_handler.setFormatter(log_formatter)
        logger.addHandler(file_handler)

    return logger


def task_line(label: str, jobid: str, action: str, status: POINT_STATUS_T, rank: int) -> str:
    """Log line of what happens to a task, with a point colored after `status` (and `rank` in the front)"""
    point = StatusPoint.from_status(status, rank if status == "FRONT" else None)
    return f"{point} {label} ({jobid}) {action}"


@dataclass(kw_only=True)
class StandaloneEngine:
    workflow: Workflow = field(repr=False)
    scheduler: Scheduler
    sirocco_continue_task: SiroccoContinueTask = field(repr=False)

    jobids: JobIdTable = field(default_factory=JobIdTable, init=False)
    front: Front = field(init=False)
    task_handlers: TaskHandlerTable = field(init=False, repr=False)
    data_paths: DataPathTable = field(init=False, repr=False)
    cool_down_tasks: list[core.Task] = field(default_factory=list, init=False)
    # Last known status of each job during the command, only for the dependencies of new submissions
    job_statuses: dict[str, JobStatus] = field(default_factory=dict, init=False, repr=False)
    status: WorkflowStatus = field(default=WorkflowStatus.RUNNING, init=False)
    logger: logging.Logger = field(
        default_factory=lambda: logging.getLogger(__name__), init=False, repr=False
    )  # set by each command

    def __post_init__(self) -> None:
        self.front = Front(depth=self.front_depth)
        self.data_paths = DataPathTable()
        self.task_handlers = TaskHandlerTable(run_root=self.run_root, data_paths=self.data_paths)
        self.data_paths.task_handlers = self.task_handlers

    @classmethod
    def from_config_workflow(cls, config_workflow: ConfigWorkflow) -> Self:
        """Build the core graph and pick the standalone specific settings from the same config"""
        config_sirocco_task = next(
            (task for task in config_workflow.tasks if isinstance(task, ConfigSiroccoTask)),
            None,
        )
        if config_sirocco_task is None:
            msg = (
                "The standalone engine requires the special SIROCCO task to be defined in the tasks section of the"
                " workflow config. It configures the job that resubmits sirocco (computer, account, walltime, venv, ...)."
            )
            raise ValueError(msg)
        scheduler = scheduler_class(config_workflow.scheduler)()
        workflow = Workflow.from_config_workflow(config_workflow)
        config_kwargs = dict(config_sirocco_task)
        config_kwargs.pop("parameters", None)
        sirocco_continue_task = SiroccoContinueTask(
            coordinates={},
            cycle_point=OneOffPoint(),
            config_rootdir=workflow.config_rootdir,
            parents=[],
            **config_kwargs,
        )
        return cls(workflow=workflow, scheduler=scheduler, sirocco_continue_task=sirocco_continue_task)

    @classmethod
    def from_config_path(cls, config_path: str | Path, template_context: dict[str, Any] | None = None) -> Self:
        return cls.from_config_workflow(ConfigWorkflow.from_config_path(config_path, template_context=template_context))

    # =========== Scheduler interface ===========

    @cached_property
    def base_env(self) -> dict[str, str]:
        """Clean login environment from which all tasks are submitted

        Computed on first submission only, so that read-only commands (e.g. stviz) don't spawn a login shell."""
        current_python = sys.executable
        home = os.environ.get("HOME", "")
        user = os.environ.get("USER", "")
        cmd = [
            "env",
            "-i",
            f"HOME={home}",
            f"USER={user}",
            "bash",
            "--login",
            "-c",
            f"'{current_python}' -c 'import os, json; print(json.dumps(dict(os.environ)))'",
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        return json.loads(result.stdout)

    def submit(
        self,
        task: core.Task,
        stdouterr_mode: STDOUTERR_MODE_T = "overwrite",
        dependency_type: DEPENDENCY_TYPE_T = "ALL_COMPLETED",
    ) -> None:
        # Leave out completed parents: they already satisfy the dependency, and a scheduler may
        # reject a dependency on a job it has forgotten, e.g. Slurm after `MinJobAge` (300 s by
        # default), as for a task kept by a cool-down stop that completed long before `restart`
        parent_ids = [
            self.jobids[parent]
            for parent in task.parents
            if self.front.rank(parent) >= 0 and self.status_known_this_command(parent) != JobStatus.COMPLETED
        ]
        self.jobids[task] = self.scheduler.submit(
            self.task_handlers[task],
            parent_ids=parent_ids,
            env=self.base_env,
            stdouterr_mode=stdouterr_mode,
            dependency_type=dependency_type,
        )
        self.job_statuses[self.jobids[task]] = JobStatus.WAITING

    def job_status(self, task: core.Task) -> JobStatus:
        status = self.scheduler.job_status(self.jobids[task])
        self.job_statuses[self.jobids[task]] = status
        return status

    def status_known_this_command(self, task: core.Task) -> JobStatus:
        """Status of `task` as last seen by this Sirocco command, asking the scheduler only the first time

        It may be outdated, so only use it for dependencies: a job that completed meanwhile is still
        known to the scheduler when its children are submitted."""
        if (status := self.job_statuses.get(self.jobids[task])) is not None:
            return status
        return self.job_status(task)

    def cancel(self, tasks: list[core.Task]) -> None:
        if without_id := [task.label for task in tasks if self.jobids[task] == NO_ID]:
            msg = f"tasks {', '.join(without_id)} cannot be canceled as they do not have a jobid"
            raise ValueError(msg)
        self.scheduler.cancel([self.jobids[task] for task in tasks])

    # =========== Paths ===========

    @property
    def front_depth(self) -> int:
        return self.workflow.front_depth

    @property
    def config_rootdir(self) -> Path:
        return self.workflow.config_rootdir

    @property
    def run_root(self) -> Path:
        """Root of all task run directories"""
        return self.config_rootdir / RUN_ROOT_NAME

    @property
    def state_file(self) -> Path:
        return self.run_root / STATE_FILE_NAME

    # =========== Methods to control the workflow, each in a transaction ===========

    # The preconditions of each command are checked beforehand, on the state alone (`check_start`,
    # `check_continue`, `check_restart`), so that a refused command doesn't parse the config.

    def start(self, transaction: Transaction, logger: logging.Logger) -> WorkflowState:
        """Start the workflow, once `check_start` passed and the previous run was cleaned up"""
        self.logger = logger
        self.init_front()
        self.auto_submit()
        return transaction.commit(self.workflow_state())

    def continue_wf(self, transaction: Transaction, state: WorkflowState, logger: logging.Logger) -> WorkflowState:
        """Continue the workflow from the committed `state`, once `check_continue` passed"""  # NOTE: cannot use "continue"
        self.logger = logger
        self.load_state(state)
        self.propagate_front()
        self.auto_submit()
        return transaction.commit(self.workflow_state())

    def restart(self, transaction: Transaction, state: WorkflowState, logger: logging.Logger) -> WorkflowState:
        """Restart the workflow from the committed `state`, once `check_restart` passed"""
        self.logger = logger
        self.load_state(state)
        self.status = WorkflowStatus.RUNNING  # Restarting a failed workflow resubmits its front
        self.restart_front()
        self.propagate_front()
        self.auto_submit()
        return transaction.commit(self.workflow_state())

    # =========== Helper methods for workflow control ===========

    def log_task(self, task: core.Task, action: str, status: POINT_STATUS_T = "FRONT") -> None:
        """Log what happens to a task, with a point colored after `status` (and the task rank in the front)"""
        self.logger.info(task_line(task.label, self.jobids[task], action, status, self.front.rank(task)))

    def workflow_state(self) -> WorkflowState:
        """State to commit: front, completed and cool-down tasks and their job ids

        The transaction sets the run, revision and commit of the header.
        """
        return WorkflowState(
            status=self.status,
            scheduler=self.scheduler.name,
            sirocco_jobid=self.jobids[self.sirocco_continue_task],
            completed_tasks=[self.task_record(task) for task in self.front.completed],
            cool_down_tasks=[self.task_record(task) for task in self.cool_down_tasks],
            front=[[self.task_record(task) for task in generation] for generation in self.front],
        )

    def load_state(self, state: WorkflowState) -> None:
        """Restore the front, the completed and cool-down tasks and their job ids from `state`"""
        self.jobids[self.sirocco_continue_task] = state.sirocco_jobid
        self.status = state.status
        self.front = Front(depth=self.front_depth)
        for record in state.completed_tasks:
            self.front.place(self.task_of(record), COMPLETED)
        for k, generation in enumerate(state.front):
            for record in generation:
                self.front.place(self.task_of(record), k)
        # Cool-down tasks are also listed in the front or among the completed tasks, which give their rank
        self.cool_down_tasks = [self.task_of(record) for record in state.cool_down_tasks]

    def task_record(self, task: core.Task) -> TaskRecord:
        """State file record of `task`, with its job id"""
        return TaskRecord.from_task(task, self.jobids[task])

    def task_of(self, record: TaskRecord) -> core.Task:
        """Graph task of a task record, its job id restored"""
        try:
            task = self.workflow.tasks[record.name, record.graph_coordinates]
        except (KeyError, ValueError) as e:
            msg = (
                f"The workflow state names task {record.label}, which the config doesn't define anymore."
                " Start the workflow again with --cleanup."
            )
            raise CommandOutcome(Outcome.REFUSED, msg) from e
        self.jobids[task] = record.jobid
        return task

    def add_to_front(self, task: core.Task, rank: int) -> None:
        """Submit `task` and add it to generation `rank` of the front"""
        self.front.place(task, rank)
        self.submit(task)
        self.log_task(task, f"SUBMITTED to rank {rank}")

    def extend_front(self, rank: int, parents: list[core.Task]) -> None:
        """Add to generation `rank` the children of `parents` that belong there and are not submitted yet"""
        for parent in parents:
            for child in parent.children:
                if self.front.rank(child) == self.front_depth and self.front.generation_after_parents(child) == rank:
                    self.add_to_front(child, rank)

    def init_front(self) -> None:
        """Populate front and submit corresponding tasks"""
        for task in self.workflow.tasks:
            if not task.parents:
                self.add_to_front(task, 0)
        for k in range(1, self.front_depth):
            self.extend_front(k, self.front[k - 1])

    def restart_front(self) -> None:
        """Submit the tasks of the front again, except those kept by a cool-down stop

        A kept task whose job failed, or that the scheduler doesn't know anymore, is submitted again.
        So is a kept task with a parent submitted again, whose new outputs it would miss: generations
        are visited in order, so that parents are decided before their children.
        """
        to_resubmit: list[core.Task] = []
        for generation in self.front:
            for task in generation:
                if (
                    task in self.cool_down_tasks
                    and self.job_status(task) in (JobStatus.COMPLETED, JobStatus.RUNNING, JobStatus.WAITING)
                    and not any(parent in to_resubmit for parent in task.parents)
                ):
                    self.log_task(task, "CONTINUED from cool-down")
                else:
                    to_resubmit.append(task)
        # Kept tasks are all in the front: either continued or submitted again
        self.cool_down_tasks = []
        self.cancel(to_resubmit)
        for task in to_resubmit:
            self.submit(task)
            self.log_task(task, f"SUBMITTED to rank {self.front.rank(task)}")

    def propagate_front(self) -> None:
        """Propagate front of submitted tasks and submit new ones"""
        # Handle first generation of the front
        newly_completed: list[core.Task] = []
        # Several tasks may have failed: the continuation job starts once any of them ends
        failed: list[core.Task] = []
        for task in self.front[0]:
            if (status := self.job_status(task)) == JobStatus.COMPLETED:
                newly_completed.append(task)
            elif status in (JobStatus.FAILED, JobStatus.UNKNOWN):
                # A job the scheduler doesn't know anymore finished, maybe without completing: computed again
                failed.append(task)
        # Promote completed tasks even if another one failed, so that `restart` doesn't run them again
        for task in newly_completed:
            self.front.promote(task)
            self.log_task(task, "COMPLETED", status="COMPLETED")
        if failed:
            for task in failed:
                self.log_task(task, "FAILED", status="FAILED")
            # Stop gracefully, as `sirocco stop --cool-down` does, so that `restart` picks up running tasks
            front_records = [[self.task_record(task) for task in generation] for generation in self.front]
            kept = stop_front(front_records, self.scheduler, "cool-down", self.logger)
            self.cool_down_tasks.extend(self.task_of(record) for record in kept)
            labels = ", ".join(task.label for task in failed)
            self.logger.info(f"Workflow stopped in cool-down mode because {labels} failed")  # noqa: G004
            self.status = WorkflowStatus.FAILED
            return

        # Promote tasks of the next generations by one generation once their parents allow it
        for k in range(1, self.front_depth):
            to_promote = [task for task in self.front[k] if self.front.generation_after_parents(task) == k - 1]
            for task in to_promote:
                self.front.promote(task)
                self.log_task(task, f"PROMOTED from rank {k} to {k - 1}")

        # Add new tasks to the last generation of the front, from the generation before it.
        # With a front of depth 1, that generation is the one of the tasks that just completed.
        last = self.front_depth - 1
        self.extend_front(last, newly_completed if last == 0 else self.front[last - 1])

    def auto_submit(self) -> None:
        """Submit next Sirocco task"""
        if self.status == WorkflowStatus.FAILED:
            self.jobids[self.sirocco_continue_task] = NO_ID
        elif self.front[0]:
            self.sirocco_continue_task.parents = self.front[0]
            self.submit(self.sirocco_continue_task, stdouterr_mode="append", dependency_type="ANY")
            self.status = WorkflowStatus.RUNNING
        else:
            self.jobids[self.sirocco_continue_task] = NO_ID
            self.status = WorkflowStatus.COMPLETED


# =========== Commands working on the state file alone ===========


def scheduler_class(name: str | None) -> type[Scheduler]:
    if name is None:
        msg = "The standalone engine requires the scheduler to be specified in the workflow config, e.g. `scheduler: slurm`."
        raise ValueError(msg)
    if (scheduler_cls := Scheduler.scheduler_classes.get(name)) is None:
        msg = f"Scheduler {name!r} is not supported by the standalone engine."
        raise ValueError(msg)
    return scheduler_cls


def check_start(transaction: Transaction, *, cleanup: bool) -> None:
    """Refuse to start a started workflow, or with `cleanup`, to clean it up while jobs of it may run

    Checks nothing when the transaction didn't read the state (`start --cleanup --force`).
    """
    if (state := transaction.state) is None:
        return
    if not cleanup:
        msg = "Workflow already exists, cannot start. Use --cleanup to clean up before starting."
        raise CommandOutcome(Outcome.REFUSED, msg)
    if state.status == WorkflowStatus.RUNNING:
        raise CommandOutcome(Outcome.REFUSED, "Workflow running, stop it before cleaning it up")
    scheduler = scheduler_class(state.scheduler)()
    for record in state.cool_down_tasks:
        if scheduler.job_status(record.jobid) in (JobStatus.WAITING, JobStatus.RUNNING):
            msg = f"Task {record.label} (job {record.jobid}) still runs since a cool-down stop, cannot clean up"
            raise CommandOutcome(Outcome.REFUSED, msg)


def check_continue(transaction: Transaction) -> WorkflowState:
    """Committed state to continue from, only in the continuation job it names

    A continuation job of a stopped workflow, or submitted by a command that failed before committing,
    is a no-op.
    """
    if (state := transaction.state) is None:
        raise CommandOutcome(Outcome.REFUSED, "Workflow did not start, cannot continue")
    if (jobid := Scheduler.current_jobid()) is None:
        msg = "`sirocco continue` only runs in the continuation job of the workflow"
        raise CommandOutcome(Outcome.REFUSED, msg)
    if state.sirocco_jobid != jobid:
        msg = f"Continuation job {jobid} superseded, the workflow is {state.status.value}"
        if state.sirocco_jobid != NO_ID:
            msg += f" with continuation job {state.sirocco_jobid}"
        raise CommandOutcome(Outcome.NO_OP, msg)
    return state


def check_restart(transaction: Transaction) -> WorkflowState:
    """Committed state to restart from, refused while the workflow runs"""
    if (state := transaction.state) is None:
        raise CommandOutcome(Outcome.REFUSED, "Workflow did not start, cannot restart")
    if state.status == WorkflowStatus.RUNNING:
        raise CommandOutcome(Outcome.REFUSED, "Workflow ongoing, cannot restart")
    return state


def stop_front(
    front_records: list[list[TaskRecord]], scheduler: Scheduler, mode: STOP_MODE_T, logger: logging.Logger
) -> list[TaskRecord]:
    """Cancel the tasks of the front, except in cool-down mode the tasks that run or completed, which are returned

    Tasks of the front don't wait for the continuation job, only for their parents: tasks of any
    generation may run or have completed before a continuation promotes them, and are kept.
    The front is given as task records, so that `stop` works without the graph.
    """
    kept: list[TaskRecord] = []
    to_cancel: list[tuple[int, TaskRecord]] = []
    for rank, generation in enumerate(front_records):
        for record in generation:
            if mode == "cool-down" and scheduler.job_status(record.jobid) in (JobStatus.COMPLETED, JobStatus.RUNNING):
                kept.append(record)
                logger.info(task_line(record.label, record.jobid, "COOLING DOWN", "FRONT", rank))
            else:
                to_cancel.append((rank, record))
    scheduler.cancel([record.jobid for _, record in to_cancel])
    for rank, record in to_cancel:
        logger.info(task_line(record.label, record.jobid, "CANCELED", "FAILED", rank))
    return kept


def stop(transaction: Transaction, mode: STOP_MODE_T, logger: logging.Logger) -> WorkflowState:
    """Stop the workflow: cancel its continuation job and its front tasks

    In cool-down mode, tasks that run or completed are kept. Works on the state file alone.
    """
    if (state := transaction.state) is None:
        raise CommandOutcome(Outcome.REFUSED, "Workflow did not start, cannot stop")
    if state.sirocco_jobid == NO_ID:
        raise CommandOutcome(Outcome.NO_OP, "Workflow not running, no need to stop")
    scheduler = scheduler_class(state.scheduler)()
    scheduler.cancel([state.sirocco_jobid])
    cool_down_tasks = state.cool_down_tasks + stop_front(state.front, scheduler, mode, logger)
    stopped = replace(
        state, status=WorkflowStatus.STOPPED, reason=None, sirocco_jobid=NO_ID, cool_down_tasks=cool_down_tasks
    )
    return transaction.commit(stopped)


def clean_up(transaction: Transaction) -> None:
    """Delete the state and everything else the workflow generated, for `start --cleanup`

    Only once `check_start` passed and the config parsed, so that a broken config doesn't wipe the
    previous run. Works on the state file alone.
    """
    config_rootdir = transaction.config_rootdir
    # The state first: an interrupted cleanup leaves a workflow that didn't start
    transaction.discard_state()
    for item in transaction.run_root.iterdir():
        if item.name == CONTROL_DIR_NAME:
            continue
        if item.is_dir() and not item.is_symlink():
            shutil.rmtree(item)
        else:
            item.unlink()
    (config_rootdir / SiroccoContinueTask.STDOUTERR_FILENAME).unlink(missing_ok=True)
    (config_rootdir / SiroccoContinueTask.SUBMIT_FILENAME).unlink(missing_ok=True)
