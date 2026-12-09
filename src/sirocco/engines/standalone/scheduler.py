"""Job scheduler interface of the standalone engine.

The scheduler is stateless with respect to tasks: it receives job ids from the
engine for parents, jobs to cancel or query and returns the new job id for
submitted tasks. Only the engine reads and writes the state table.

The job scripts of Sirocco's own jobs (`sirocco continue`, later the remote control
commands) export `SIROCCO_JOBID` and `SIROCCO_SCHEDULER`. Only processes started by
these scripts count as running in a job (`Scheduler.current_jobid()`): a command typed
in an interactive allocation inherits the allocation's job id, but other commands may
share it and the allocation may end before the command.

Rollback and recovery repeat scheduler calls and must tell their failures apart:

- `cancel()` doesn't fail on a job that is finished or that the scheduler doesn't know
  anymore, so that cancellations can be repeated,
- `job_status()` reports a job the scheduler doesn't know anymore as `UNKNOWN`, and raises
  `SchedulerCommandError` when the query itself fails,
- `submit_to_scheduler()` raises `SubmissionRejectedError` only when the scheduler reports
  that it created no job. Any other failure, e.g. a timeout, may have created one.

Scheduler commands run in their own session, so that the signals of the terminal
(`Ctrl-C`, lost terminal) don't reach them, and with a timeout.
"""

from __future__ import annotations

import enum
import os
import subprocess
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Self, assert_never

if TYPE_CHECKING:
    from sirocco.engines.standalone.plugin_handlers import PluginHandler

UENV_MACHINES: list[str] = ["santis"]

type STDOUTERR_MODE_T = Literal["overwrite", "append"]
type DEPENDENCY_TYPE_T = Literal["ALL_COMPLETED", "ANY", "NONE"]


JOBID_ENV_VAR = "SIROCCO_JOBID"
SCHEDULER_ENV_VAR = "SIROCCO_SCHEDULER"
COMMAND_TIMEOUT = 60.0  # Seconds a scheduler command may take
# Messages of sbatch failures that may have created a job
SLURM_COMMUNICATION_ERRORS = (
    "Socket timed out",
    "Unable to contact slurm controller",
    "Zero Bytes were transmitted or received",
    "Communication send failure",
    "Communication receive failure",
)


class SchedulerCommandError(RuntimeError):
    """A scheduler command failed, or timed out"""


class SubmissionRejectedError(SchedulerCommandError):
    """The scheduler rejected a submission and created no job, e.g. for an invalid account"""


class JobStatus(enum.Enum):
    """Status of a job as reported by the scheduler"""

    WAITING = 0
    RUNNING = 1
    COMPLETED = 2
    FAILED = 3
    UNKNOWN = 4  # The scheduler doesn't know the job (anymore): finished, whether it completed or not


class Scheduler(ABC):
    scheduler_classes: ClassVar[dict[str, type[Self]]] = {}
    name: ClassVar[str | None] = None  # Set by subclasses implementing a scheduler, name used in the config
    jobid_variable: ClassVar[str]  # Environment variable holding the job id in a job

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if (name := cls.name) is None:
            return  # Intermediate or test class, registers no scheduler of its own
        if name in Scheduler.scheduler_classes:
            msg = f"Scheduler {name} already set"
            raise ValueError(msg)
        Scheduler.scheduler_classes[name] = cls

    def submit(
        self,
        task_handler: PluginHandler,
        parent_ids: list[str],
        env: dict[str, str],
        stdouterr_mode: STDOUTERR_MODE_T = "overwrite",
        dependency_type: DEPENDENCY_TYPE_T = "ALL_COMPLETED",
    ) -> str:
        """Submit a task from environment `env` and return its job id"""
        # Prepare for submission (create or wipe the run directory, link/copy necessary files/dirs, ...)
        task_handler.prepare_rundir()
        self.generate_run_script(task_handler, stdouterr_mode=stdouterr_mode)
        return self.submit_to_scheduler(task_handler, parent_ids=parent_ids, env=env, dependency_type=dependency_type)

    def generate_run_script(self, task_handler: PluginHandler, stdouterr_mode: STDOUTERR_MODE_T) -> None:
        task = task_handler.task

        # Shebang
        script_lines: list[str] = ["#!/bin/bash -l", ""]

        # Scheduler header
        script_lines.extend(self.header_lines(task_handler, stdouterr_mode=stdouterr_mode))

        # Some MPI environment variables for potential usage by the user provided script
        script_lines.append("")
        if task.nodes is not None:
            script_lines.append(f"export N_NODES={task.nodes}")
        if task.procs_per_node is not None:
            script_lines.append(f"export PROCS_PER_NODE={task.procs_per_node}")
        if task.cores_per_proc is not None:
            script_lines.append(f"export CORES_PER_PROC={task.cores_per_proc}")

        # Sirocco context
        script_lines.append("")
        if task_handler.sirocco_job:
            script_lines.extend(self.sirocco_job_lines())
        script_lines.extend(task_handler.get_sirocco_environment_lines())

        # Linked input
        script_lines.extend(task_handler.get_link_lines())

        # Task runscript "content"
        script_lines.append("")
        script_lines.extend(task_handler.get_runscript_lines())

        # Write to runscript file
        script_path = task_handler.get_runscript_path()
        script_path.write_text("\n".join(script_lines))
        script_path.chmod(0o755)

    def sirocco_job_lines(self) -> list[str]:
        """Lines exporting the variables that make a process started by the script a Sirocco job"""
        return [f"export {SCHEDULER_ENV_VAR}={self.name}", f"export {JOBID_ENV_VAR}=${{{self.jobid_variable}}}"]

    @staticmethod
    def current_jobid() -> str | None:
        """Job id of the current process if started by a Sirocco job script, `None` otherwise"""
        return os.environ.get(JOBID_ENV_VAR)

    @staticmethod
    def current_scheduler() -> str | None:
        """Name of the scheduler running the current process if started by a Sirocco job script"""
        return os.environ.get(SCHEDULER_ENV_VAR)

    @abstractmethod
    def header_lines(
        self,
        task_handler: PluginHandler,
        stdouterr_mode: STDOUTERR_MODE_T = "overwrite",
    ) -> list[str]:
        pass

    @abstractmethod
    def submit_to_scheduler(
        self,
        task_handler: PluginHandler,
        parent_ids: list[str],
        env: dict[str, str],
        dependency_type: DEPENDENCY_TYPE_T = "ALL_COMPLETED",
    ) -> str:
        pass

    @abstractmethod
    def job_status(self, jobid: str) -> JobStatus:
        """Status of job `jobid`, `UNKNOWN` if the scheduler doesn't know it (anymore)

        Raises `SchedulerCommandError` if the query fails.
        """

    @abstractmethod
    def cancel(self, jobids: list[str]) -> None:
        """Cancel jobs `jobids`, without failing on those that are finished or unknown to the scheduler"""

    @staticmethod
    def run_command(cmd: list[str], **subprocess_kw) -> subprocess.CompletedProcess:
        """Run scheduler command `cmd` in its own session, raising `SchedulerCommandError` if it fails or times out"""
        try:
            return subprocess.run(
                cmd,
                capture_output=True,
                check=True,
                text=True,
                start_new_session=True,
                timeout=COMMAND_TIMEOUT,
                **subprocess_kw,
            )
        except subprocess.CalledProcessError as e:
            msg = f"Command {cmd} failed with the following error:\n{e.stderr}"
            raise SchedulerCommandError(msg) from e
        except subprocess.TimeoutExpired as e:
            msg = f"Command {cmd} timed out after {COMMAND_TIMEOUT} s"
            raise SchedulerCommandError(msg) from e


class Slurm(Scheduler):
    name = "slurm"
    jobid_variable = "SLURM_JOB_ID"

    def header_lines(
        self,
        task_handler: PluginHandler,
        stdouterr_mode: STDOUTERR_MODE_T = "overwrite",
    ) -> list[str]:
        task = task_handler.task
        header: list[str] = [
            f"#SBATCH --output={task_handler.stdouterr_filename}",
            f"#SBATCH --error={task_handler.stdouterr_filename}",
            f"#SBATCH --job-name={task.label}",
        ]
        if account := task.account:
            header.append(f"#SBATCH --account={account}")
        if time := task.walltime:
            header.append(f"#SBATCH --time={time}")
        if partition := task.partition:
            header.append(f"#SBATCH --partition={partition}")
        if nodes := task.nodes:
            header.append(f"#SBATCH --nodes={nodes}")
        if gpus_per_node := task.gpus_per_node:
            header.append(f"#SBATCH --gpus-per-node={gpus_per_node}")
        if gres_flags := task.gres_flags:
            header.append(f"#SBATCH --gres-flags={gres_flags}")
        if gres := task.gres:
            header.append(f"#SBATCH --gres={gres}")
        if task.computer in UENV_MACHINES and task_handler.scheduler_uenv:
            if uenv := task.uenv:
                header.append(f"#SBATCH --uenv={uenv}")
            if view := task.view:
                header.append(f"#SBATCH --view={view}")
        if stdouterr_mode == "append":
            header.append("#SBATCH --open-mode=append")
        return header

    def submit_to_scheduler(
        self,
        task_handler: PluginHandler,
        parent_ids: list[str],
        env: dict[str, str],
        dependency_type: DEPENDENCY_TYPE_T = "ALL_COMPLETED",
    ) -> str:
        task = task_handler.task
        submit_cmd: list[str] = ["sbatch", "--parsable"]
        if parent_ids:
            match dependency_type:
                case "ALL_COMPLETED":
                    submit_cmd.append("--dependency=afterok:" + ":".join(parent_ids))
                case "ANY":
                    submit_cmd.append("--dependency=afterany:" + "?afterany:".join(parent_ids))
                case "NONE":
                    pass
                case _:
                    assert_never(dependency_type)
        submit_cmd.append(task_handler.submit_filename)

        if not env:
            msg = f"{task.label}: submission environment is empty"
            raise ValueError(msg)
        try:
            result = self.run_command(submit_cmd, cwd=task_handler.get_rundir(), env=env)
        except SchedulerCommandError as error:
            # sbatch exits with an error without creating a job, except on a communication failure: the
            # controller may have received the submission and lost the reply.
            # Only a rejection settles the submission, as nothing is left to cancel. Any other failure,
            # timeouts and signals included, may have left a job with unknown id, which rollback and
            # recovery must find before they can consider the submission settled.
            if (
                isinstance(failure := error.__cause__, subprocess.CalledProcessError)
                and failure.returncode > 0
                and not any(message in failure.stderr for message in SLURM_COMMUNICATION_ERRORS)
            ):
                raise SubmissionRejectedError(str(error)) from error
            raise
        return result.stdout.strip()

    def cancel(self, jobids: list[str]) -> None:
        if not jobids:
            return
        try:
            self.run_command(["scancel", *jobids])
        except SchedulerCommandError:
            # scancel fails on jobs that are finished or unknown to slurm: the cancellation only
            # failed if a job is left waiting or running
            if any(self.job_status(jobid) in (JobStatus.WAITING, JobStatus.RUNNING) for jobid in jobids):
                raise

    def job_status(self, jobid: str) -> JobStatus:
        """Infer task status using sacct"""
        result = self.run_command(
            [
                "sacct",
                "-n",
                "-X",
                "--format=state",
                "--parsable2",
                "--delimiter=''",
                "-j",
                jobid,
            ]
        )
        status_str = result.stdout.strip()
        if not status_str:
            return JobStatus.UNKNOWN
        # NOTE: For a complete list of SLURM state codes, see
        #       https://slurm.schedmd.com/job_state_codes.html
        match status_str:
            case s if s.startswith("RUNNING"):
                status = JobStatus.RUNNING
            case s if s.startswith(("PENDING", "SUSPENDED", "PREEMPTED")):
                status = JobStatus.WAITING
            case s if s.startswith("COMPLETED"):
                status = JobStatus.COMPLETED
            case s if s.startswith(("FAILED", "NODE_FAIL", "OUT_OF_MEMORY", "TIMEOUT", "CANCELLED")):
                status = JobStatus.FAILED
            case _:
                msg = f"unexpected status reported for job {jobid}: {status_str}"
                raise ValueError(msg)
        return status
