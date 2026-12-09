"""Simulate standalone orchestration against a fake job scheduler.

Each sirocco command (start, continue, stop, restart) is run through the command line, as in
production: in a transaction holding the workflow lock, with a fresh `StandaloneEngine` built
from the config for every command, the only memory between commands being the state file and
the fake scheduler. `continue` runs as the continuation job named in the state, unless a test
runs it as another job. Everything the engine does is recorded in a trace and compared to a
reference file:

- every command, with its outcome when it ends early (no-op, refused, ...) and its exit code,
- every submission (job id, parent job ids, dependency type, stdout/stderr mode),
- every cancellation,
- the state file after each command, in a compact form showing the front generations
  (`compact_state`),
- the run script of each submission (only when it changed since the last submission of
  the same task, to keep the reference readable).

The scenarios cover front depths 3 (`parameters`), 2 (`partial-dates`) and, by overriding
the config, 1 (`partial-dates` again), each depth propagating the front differently.
`test_command_outcomes` runs commands where they don't apply, or on a broken config or state.
`test_unknown_jobs` runs them while the scheduler doesn't know some jobs anymore.

On mismatch, the new output is written next to the reference with a `.new` suffix.
Run pytest with `--reserialize` to regenerate the references after an intended change.
"""

from __future__ import annotations

import logging
import shutil
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar, Literal

import pytest
import typer.testing
from ruamel.yaml import YAML

from sirocco import cli
from sirocco.engines.standalone import StandaloneEngine, WorkflowState
from sirocco.engines.standalone.scheduler import (
    DEPENDENCY_TYPE_T,
    JOBID_ENV_VAR,
    STDOUTERR_MODE_T,
    JobStatus,
    Scheduler,
    SubmissionRejectedError,
)
from sirocco.engines.standalone.state import RUN_ROOT_NAME, STATE_FILE_NAME
from sirocco.parsing.yaml_data_models import ConfigWorkflow

if TYPE_CHECKING:
    from pathlib import Path

    from sirocco.core import Task
    from sirocco.engines.standalone.plugin_handlers import PluginHandler
    from sirocco.engines.standalone.transaction import CommandOutcome

# Cases with the front depth to use instead of the one of the config, if any
ORCHESTRATION_CASES: list[tuple[str, int | None]] = [
    ("parameters", None),
    ("partial-dates", None),
    ("partial-dates", 1),
]
MAX_STEPS = 60  # Safety net, cases complete well before
# Steps at which events are injected, early enough for all cases to still be running
FAIL_STEP = 1
STOP_STEP = 0


@dataclass
class FakeCluster:
    """Job states and recorded events, shared by all scheduler instances of a test"""

    rootdir: Path
    status: dict[str, JobStatus] = field(default_factory=dict)
    labels: dict[str, str] = field(default_factory=dict)  # task label of each job id
    trace: list[str] = field(default_factory=list)
    scripts: dict[str, str] = field(default_factory=dict)
    next_jobid: int = 1001

    def record(self, line: str) -> None:
        self.trace.append(line.replace(str(self.rootdir), "<ROOTDIR>"))


class FakeScheduler(Scheduler):
    """Not registered (no `name` at class creation), the tests put it in place of slurm"""

    jobid_variable = "FAKE_JOB_ID"
    fake_cluster: ClassVar[FakeCluster]

    def header_lines(self, task_handler: PluginHandler, stdouterr_mode: STDOUTERR_MODE_T = "overwrite") -> list[str]:
        return [
            f"#FAKE --job-name={task_handler.task.label} --output={task_handler.stdouterr_filename} --mode={stdouterr_mode}"
        ]

    def submit_to_scheduler(
        self,
        task_handler: PluginHandler,
        parent_ids: list[str],
        env: dict[str, str],  # noqa: ARG002
        dependency_type: DEPENDENCY_TYPE_T = "ALL_COMPLETED",
    ) -> str:
        task = task_handler.task
        # Worst case of Slurm forgetting finished jobs after `MinJobAge`: forgotten at once
        if completed := [jobid for jobid in parent_ids if self.fake_cluster.status[jobid] == JobStatus.COMPLETED]:
            msg = f"{task.label}: dependency on completed jobs {completed}: Job dependency problem"
            raise SubmissionRejectedError(msg)
        jobid = str(self.fake_cluster.next_jobid)
        self.fake_cluster.next_jobid += 1
        self.fake_cluster.status[jobid] = JobStatus.WAITING
        self.fake_cluster.labels[jobid] = task.label
        self.fake_cluster.record(f"submit {task.label} ({jobid}) after {parent_ids} [{dependency_type}]")
        script = task_handler.get_runscript_path().read_text()
        if self.fake_cluster.scripts.get(task.label) != script:
            self.fake_cluster.scripts[task.label] = script
            self.fake_cluster.record(f"--- run script {task.label}\n{script}\n---")
        return jobid

    def job_status(self, jobid: str) -> JobStatus:
        return self.fake_cluster.status.get(jobid, JobStatus.UNKNOWN)

    def cancel(self, jobids: list[str]) -> None:
        for jobid in jobids:
            self.fake_cluster.record(f"cancel {self.fake_cluster.labels[jobid]} ({jobid})")
            if self.job_status(jobid) in (JobStatus.WAITING, JobStatus.RUNNING):
                self.fake_cluster.status[jobid] = JobStatus.FAILED


def compact_state(state_file: Path) -> str:
    """Content of the state file, one task per line, grouped by front generation"""
    state = YAML(typ="safe").load(state_file)

    def task(entry: dict) -> str:
        name, spec = next(iter(entry.items()))
        coordinates = ", ".join(f"{key}={value}" for key, value in spec["coordinates"].items())
        return f"  {name}[{coordinates}] ({spec['jobid']})" if coordinates else f"  {name} ({spec['jobid']})"

    lines = [f"--- state revision {state['revision']}, {state['status']} (continuation job {state['sirocco_jobid']})"]
    for k, generation in enumerate(state["front"]):
        lines.append(f"front[{k}]:")
        lines.extend(task(entry) for entry in generation)
    for key in ("cool_down_tasks", "completed_tasks"):
        lines.append(f"{key}:")
        lines.extend(task(entry) for entry in state[key])
    lines.append("---")
    return "\n".join(lines)


class Simulation:
    def __init__(self, config_dir: Path, cluster: FakeCluster, monkeypatch: pytest.MonkeyPatch) -> None:
        self.config_dir = config_dir
        self.cluster = cluster
        self.monkeypatch = monkeypatch

    @property
    def run_root(self) -> Path:
        return self.config_dir / RUN_ROOT_NAME

    @property
    def state_file(self) -> Path:
        return self.run_root / STATE_FILE_NAME

    def command(self, *args: str, note: str = "") -> None:
        """Run `sirocco <args>` through the command line, recording its outcome, exit code and the state"""
        self.cluster.record(f"\n=== sirocco {' '.join(args)}{note}")
        result = typer.testing.CliRunner().invoke(cli.app, [*args, "--wait", "0", str(self.config_dir)])
        self.cluster.record(f"exit {result.exit_code}")
        self.cluster.record(compact_state(self.state_file) if self.state_file.exists() else "--- no state")

    def continue_as(self, jobid: str | None) -> None:
        """Run `sirocco continue` in job `jobid`, or outside of a Sirocco job if `None`"""
        if jobid is None:
            self.monkeypatch.delenv(JOBID_ENV_VAR, raising=False)
            self.command("continue", note=" (outside of a Sirocco job)")
        else:
            self.monkeypatch.setenv(JOBID_ENV_VAR, jobid)
            self.command("continue", note=f" (job {jobid})")

    def continue_wf(self) -> None:
        """Run `sirocco continue` in the continuation job named in the state"""
        state = WorkflowState.read(self.state_file)
        assert state is not None
        self.continue_as(state.sirocco_jobid)

    def loaded_engine(self) -> StandaloneEngine:
        """Engine with the current state loaded, to inspect the front"""
        engine = StandaloneEngine.from_config_path(self.config_dir)
        state = WorkflowState.read(self.state_file)
        assert state is not None
        engine.load_state(state)
        return engine

    def set_status(self, engine: StandaloneEngine, task: Task, status: JobStatus) -> None:
        """Simulate the cluster changing the status of a submitted task"""
        self.cluster.record(f"# {task.label} -> {status.name}")
        self.cluster.status[engine.jobids[task]] = status


def run_ahead(sim: Simulation, engine: StandaloneEngine) -> None:
    """Simulate tasks running ahead of the continuation job, which waits for resources

    All rank 0 tasks complete, so do the tasks of the next generations whose parents completed,
    and in the last generation, the first such task runs.
    """
    completed = list(engine.front[0])
    for task in completed:
        sim.set_status(engine, task, JobStatus.COMPLETED)
    for rank in range(1, engine.front_depth):
        ready = [
            task
            for task in engine.front[rank]
            if all(engine.front.rank(parent) < 0 or parent in completed for parent in task.parents)
        ]
        if rank == engine.front_depth - 1:
            if ready:
                sim.set_status(engine, ready[0], JobStatus.RUNNING)
        else:
            for task in ready:
                sim.set_status(engine, task, JobStatus.COMPLETED)
            completed.extend(ready)


def run_scenario(
    sim: Simulation,
    scenario: Literal["complete", "fail", "stop_cancel", "cool_down_fail", "cool_down_complete", "cool_down_ahead"],
) -> None:
    sim.command("start")
    for step in range(MAX_STEPS):
        engine = sim.loaded_engine()
        if not engine.front[0]:
            return
        if scenario == "fail" and step == FAIL_STEP:
            # One task completes and the next one fails before the same continuation (#316). A third
            # one still runs: the failure stops the workflow in cool-down mode and restart picks it up.
            completed, failed, running = engine.front[0][:3]
            sim.set_status(engine, completed, JobStatus.COMPLETED)
            sim.set_status(engine, failed, JobStatus.FAILED)
            sim.set_status(engine, running, JobStatus.RUNNING)
            sim.continue_wf()
            sim.command("restart")
            return
        if scenario == "cool_down_ahead" and step == STOP_STEP:
            # Tasks of several generations run or complete while the continuation job waits: a cool-down
            # stop keeps them all and restart picks them up
            run_ahead(sim, engine)
            sim.command("stop", "--cool-down")
            sim.command("restart")
            continue
        for task in engine.front[0]:
            sim.set_status(engine, task, JobStatus.COMPLETED)
        sim.continue_wf()
        if scenario not in ("fail", "cool_down_ahead") and step == STOP_STEP:
            # Stop while one task is running, then restart. In `cool_down_fail` and `cool_down_complete`,
            # the task left running by the cool-down stop fails or completes before the restart.
            engine = sim.loaded_engine()
            sim.set_status(engine, engine.front[0][0], JobStatus.RUNNING)
            if scenario == "stop_cancel":
                sim.command("stop")
            else:
                sim.command("stop", "--cool-down")
            if scenario == "cool_down_fail":
                sim.set_status(engine, engine.front[0][0], JobStatus.FAILED)
            elif scenario == "cool_down_complete":
                sim.set_status(engine, engine.front[0][0], JobStatus.COMPLETED)
            sim.command("restart")
    pytest.fail(f"workflow not completed after {MAX_STEPS} steps")


def simulation(
    case: str,
    tmp_path: Path,
    test_rootdir: Path,
    monkeypatch: pytest.MonkeyPatch,
    front_depth: int | None = None,
) -> Simulation:
    """Simulation of `case`, copied to `tmp_path`, against a fresh fake cluster"""
    config_dir = tmp_path / "config"
    shutil.copytree(test_rootdir / f"tests/cases/{case}/config", config_dir)
    cluster = FakeCluster(rootdir=config_dir)
    monkeypatch.setattr(FakeScheduler, "fake_cluster", cluster, raising=False)
    monkeypatch.setitem(Scheduler.scheduler_classes, "slurm", FakeScheduler)
    monkeypatch.setattr(FakeScheduler, "name", "slurm")
    # Avoid spawning a login shell, the fake scheduler doesn't use the environment
    monkeypatch.setattr(StandaloneEngine, "base_env", {"SIROCCO_TEST": "1"})
    # Restored after the test: the command line sets it for the whole process
    monkeypatch.setenv("FORCE_COLOR", "1")
    if front_depth is not None:
        from_config_path = ConfigWorkflow.from_config_path

        def with_front_depth(*args, **kwargs) -> ConfigWorkflow:
            return from_config_path(*args, **kwargs).model_copy(update={"front_depth": front_depth})

        monkeypatch.setattr(ConfigWorkflow, "from_config_path", with_front_depth)

    # Record how commands end when they end early or fail
    end_command, report_failure = cli.end_command, cli.report_failure

    def recording_end_command(out, outcome: CommandOutcome):
        cluster.record(f"outcome: {outcome.outcome.value}: {outcome}")
        end_command(out, outcome)

    def recording_report_failure(out, what: str, error: Exception) -> None:
        cluster.record(f"outcome: aborted: {what} failed: {type(error).__name__}")
        report_failure(out, what, error)

    monkeypatch.setattr(cli, "end_command", recording_end_command)
    monkeypatch.setattr(cli, "report_failure", recording_report_failure)
    return Simulation(config_dir, cluster, monkeypatch)


def check_reference(text: str, reference: Path, pytestconfig: pytest.Config) -> None:
    """Compare `text` to `reference`, regenerating it with `--reserialize`"""
    if pytestconfig.getoption("reserialize"):
        reference.write_text(text)
    if not reference.exists() or reference.read_text() != text:
        new_path = reference.with_name(f"{reference.stem}.new{reference.suffix}")
        new_path.write_text(text)
        pytest.fail(f"Output differs from {reference}. New output dumped to {new_path}.")


def trace_text(sim: Simulation) -> str:
    return "\n".join(sim.cluster.trace).lstrip() + "\n"


@pytest.mark.parametrize(
    "scenario", ["complete", "fail", "stop_cancel", "cool_down_fail", "cool_down_complete", "cool_down_ahead"]
)
@pytest.mark.parametrize(("case", "front_depth"), ORCHESTRATION_CASES)
def test_orchestration(case, front_depth, scenario, tmp_path, test_rootdir, monkeypatch, pytestconfig):
    sim = simulation(case, tmp_path, test_rootdir, monkeypatch, front_depth)
    run_scenario(sim, scenario)
    suffix = "" if front_depth is None else f"_front_depth_{front_depth}"
    check_reference(
        trace_text(sim), test_rootdir / f"tests/cases/{case}/data/standalone_{scenario}{suffix}.txt", pytestconfig
    )


def test_command_outcomes(tmp_path, test_rootdir, monkeypatch, pytestconfig, caplog):
    """Commands where they don't apply, or on a broken config or state"""
    sim = simulation("partial-dates", tmp_path, test_rootdir, monkeypatch)

    # Before start: refused
    sim.command("stop")
    sim.command("restart")
    sim.continue_as(None)

    # Running: refused, except a continuation job the state doesn't name, which is a no-op
    sim.command("start")
    sim.command("start")
    sim.command("start", "--cleanup")
    sim.continue_as(None)
    sim.continue_as("orphan")

    # Several tasks failing before the same continuation job: all reported, none kept
    engine = sim.loaded_engine()
    for task in engine.front[0]:
        sim.set_status(engine, task, JobStatus.FAILED)
    with caplog.at_level(logging.INFO):
        sim.continue_wf()
    assert f"because {', '.join(task.label for task in engine.front[0])} failed" in caplog.text

    # Task renamed in the config since: stop and cleanup work on the state alone, restart is refused
    sim.command("restart")
    state = WorkflowState.read(sim.state_file)
    assert state is not None
    sim.cluster.record(f"# {state.front[0][0].label} renamed in the state")
    state.front[0][0].name = "renamed"
    state.write(sim.state_file)
    sim.command("stop")
    sim.command("restart")

    # Broken config: the cleanup is aborted before deleting anything
    config_file = sim.config_dir / ConfigWorkflow._CONFIG_FILENAME
    config = config_file.read_text()
    sim.cluster.record("# config broken")
    config_file.write_text("tasks: [")
    sim.command("start", "--cleanup")
    sim.cluster.record("# config repaired")
    config_file.write_text(config)
    (sim.run_root / "leftover").mkdir()
    sim.command("start", "--cleanup")
    assert not (sim.run_root / "leftover").exists()

    # State file without header, as written by an unreleased version: refused, unless forced
    sim.cluster.record("# state header broken")
    sim.state_file.write_text(sim.state_file.read_text().replace("run_id:", "run:"))
    sim.command("stop")
    sim.command("start", "--cleanup", "--force")

    check_reference(
        trace_text(sim), test_rootdir / "tests/cases/partial-dates/data/standalone_command_outcomes.txt", pytestconfig
    )


def test_unknown_jobs(tmp_path, test_rootdir, monkeypatch, pytestconfig):
    """Jobs the scheduler doesn't know anymore, e.g. after it purged their records: finished, maybe not completed"""
    sim = simulation("parameters", tmp_path, test_rootdir, monkeypatch)
    sim.command("start")
    engine = sim.loaded_engine()
    run_ahead(sim, engine)
    running = next(task for task in engine.front[2] if sim.cluster.status[engine.jobids[task]] == JobStatus.RUNNING)
    kept_parent = next(parent for parent in running.parents if engine.front.rank(parent) == 1)
    other = next(
        task
        for task in engine.front[1]
        if task is not kept_parent and sim.cluster.status[engine.jobids[task]] == JobStatus.COMPLETED
    )

    # During a cool-down stop: not kept
    sim.set_status(engine, other, JobStatus.UNKNOWN)
    sim.command("stop", "--cool-down")

    # Before restart, the parent of a kept task: both submitted again
    sim.set_status(engine, kept_parent, JobStatus.UNKNOWN)
    sim.command("restart")

    # In the front during a continuation: counted as failed
    engine = sim.loaded_engine()
    sim.set_status(engine, engine.front[0][0], JobStatus.UNKNOWN)
    for task in engine.front[0][1:]:
        sim.set_status(engine, task, JobStatus.COMPLETED)
    sim.continue_wf()

    check_reference(
        trace_text(sim), test_rootdir / "tests/cases/parameters/data/standalone_unknown_jobs.txt", pytestconfig
    )
