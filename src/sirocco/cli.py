import io
import logging
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, NoReturn

import typer

if TYPE_CHECKING:
    from aiida_workgraph import WorkGraph

from rich.console import Console
from rich.traceback import install as install_rich_traceback

from sirocco import core, parsing, pretty_print, vizgraph
from sirocco.engines.standalone import (
    CommandOutcome,
    Outcome,
    SiroccoContinueTask,
    StandaloneEngine,
    Transaction,
    WorkflowState,
    WorkflowStatus,
    check_continue,
    check_restart,
    check_start,
    clean_up,
)
from sirocco.engines.standalone import stop as stop_workflow
from sirocco.engines.standalone.engine import StatusPoint, get_logger
from sirocco.engines.standalone.state_viz import state_vizgraph


class TeeStream(io.TextIOBase):
    """Stream wrapper to mimic tee behavior"""

    def __init__(self, logfile: Path, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        # Open the file handle once and keep it alive with the stream
        self.file_handle = logfile.open("a", encoding="utf-8")

    def write(self, data: str) -> int:
        # Write to stdout
        bytes_written = sys.stdout.write(data)
        # Write to the open file handle
        self.file_handle.write(data)
        return bytes_written

    def flush(self) -> None:
        sys.stdout.flush()
        # Only flush if the file handle exists and isn't already closed
        if hasattr(self, "file_handle") and not self.file_handle.closed:
            self.file_handle.flush()

    def close(self) -> None:
        # Safely close the handle first
        if hasattr(self, "file_handle") and not self.file_handle.closed:
            self.file_handle.close()
        # Call the base class cleanup safely
        super().close()


def log_console(config_rootdir: Path) -> Console:
    # Create file first, otherwise the first few lines are missing from the log
    logfile = config_rootdir / SiroccoContinueTask.STDOUTERR_FILENAME
    if not logfile.exists():
        logfile.touch()
    return Console(
        file=TeeStream(logfile),  # type: ignore
        force_terminal=True,
        color_system="truecolor",
        highlight=False,
    )


# --- Typer App and Rich Console Setup ---
# Print tracebacks with syntax highlighting and rich formatting
install_rich_traceback(show_locals=False)

# Create the Typer app instance
app = typer.Typer(
    help="Sirocco Climate and Weather Workflow Management Tool.",
    add_completion=True,
)


# Enable or disable ANSI escape codes
@app.callback()
def no_ansi(*, ansi: bool = True):
    if ansi:
        os.environ["FORCE_COLOR"] = "1"
    else:
        os.environ["NO_COLOR"] = "1"


# Create a Rich console instance for printing
console = Console()

# Create logger
logger = logging.getLogger(__name__)


def rich_colored(text: str, rgb: tuple[int, int, int]) -> str:
    rgb_str = ",".join(map(str, rgb))
    return f"[rgb({rgb_str})]{text}[/rgb({rgb_str})]"


class CmdStatus:
    PLAY: str = rich_colored("⮞", (255, 159, 64))
    SUCCESS: str = rich_colored("✔", StatusPoint.COLOR_COMPLETED)
    FAIL: str = rich_colored("✖", StatusPoint.COLOR_FAILED)


# --- CLI main Commands ---

CONFIG_DIR_ARG_T = Annotated[
    Path,
    typer.Argument(
        exists=True,
        file_okay=False,
        dir_okay=True,
        readable=True,
        help="Path to the workflow root directory.",
    ),
]


@app.command()
def verify(
    config_dir: CONFIG_DIR_ARG_T = Path("."),
):
    """
    Validate the workflow definition file for syntax and basic consistency.
    """
    console.print(f"🔍 Verifying workflow file: [cyan]{config_dir!s}[/cyan]")
    try:
        # Attempt to load and validate the configuration
        parsing.ConfigWorkflow.from_config_path(config_dir)
        console.print("[green]✅ Workflow definition is valid.[/green]")
    except Exception as e:
        console.print("[bold red]❌ Workflow validation failed:[/bold red]")
        # Rich traceback handles printing the exception nicely
        console.print_exception()
        raise typer.Exit(code=1) from e


@app.command()
def represent(
    config_dir: CONFIG_DIR_ARG_T = Path("."),
):
    """
    Display the text representation of the unrolled workflow graph.

    Note: jinja placeholders are resolved from sirocco_vars.yaml if present.
    """
    console.print(f"📄 Representing workflow from: [cyan]{config_dir}[/cyan]")
    try:
        config_workflow = parsing.ConfigWorkflow.from_config_path(config_dir)
        core_workflow = core.Workflow.from_config_workflow(config_workflow)

        printer = pretty_print.PrettyPrinter(colors=False)
        output_from_printer = printer.format(core_workflow)

        console.print(output_from_printer)

    except Exception as e:
        console.print("[bold red]❌ Failed to represent workflow:[/bold red]")
        console.print_exception()
        raise typer.Exit(code=1) from e


@app.command()
def visualize(
    config_dir: CONFIG_DIR_ARG_T = Path("."),
    output_file: Annotated[
        Path | None,
        typer.Option(
            "--output",
            "-o",
            writable=True,
            file_okay=False,
            dir_okay=True,
            help="Optional path to save the output SVG file.",
        ),
    ] = None,
):
    """
    Generate an interactive SVG visualization of the unrolled workflow.

    Note: jinja placeholders are resolved from sirocco_vars.yaml if present.
    """
    console.print(f"📊 Visualizing workflow from: [cyan]{config_dir!s}[/cyan]")
    try:
        # Load configuration
        config_workflow = parsing.ConfigWorkflow.from_config_path(config_dir)

        # Create the core workflow representation (unrolls parameters/cycles)
        core_workflow = core.Workflow.from_config_workflow(config_workflow)

        # Create the visualization graph
        viz_graph = vizgraph.VizGraph.from_core_workflow(core_workflow)

        # Determine output path
        output_path = config_dir / f"{core_workflow.name}.svg" if output_file is None else output_file

        # Ensure the output directory exists
        output_path.parent.mkdir(parents=True, exist_ok=True)

        # Draw the graph
        viz_graph.draw(file_path=output_path)

        console.print(f"[green]✅ Visualization saved to:[/green] [cyan]{output_path.resolve()}[/cyan]")

    except Exception as e:
        console.print("[bold red]❌ Failed to generate visualization:[/bold red]")
        console.print_exception()
        raise typer.Exit(code=1) from e


# --- CLI Standalone Commands ---

# Each standalone command that changes the workflow runs as a transaction holding the workflow lock (see
# `sirocco.engines.standalone.transaction`). Commands wait for the lock while another command holds it, and end
# with an exit code telling their outcome apart (see `Outcome`).

DEFAULT_WAIT = 60.0  # Seconds an interactive command waits for the lock
CONTINUE_WAIT = (
    120.0  # Seconds the continuation job waits for the lock: giving up leaves the workflow without continuation
)

WAIT_OPTION_T = Annotated[
    float,
    typer.Option(
        "--wait",
        help="Seconds to wait while another sirocco command holds the workflow, before giving up.",
    ),
]


def add_now(width: int = 25) -> str:
    rule = width * "─"
    space = width * " "
    date_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")  # noqa: DTZ005
    date_rule = (len(date_str) + 2) * "─"
    return "\n".join([f"{space}╭{date_rule}╮", f"{rule}┤ {date_str} ├{rule}", f"{space}╰{date_rule}╯"])


def workflow_rootdir(config_dir: Path) -> Path:
    """Resolved `config_dir`, refused before anything is created in it if it holds no workflow config"""
    config_filename = parsing.ConfigWorkflow._CONFIG_FILENAME
    if not (config_dir / config_filename).is_file():
        msg = f"no {config_filename} in {config_dir}, not a workflow directory"
        raise typer.BadParameter(msg, param_hint="CONFIG_DIR")
    return config_dir.resolve()


def end_command(out: Console, outcome: CommandOutcome) -> NoReturn:
    """End a command that didn't commit (no-op, refused, busy, ...) with the exit code of its outcome"""
    icon = CmdStatus.SUCCESS if outcome.outcome.exit_code == 0 else CmdStatus.FAIL
    out.print(f"{icon}  {outcome} ({outcome.outcome.value})")
    raise typer.Exit(code=outcome.outcome.exit_code)


def report_failure(out: Console, what: str, error: Exception) -> None:
    out.print(f"{CmdStatus.FAIL}  {what} failed: {error}")
    out.print_exception()


@app.command(help="\\[Standalone] Visualize workflow state.")
def stviz(
    config_dir: CONFIG_DIR_ARG_T = Path("."),
    output_file: Annotated[
        Path | None,
        typer.Option(
            "--output",
            "-o",
            writable=True,
            file_okay=False,
            dir_okay=True,
            help="Optional path to save the output SVG file.",
        ),
    ] = None,
):
    console.print(f"{CmdStatus.PLAY} Visualizing workflow state from: [cyan]{config_dir!s}[/cyan]")
    try:
        engine = StandaloneEngine.from_config_path(config_dir)
        # Read-only: no lock needed, the state file is always complete
        if (state := WorkflowState.read(engine.state_file)) is None:
            msg = "Workflow did not start, no state to visualize"
            raise ValueError(msg)  # noqa: TRY301
        engine.load_state(state)
        viz_graph = state_vizgraph(engine)
        output_path = Path("./state.svg") if output_file is None else output_file
        viz_graph.draw(file_path=output_path)
        console.print(f"{CmdStatus.SUCCESS} State visualization saved to: [cyan]{output_path.resolve()}[/cyan]")

    except Exception as e:
        console.print(f"{CmdStatus.FAIL} Failed to generate state visualization:")
        console.print_exception()
        raise typer.Exit(code=1) from e


@app.command(help="\\[Standalone] Start a workflow.")
def start(
    config_dir: CONFIG_DIR_ARG_T = Path("."),
    *,
    cleanup: Annotated[
        bool,
        typer.Option(
            "--cleanup",
            help="clean up before starting",
        ),
    ] = False,
    force: Annotated[
        bool,
        typer.Option(
            "--force",
            help=(
                "with --cleanup, clean up without reading the state or checking for running jobs."
                " Only use it after making sure no job of the workflow still runs."
            ),
        ),
    ] = False,
    wait: WAIT_OPTION_T = DEFAULT_WAIT,
):
    if force and not cleanup:
        msg = "only works with --cleanup"
        raise typer.BadParameter(msg, param_hint="--force")
    config_rootdir = workflow_rootdir(config_dir)
    out = console  # Until the log is set up, which the cleanup deletes
    command = "start"
    if cleanup:
        command += " --cleanup"
    if force:
        command += " --force"
    try:
        with Transaction.begin(
            config_rootdir,
            command,
            wait=wait,
            logger=get_logger("std", config_rootdir),
            read_state=not force,
        ) as transaction:
            check_start(transaction, cleanup=cleanup)
            # Parse the config before cleaning up, so that a broken config doesn't wipe the previous run
            engine = StandaloneEngine.from_config_path(config_rootdir)
            if cleanup:
                clean_up(transaction)
            out = log_console(config_rootdir)
            out.print(add_now())
            if cleanup:
                out.print(f"{CmdStatus.PLAY} Cleaned up workflow at {config_rootdir}")
            out.print(f"{CmdStatus.PLAY} Starting workflow at {config_rootdir} ...")
            state = engine.start(transaction, get_logger("tee", config_rootdir))
    except CommandOutcome as outcome:
        end_command(out, outcome)
    except Exception as e:
        report_failure(out, "Workflow start", e)
        raise typer.Exit(code=Outcome.ABORTED.exit_code) from e
    if state.status == WorkflowStatus.FAILED:
        out.print(f"{CmdStatus.FAIL}  Workflow start failed")
    else:
        out.print(f"{CmdStatus.SUCCESS}  Workflow started successfully.")


@app.command(help="\\[Standalone] Restart a stopped workflow.")
def restart(
    config_dir: CONFIG_DIR_ARG_T = Path("."),
    *,
    wait: WAIT_OPTION_T = DEFAULT_WAIT,
):
    config_rootdir = workflow_rootdir(config_dir)
    tee_console = log_console(config_rootdir)
    tee_console.print(add_now())
    tee_console.print(f"{CmdStatus.PLAY} Restarting workflow at {config_rootdir} ...")
    logger = get_logger("tee", config_rootdir)
    try:
        with Transaction.begin(
            config_rootdir,
            "restart",
            wait=wait,
            logger=logger,
        ) as transaction:
            committed_state = check_restart(transaction)
            state = StandaloneEngine.from_config_path(config_rootdir).restart(transaction, committed_state, logger)
    except CommandOutcome as outcome:
        end_command(tee_console, outcome)
    except Exception as e:
        report_failure(tee_console, "Workflow restart", e)
        raise typer.Exit(code=Outcome.ABORTED.exit_code) from e
    if state.status == WorkflowStatus.COMPLETED:
        tee_console.print(f"{CmdStatus.SUCCESS}  WORKFLOW COMPLETED")
    elif state.status == WorkflowStatus.FAILED:
        tee_console.print(f"{CmdStatus.FAIL}  Workflow restart failed")
    else:
        tee_console.print(f"{CmdStatus.SUCCESS}  Workflow restarted successfully.")


@app.command(help="\\[Standalone] Stop a workflow.")
def stop(
    config_dir: CONFIG_DIR_ARG_T = Path("."),
    *,
    cool_down: Annotated[
        bool,
        typer.Option(
            "--cool-down",
            help="Do not cancel currently running tasks",
        ),
    ] = False,
    wait: WAIT_OPTION_T = DEFAULT_WAIT,
):
    config_rootdir = workflow_rootdir(config_dir)
    tee_console = log_console(config_rootdir)
    tee_console.print(add_now())
    msg = f"{CmdStatus.PLAY} Stopping workflow at {config_rootdir}"
    if cool_down:
        msg += " in cool down mode"
    msg += " ..."
    tee_console.print(msg)
    logger = get_logger("tee", config_rootdir)
    try:
        with Transaction.begin(
            config_rootdir,
            "stop --cool-down" if cool_down else "stop",
            wait=wait,
            logger=logger,
        ) as transaction:
            stop_workflow(transaction, mode="cool-down" if cool_down else "cancel", logger=logger)
    except CommandOutcome as outcome:
        end_command(tee_console, outcome)
    except Exception as e:
        report_failure(tee_console, "Workflow stop", e)
        raise typer.Exit(code=Outcome.ABORTED.exit_code) from e
    tee_console.print(f"{CmdStatus.SUCCESS}  Workflow stopped successfully.")


@app.command(name="continue", hidden=True)
def continue_wf(
    config_dir: CONFIG_DIR_ARG_T = Path("."),
    *,
    wait: WAIT_OPTION_T = CONTINUE_WAIT,
):
    # Only for the continuation job: refused elsewhere (see `check_continue`)
    std_console = Console(force_terminal=True, color_system="truecolor", highlight=False)
    std_console.print(add_now())
    config_rootdir = workflow_rootdir(config_dir)
    std_console.print(f"{CmdStatus.PLAY} Continue workflow ...")
    logger = get_logger("std", config_rootdir)
    try:
        with Transaction.begin(
            config_rootdir,
            "continue",
            wait=wait,
            logger=logger,
        ) as transaction:
            committed_state = check_continue(transaction)
            state = StandaloneEngine.from_config_path(config_rootdir).continue_wf(transaction, committed_state, logger)
    except CommandOutcome as outcome:
        end_command(std_console, outcome)
    except Exception as e:
        report_failure(std_console, "Workflow continuation", e)
        raise typer.Exit(code=Outcome.ABORTED.exit_code) from e
    if state.status == WorkflowStatus.COMPLETED:
        std_console.print(f"{CmdStatus.SUCCESS}  Workflow completed!")
    elif state.status == WorkflowStatus.FAILED:
        std_console.print(f"{CmdStatus.FAIL}  Workflow failed")
    else:
        std_console.print(f"{CmdStatus.SUCCESS}  Workflow continuation submitted successfully.")


# --- CLI AiiDA Commands ---


def patch_aiida() -> None:
    """Apply patches for third-party libraries before any AiiDA operations"""

    from sirocco.engines.aiida.patches import (
        patch_firecrest_symlink,
        patch_slurm_dependency_handling,
        patch_workgraph_window,
    )

    patch_firecrest_symlink()
    patch_slurm_dependency_handling()
    patch_workgraph_window()


def _create_aiida_workflow(
    config_dir: Path,
) -> tuple[core.Workflow, "WorkGraph"]:
    """Load workflow file and build WorkGraph.

    Uses configuration from config.yml (single source of truth).

    Args:
        config_dir: Path to workflow configuration file

    Returns:
        Tuple of (core_workflow, aiida_workgraph)
    """

    from aiida.manage.configuration import load_profile

    from sirocco.engines.aiida import build_sirocco_workgraph

    load_profile()
    config_workflow = parsing.ConfigWorkflow.from_config_path(str(config_dir))

    core_wf = core.Workflow.from_config_workflow(config_workflow)
    wg = build_sirocco_workgraph(core_wf)
    return core_wf, wg


def create_aiida_workflow(
    config_dir: Path,
) -> tuple[core.Workflow, "WorkGraph"]:
    """Helper to prepare WorkGraph from workflow file.

    Uses configuration from config.yml (single source of truth).

    Args:
        config_dir: Path to workflow configuration file

    Returns:
        Tuple of (core_workflow, aiida_workgraph)
    """

    from aiida.common import ProfileConfigurationError

    try:
        core_wf, wg = _create_aiida_workflow(config_dir=config_dir)
        console.print(f"⚙️ Workflow [magenta]'{wg.name}'[/magenta] prepared for AiiDA execution.")
        return core_wf, wg  # noqa: TRY300 | try-consider-else -> shouldn't move this to `else` block
    except ProfileConfigurationError as e:
        console.print(f"[bold red]❌ No AiiDA profile set up: {e}[/bold red]")
        console.print("[bold green]You can create one using `verdi presto`[/bold green]")
        console.print_exception()
        raise typer.Exit(code=1) from e
    except Exception as e:
        console.print(f"[bold red]❌ Failed to prepare AiiDA workflow: {e}[/bold red]")
        console.print_exception()
        raise typer.Exit(code=1) from e


@app.command(help="\\[AiiDA] Run the workflow in a blocking fashion.")
def run(
    config_dir: CONFIG_DIR_ARG_T = Path("."),
):
    patch_aiida()

    # Load config and use values from config.yml (single source of truth)
    config_workflow = parsing.ConfigWorkflow.from_config_path(str(config_dir))
    front_depth = config_workflow.front_depth

    core_wf, wg = create_aiida_workflow(config_dir)
    console.print(f"▶️ Running workflow [magenta]'{core_wf.name}'[/magenta] directly (blocking)...")
    if front_depth == 1:
        console.print("   Without pre-submission (front_depth=1)")
    else:
        console.print(f"   Front depth: {front_depth} levels")
    try:
        _ = wg.run(inputs=None)
        console.print("[green]✅ Workflow execution finished.[/green]")
    except Exception as e:
        console.print(f"[bold red]❌ Workflow execution failed during run: {e}[/bold red]")
        console.print_exception()
        raise typer.Exit(code=1) from e


@app.command(help="\\[AiiDA] Submit the workflow to the AiiDA daemon.")
def submit(
    config_dir: CONFIG_DIR_ARG_T = Path("."),
):
    """Submit the workflow to the AiiDA daemon."""

    patch_aiida()

    # Load config and use values from config.yml (single source of truth)
    config_workflow = parsing.ConfigWorkflow.from_config_path(str(config_dir))
    front_depth = config_workflow.front_depth

    core_wf, wg = create_aiida_workflow(config_dir)
    try:
        console.print(f"🚀 Submitting workflow [magenta]'{core_wf.name}'[/magenta] to AiiDA daemon...")
        if front_depth == 1:
            console.print("   No pre-submission (front_depth=1)")
        else:
            console.print(f"   Front depth: {front_depth} levels")

        wg.submit(inputs=None)

        if (results_node := wg.process) is None:
            msg = "Something went wrong when submitting workgraph"
            raise RuntimeError(msg)  # noqa: TRY301

        console.print(f"[green]✅ Workflow submitted. PK: {results_node.pk}[/green]")

    except Exception as e:
        console.print(f"[bold red]❌ Workflow submission failed: {e}[/bold red]")
        console.print_exception()
        raise typer.Exit(code=1) from e


@app.command()
def create_symlink_tree(
    pk: Annotated[
        int,
        typer.Argument(
            ...,
            help="PK (Primary Key) of the submitted workflow node.",
        ),
    ],
    base_directory: Annotated[
        str | None,
        typer.Option(
            "--base-dir",
            "-b",
            help="Base directory on the HPC where the symlink tree will be created. Defaults to the Computer's work directory.",
        ),
    ] = None,
    output_dirname: Annotated[
        str | None,
        typer.Option(
            "--output-dir",
            "-o",
            help="Name of the output directory. Defaults to 'workflow-name-timestamp'.",
        ),
    ] = None,
):
    """
    [AiiDA] Create a human-readable directory tree with symlinks to CalcJob remote working directories.

    This command queries a submitted workflow by its PK and creates symlinks on the HPC
    to the remote working directories of all CalcJobNodes. The symlinks are organized
    with human-readable names based on the workgraph task names.

    The command is incremental: existing symlinks are skipped, and new ones are added
    as the workflow progresses.
    """

    patch_aiida()

    from aiida.manage.configuration import load_profile
    from aiida.orm import CalcJobNode, WorkflowNode, load_node

    try:
        load_profile()
        import os
        import re

        # Load the workflow node
        console.print(f"🔍 Loading workflow node with PK: [cyan]{pk}[/cyan]")
        try:
            node = load_node(pk)
        except Exception as e:
            console.print(f"[bold red]❌ Failed to load node with PK {pk}: {e}[/bold red]")
            raise typer.Exit(code=1) from e

        if not isinstance(node, WorkflowNode):
            msg = f"Node with pk {pk} not a WorkflowNode but of type `{type(node)}`. Not supported."
            raise TypeError(msg)  # noqa: TRY301

        # Get workflow name
        workflow_name = node.process_label or node.label or f"workflow_{pk}"
        workflow_name = re.sub(r"<[^>]*>", "", workflow_name)

        # Query all CalcJobNodes that are descendants of this workflow
        calcjob_nodes = [n for n in node.called_descendants if isinstance(n, CalcJobNode)]

        if not calcjob_nodes:
            console.print("[yellow]⚠️  No CalcJobNodes found for this workflow yet.[/yellow]")
            return

        console.print(f"Found [green]{len(calcjob_nodes)}[/green] CalcJobNode(s)")

        # Get the computer from the first CalcJob that has one
        computer = None
        for calcjob_node in calcjob_nodes:
            if calcjob_node.computer:
                computer = calcjob_node.computer
                break

        if computer is None:
            console.print("[bold red]❌ No computer found for any CalcJobNode[/bold red]")
            raise typer.Exit(code=1)  # noqa: TRY301

        # Use Computer's work directory as default if base_directory not specified
        if base_directory is None:
            base_directory = computer.get_workdir()
            console.print(f"📂 Using Computer's work directory: [cyan]{base_directory}[/cyan]")

        # Determine output directory name
        if output_dirname is None:
            output_dirname = f"{workflow_name}-{node.label}-{pk}"

        full_output_path = f"{base_directory}/workflows/{output_dirname}"
        console.print(f"📁 Creating symlink tree in: [cyan]{full_output_path}[/cyan]")

        transport = computer.get_transport()

        with transport:
            # Create base directory if it doesn't exist
            if not transport.path_exists(full_output_path):
                transport.makedirs(full_output_path)
                console.print(f"✅ Created directory: [cyan]{full_output_path}[/cyan]")

            # Create symlinks for each CalcJobNode
            created_count = 0
            skipped_count = 0

            for calcjob in calcjob_nodes:
                # Get the remote working directory
                try:
                    remote_workdir = calcjob.get_remote_workdir()
                except Exception as e:  # noqa: BLE001
                    logger.debug(
                        "Could not get remote workdir for %s (PK: %s): %s",
                        calcjob.process_label,
                        calcjob.pk,
                        e,
                    )
                    continue

                if remote_workdir is None:
                    console.print(
                        f"[yellow]⚠️  No remote workdir for {calcjob.process_label} (PK: {calcjob.pk})[/yellow]"
                    )
                    continue

                # Create a human-readable name from metadata
                symlink_name = calcjob.base.attributes.get("metadata_inputs")["metadata"]["call_link_label"]
                symlink_path = f"{full_output_path}/{symlink_name}"

                # Skip if symlink already exists
                if transport.path_exists(symlink_path):
                    skipped_count += 1
                    continue

                # Create the symlink
                try:
                    transport.symlink(remote_workdir, symlink_path)
                    created_count += 1
                    console.print(f"  🔗 Created: [green]{symlink_name}[/green] -> {remote_workdir}")

                    # Create a back-reference symlink in the actual CalcJob directory
                    back_symlink_name = "workflow_root"
                    back_symlink_path = f"{remote_workdir}/{back_symlink_name}"

                    # Only create if it doesn't exist already
                    if not transport.path_exists(back_symlink_path):
                        try:
                            rel_path = os.path.relpath(full_output_path, remote_workdir)
                            transport.symlink(rel_path, back_symlink_path)
                        except Exception as e:  # noqa: BLE001
                            logger.debug(
                                "Could not create back-reference symlink in %s: %s",
                                symlink_name,
                                e,
                            )
                except Exception as e:  # noqa: BLE001
                    console.print(f"[bold red]❌ Failed to create symlink {symlink_name}: {e}[/bold red]")

            console.print(
                f"\n✅ Done! Created [green]{created_count}[/green] new symlink(s), "
                f"skipped [yellow]{skipped_count}[/yellow] existing."
            )

    except Exception as e:
        console.print(f"[bold red]❌ Command failed: {e}[/bold red]")
        console.print_exception()
        raise typer.Exit(code=1) from e


# --- Main entry point for the script ---
if __name__ == "__main__":
    app()
