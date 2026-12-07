import f90nml
import pytest

from sirocco.core.tasks.icon_task import IconTask
from sirocco.core.tasks.icon_task import ports as core_icon_ports
from sirocco.engines.standalone import StandaloneEngine
from sirocco.engines.standalone.plugin_handlers.icon_handler import IconPortHandler


@pytest.mark.parametrize("config_case", ["restart"])
@pytest.mark.parametrize(
    ("mode", "num_restart_procs", "link_name"),
    [
        ("sync", 0, "restart_atm_DOM01.nc"),
        ("async", 1, "restart_atm_DOM01.nc"),
        ("joint procs multifile", 0, "multifile_restart_atm.mfr"),
        ("dedicated procs multifile", 1, "multifile_restart_atm.mfr"),
    ],
)
def test_restart_files(config_paths, mode, num_restart_procs, link_name):
    """Prepare two runs and link the second to the first run's checkpoint"""
    engine = StandaloneEngine.from_config_path(
        config_paths["dir"], template_context={"RESTART_MODE": mode, "RESTART_PROCS": num_restart_procs}
    )
    first, second = sorted(
        (task for task in engine.workflow.tasks if isinstance(task, IconTask)),
        key=lambda task: task.cycle_point.chunk_start_date,
    )
    for task, restarting in ((first, False), (second, True)):
        task_handler = engine.task_handlers[task]
        rundir = task_handler.get_rundir()
        # Output paths must be available before preparing the run directory
        assert engine.data_paths[task.models["atm"].outputs["restart_out"][0]] == rundir / link_name
        task_handler.prepare_rundir()
        master = f90nml.read(rundir / "icon_master.namelist")
        model = f90nml.read(rundir / "model.namelist")
        assert master["master_nml"]["lrestart"] is restarting
        assert model["parallel_nml"]["num_restart_procs"] == num_restart_procs

    first_rundir, second_rundir = (engine.task_handlers[task].get_rundir() for task in (first, second))
    assert (second_rundir / link_name).readlink() == first_rundir / link_name


def test_register_regular_port():
    with pytest.raises(ValueError, match="is not special"):

        class RegularPortHandler(IconPortHandler):
            special_port = core_icon_ports.dynamics_grid_file_port


def test_register_special_port_twice():
    with pytest.raises(ValueError, match="already implemented"):

        class OtherRestartInPortHandler(IconPortHandler):
            special_port = core_icon_ports.restart_in_port
