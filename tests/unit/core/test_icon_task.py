"""Unit tests for ICON task functionality."""

import re

import pytest

from sirocco.core import Workflow
from sirocco.core.tasks.icon_task import IconTask
from tests.unit import utils as test_utils


# configs containing task using icon plugin
@pytest.mark.usefixtures("config_case")
@pytest.mark.parametrize(
    "config_case",
    ["large", "coupled", "restart"],
)
def test_nml_mod(config_paths, tmp_path):
    """Test ICON namelist generation from IconTask."""
    nml_refdir = config_paths["txt"].parent / "ICON_namelists"
    wf = Workflow.from_config_path(config_paths["dir"])
    # Create core namelists
    for task in wf.tasks:
        if isinstance(task, IconTask):
            task.dump_namelists(directory=tmp_path)
    # Compare against reference
    for nml in nml_refdir.glob("*"):
        ref_nml = nml.read_text()
        test_nml = (tmp_path / nml.name).read_text()
        if test_nml != ref_nml:
            new_path = nml.with_suffix(".new")
            new_path.write_text(test_nml)
            assert ref_nml == test_nml, f"Namelist {nml.name} differs between ref and test"


def test_checkpoint_interval_defaults_to_cycle_period(tmp_path):
    """Without checkpointTimeIntval in the master namelist, checkpoints follow the cycle period."""
    task = test_utils.create_icon_task_from_workflow(tmp_path)
    assert task.master_namelist["master_time_control_nml"]["checkpointTimeIntval"] == "P1D"


@pytest.mark.parametrize("config_case", ["restart"])
@pytest.mark.parametrize(
    ("mode", "num_restart_procs", "link_name"),
    [
        ("sync", 0, "restart_atm_DOM01.nc"),
        ("async", 1, "restart_atm_DOM01.nc"),
        ("", 0, "restart_atm_DOM01.nc"),
        ("", 1, "restart_atm_DOM01.nc"),
        ("joint procs multifile", 0, "multifile_restart_atm.mfr"),
        ("dedicated procs multifile", 1, "multifile_restart_atm.mfr"),
    ],
)
def test_restart_link_names(config_paths, mode, num_restart_procs, link_name):
    """Restart link names follow the restart mode, I/O ranks are allocated for restart procs"""
    wf = Workflow.from_config_path(
        config_paths["dir"], template_context={"RESTART_MODE": mode, "RESTART_PROCS": num_restart_procs}
    )
    for task in wf.tasks:
        assert task.models["atm"].restart_link_names == [link_name]
        assert task.models["atm"].num_restart_procs == num_restart_procs
        assert sum(info["pe_type"] == "io" for info in task.ranks_info.values()) == num_restart_procs


@pytest.mark.parametrize("config_case", ["restart"])
@pytest.mark.parametrize(
    ("mode", "num_restart_procs", "match"),
    [
        ("unknown", 0, "Unsupported restart_write_mode 'unknown'"),
        (" sync", 0, "Unsupported restart_write_mode ' sync'"),
        ("async", 0, "requires exe cpu/gpu procs.atm.restart > 0"),
        ("dedicated procs multifile", 0, "requires exe cpu/gpu procs.atm.restart > 0"),
        ("sync", 1, "requires exe cpu/gpu procs.atm.restart = 0"),
        ("joint procs multifile", 1, "requires exe cpu/gpu procs.atm.restart = 0"),
    ],
)
def test_invalid_restart_mode(config_paths, mode, num_restart_procs, match):
    with pytest.raises(ValueError, match=re.escape(match)):
        Workflow.from_config_path(
            config_paths["dir"], template_context={"RESTART_MODE": mode, "RESTART_PROCS": num_restart_procs}
        )


@pytest.mark.parametrize("config_case", ["restart"])
def test_io_procs_leave_no_compute_procs(config_paths):
    """I/O procs sharing the nodes with compute procs must leave room for at least one compute proc per model"""
    with pytest.raises(ValueError, match=re.escape("0 task(s) to allocate, at least one per component (1) required")):
        Workflow.from_config_path(config_paths["dir"], template_context={"RESTART_MODE": "async", "RESTART_PROCS": 8})


@pytest.mark.parametrize("config_case", ["restart"])
@pytest.mark.parametrize(("mode", "num_restart_procs"), [("unknown", 0), ("joint procs multifile", 1)])
def test_restart_mode_ignored_without_restart_ports(config_paths, mode, num_restart_procs):
    """Sirocco does not handle the restarts of models without restart ports, so their restart mode is not checked"""
    config_file = config_paths["dir"] / "sirocco.yaml"
    config = config_file.read_text()
    restart_ports = config[config.index("                inputs:\n") : config.index("tasks:\n  - SIROCCO")]
    config_file.write_text(config.replace("              atm:\n" + restart_ports, "              atm: {}\n"))
    wf = Workflow.from_config_path(
        config_paths["dir"], template_context={"RESTART_MODE": mode, "RESTART_PROCS": num_restart_procs}
    )
    assert all(not task.models["atm"].inputs and not task.models["atm"].outputs for task in wf.tasks)
