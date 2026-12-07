import enum
from dataclasses import dataclass, field

import f90nml

from sirocco.core.graph_items import Data, GeneratedData, TaskComponent
from sirocco.core.namelistfile import NamelistFile


class RestartMode(enum.Enum):
    """ICON restart write mode, valued as `io_nml.restart_write_mode`"""

    _value_: str
    SYNC = "sync"
    ASYNC = "async"
    JOINT_PROCS_MULTIFILE = "joint procs multifile"
    DEDICATED_PROCS_MULTIFILE = "dedicated procs multifile"

    @property
    def is_async(self) -> bool:
        """Whether restarts are written asynchronously from dedicated I/O procs"""
        return self in (RestartMode.ASYNC, RestartMode.DEDICATED_PROCS_MULTIFILE)

    @property
    def is_multifile(self) -> bool:
        """Whether one multifile restart is written for all domains"""
        return self in (RestartMode.JOINT_PROCS_MULTIFILE, RestartMode.DEDICATED_PROCS_MULTIFILE)


class ModelType(enum.Enum):
    _value_: int
    ATMOSPHERE = 1
    OCEAN = 2
    LAND = 5


@dataclass(kw_only=True)
class IconModel:
    core_component: TaskComponent
    name: str
    is_master_model: bool
    task_label: str
    master_namelist_block: f90nml.Namelist
    namelist: NamelistFile
    model_type: ModelType
    restart_link_names: list[str] = field(init=False, repr=False)
    _min_rank: int = field(init=False)
    _max_rank: int = field(init=False)

    @property
    def inputs(self) -> dict[str, list[Data]]:
        return self.core_component.inputs

    @property
    def outputs(self) -> dict[str, list[GeneratedData]]:
        return self.core_component.outputs

    # NOTE: min_rank and max_rank cannot be set with property setters
    #       because we don't have access to the master namelist from here.

    @property
    def min_rank(self) -> int:
        return self._min_rank

    @min_rank.setter
    def min_rank(self, value: int) -> None:
        self._min_rank = value
        self.master_namelist_block["model_min_rank"] = value

    @property
    def max_rank(self) -> int:
        return self._max_rank

    @max_rank.setter
    def max_rank(self, value: int) -> None:
        self._max_rank = value
        self.master_namelist_block["model_max_rank"] = value

    @property
    def num_io_procs(self) -> int:
        return self.namelist["parallel_nml"]["num_io_procs"]

    @num_io_procs.setter
    def num_io_procs(self, value: int) -> None:
        self.namelist["parallel_nml"]["num_io_procs"] = value

    @property
    def num_prefetch_proc(self) -> int:
        return self.namelist["parallel_nml"]["num_prefetch_proc"]

    @num_prefetch_proc.setter
    def num_prefetch_proc(self, value: int) -> None:
        self.namelist["parallel_nml"]["num_prefetch_proc"] = value

    @property
    def num_restart_procs(self) -> int:
        return self.namelist["parallel_nml"]["num_restart_procs"]

    @num_restart_procs.setter
    def num_restart_procs(self, value: int) -> None:
        self.namelist["parallel_nml"]["num_restart_procs"] = value

    def restart_mode(self) -> RestartMode:
        """Resolve and validate the restart mode against the allocated restart procs."""
        restart_procs = self.num_restart_procs
        mode = self.namelist.get("io_nml", {}).get("restart_write_mode", "")
        if not isinstance(mode, str):
            msg = f"task {self.task_label}, model {self.name}: restart_write_mode must be a string, got {mode!r}"
            raise TypeError(msg)
        # ICON only treats a blank string as unset: leading spaces would break its mode selection
        if not mode.strip():
            mode = "async" if restart_procs > 0 else "sync"
        try:
            restart_mode = RestartMode(mode)
        except ValueError:
            modes = tuple(m.value for m in RestartMode)
            msg = f"task {self.task_label}, model {self.name}: Unsupported restart_write_mode {mode!r}, expected one of {modes} or a blank string"
            raise ValueError(msg) from None
        if restart_mode.is_async and restart_procs == 0:
            msg = f"task {self.task_label}, model {self.name}: restart_write_mode={mode!r} requires exe cpu/gpu procs.{self.name}.restart > 0"
            raise ValueError(msg)
        if not restart_mode.is_async and restart_procs:
            msg = f"task {self.task_label}, model {self.name}: restart_write_mode={mode!r} requires exe cpu/gpu procs.{self.name}.restart = 0"
            raise ValueError(msg)
        return restart_mode

    def set_restart_link_names(self) -> None:
        """Set the links to restart files from the restart mode and the number of domains."""
        # Local import: ports depend on this module
        from sirocco.core.tasks.icon_task.ports import dynamics_grid_file_port

        if self.restart_mode().is_multifile:
            self.restart_link_names = [f"multifile_restart_{self.name}.mfr"]
            return
        n_domains = 1
        # The grid port overwrites the namelist value.
        if dynamics_grid_file_port.port_name not in self.inputs:
            filenames = self.namelist.get("grid_nml", {}).get("dynamics_grid_filename")
            if isinstance(filenames, list):
                if not filenames or not all(filenames):
                    msg = (
                        f"task {self.task_label}, model {self.name}: dynamics_grid_filename must not have empty entries"
                    )
                    raise ValueError(msg)
                n_domains = len(filenames)
        self.restart_link_names = [f"restart_{self.name}_DOM{domain:02d}.nc" for domain in range(1, n_domains + 1)]
