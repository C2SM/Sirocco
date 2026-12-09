"""Task handlers: what the standalone engine does with each kind of task.

A `PluginHandler` subclass implements the plugin specific parts (abstract methods) and
may override the generic ones (normal methods and class variables). A subclass
parametrizes `PluginHandler` with the task class it handles, e.g.
`ShellHandler(PluginHandler[ShellTask])`, which types its `task` attribute and registers it
at class creation for the plugin of that task class. The task class is a type parameter
rather than a narrowed `task: ShellTask` annotation in the subclass, which type checkers
reject as an unsafe override of a mutable attribute, and the same parameter serves both
typing and registration. The built-in handlers are the other modules of this package,
imported by `sirocco.engines.standalone`.

Handlers are created per task, on first access to `StandaloneEngine.task_handlers[task]`,
and get what all of them share: the run root and the resolved data paths (`DataPathTable`).
"""

from __future__ import annotations

import shutil
import types
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, ClassVar, TypeVar, get_args, get_origin

from ruamel.yaml import YAML

from sirocco import core
from sirocco.parsing import cycling
from sirocco.parsing.yaml_data_models import ConfigCycleTask

if TYPE_CHECKING:
    from pathlib import Path

    from sirocco.engines.standalone.tables import DataPathTable


@dataclass(kw_only=True)
class PluginHandler[T: core.Task](ABC):
    """Standalone engine behaviour for one task of type `T`"""

    handler_classes: ClassVar[dict[str, type[PluginHandler[Any]]]] = {}

    # Submission settings
    submit_filename: ClassVar[str] = "run_script.sh"
    stdouterr_filename: ClassVar[str] = "run_script.%j.o"
    context_filename: ClassVar[str] = "sirocco_context.yaml"
    clean_up_rundir: ClassVar[bool] = True  # Wipe the run directory before preparing it
    scheduler_uenv: ClassVar[bool] = True  # Let the scheduler start the job in the task uenv and view
    sirocco_job: ClassVar[bool] = False  # Job running a sirocco command, which must know its job id

    task: T
    run_root: Path  # Root of all task run directories
    data_paths: DataPathTable = field(repr=False)

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Register handler in `handler_classes`"""
        super().__init_subclass__(**kwargs)
        # Introspection to access the task class, looked up in a `PluginHandler[...]` base only. A handler
        # parametrizing a generic subclass instead, e.g. `MyHandler(MyGenericHandler[MyTask])`, is therefore not
        # registered: nothing needs it yet. It would be needed to reuse an existing handler for a derived task
        # with `task` typed accordingly, which requires that handler to be generic. To support it, also accept
        # bases whose origin is a subclass of `PluginHandler`: `issubclass(get_origin(base), PluginHandler)`.
        plugin_handler_bases = [base for base in types.get_original_bases(cls) if get_origin(base) is PluginHandler]
        task_class = get_args(plugin_handler_bases[0])[0] if plugin_handler_bases else None
        if task_class is None or isinstance(task_class, TypeVar):
            return  # Task class not given here (inherited from a parent handler, or left generic): nothing to register
        if not (isinstance(task_class, type) and issubclass(task_class, core.Task)):
            msg = f"{cls.__name__}: `PluginHandler` must be parametrized with a `Task` subclass, got {task_class!r}"
            raise TypeError(msg)
        plugin = task_class.plugin
        if plugin in PluginHandler.handler_classes:
            msg = f"standalone engine: handler for plugin {plugin!r} already registered"
            raise ValueError(msg)
        PluginHandler.handler_classes[plugin] = cls

    @staticmethod
    def from_core_task(task: core.Task, *, run_root: Path, data_paths: DataPathTable) -> PluginHandler[Any]:
        """Handler of `task`, of the class registered for its plugin"""
        if (handler_class := PluginHandler.handler_classes.get(task.plugin)) is None:
            msg = f"standalone engine: no handler for plugin {task.plugin!r}"
            raise NotImplementedError(msg)
        return handler_class(task=task, run_root=run_root, data_paths=data_paths)

    # =========== Plugin specific ===========

    @abstractmethod
    def resolve_output_paths(self) -> None:
        """Set the paths of all the task outputs in `data_paths`"""

    @abstractmethod
    def prepare_rundir_content(self) -> None:
        """Generate or copy any file required at runtime to the run directory"""

    @abstractmethod
    def get_runscript_lines(self) -> list[str]:
        """Plugin specific lines of the run script"""

    # =========== Paths ===========

    def get_rundir(self) -> Path:
        """Directory in which the task runs"""
        return (self.run_root / self.task.label).resolve()

    def get_runscript_path(self) -> Path:
        return self.get_rundir() / self.submit_filename

    # =========== Submission ===========

    def prepare_rundir(self) -> None:
        """Create (or wipe) the run directory and fill it"""
        rundir = self.get_rundir()
        if self.clean_up_rundir:
            shutil.rmtree(rundir, ignore_errors=True)
        rundir.mkdir(parents=True, exist_ok=True)
        self.prepare_rundir_content()
        # Don't build context file for internal continuation task.
        if self.task.components:
            self.write_context_file()

    @staticmethod
    def _serialize_coordinates(coordinates: dict[str, Any]) -> dict[str, Any]:
        return {key: value.isoformat() if isinstance(value, datetime) else value for key, value in coordinates.items()}

    def write_context_file(self) -> None:
        """Write resolved task metadata after preparation in the existing run directory."""
        context_dict: dict[str, Any] = {
            "task": {
                "name": self.task.name,
                "coordinates": self._serialize_coordinates(self.task.coordinates),
                "run_dir": str(self.get_rundir()),
            },
            "wait_on": [
                {
                    "name": task.name,
                    "coordinates": self._serialize_coordinates(task.coordinates),
                    "run_dir": str(self.data_paths.task_handlers[task].get_rundir()),
                }
                for task in self.task.wait_on
            ],
        }
        components = {
            name: {
                "inputs": {
                    port: [
                        {
                            "coordinates": self._serialize_coordinates(data.coordinates),
                            "path": str(self.data_paths[data]),
                        }
                        for data in input_data
                    ]
                    for port, input_data in component.inputs.items()
                },
                "outputs": {
                    port: [{"path": str(self.data_paths[data])} for data in output_data]
                    for port, output_data in component.outputs.items()
                },
            }
            for name, component in self.task.components.items()
        }
        if list(components) == [ConfigCycleTask.__SINGLE_COMPONENT_NAME__]:
            context_dict.update(components[ConfigCycleTask.__SINGLE_COMPONENT_NAME__])
        else:
            context_dict["components"] = components

        yaml = YAML(typ="safe")
        yaml.default_flow_style = False
        yaml.representer.sort_base_mapping_type_on_output = False  # Keep insertion order
        yaml.width = 4096  # Don't fold long paths
        with (self.get_rundir() / self.context_filename).open("w", encoding="utf-8") as context_file:
            yaml.dump(context_dict, context_file)

    def get_sirocco_environment_lines(self) -> list[str]:
        # TODO: Add parameters
        env_list: list[str] = []
        if isinstance(self.task.cycle_point, cycling.DateCyclePoint):
            env_list.append(f"export SIROCCO_START_DATE={self.task.cycle_point.chunk_start_date.isoformat()}")
            env_list.append(f"export SIROCCO_STOP_DATE={self.task.cycle_point.chunk_stop_date.isoformat()}")
        return env_list

    def get_link_lines(self) -> list[str]:
        link_list: list[str] = []
        for component in self.task.components.values():
            if "link" in component.inputs:
                link_list.extend([f"ln -s {self.data_paths[data]} ." for data in component.inputs["link"]])
            if "link_content" in component.inputs:
                link_list.extend(
                    [
                        f"for item in {self.data_paths[data]}/*; do ln -s ${{item}} .; done"
                        for data in component.inputs["link_content"]
                    ]
                )
        return link_list
