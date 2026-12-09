---
title: Standalone
icon: lucide/server
---

## :lucide-layers: Requirements

To install and run Sirocco in standalone mode, you will need an HPC system

- using the [SLURM :lucide-external-link:](https://slurm.schedmd.com/) scheduler, for now the only supported one
- with Python `>=3.12` installed

## :lucide-arrow-down-to-line: Install

Sirocco is a pure Python package available on PyPI. Directly install it on the HPC system (no root access required) from [pypi.org :lucide-external-link:](https://pypi.org/) or from a fresh clone for development. Using [`uv` :lucide-external-link:](https://docs.astral.sh/uv/) is highly recommended.
```shell
uv pip install Sirocco
```
or
```shell
git clone https://github.com/C2SM/Sirocco.git
cd Sirocco
uv sync
```

The virtual environment in which sirocco is installed can later be specified [in the workflow configuration](../configuration/tasks.md#venv).

Sirocco is run through a command line interface. Check your installation with
```shell
sirocco --help
```

## :lucide-terminal: CLI

Once the workflow [configuration](../configuration/configuration.md) is created on the HPC, it can be handled by the `sirocco` CLI. `sirocco` sub-commands can be classified in 2 groups: checking and controlling. All of them take the [configuration directory](../glossary.md#configuration-directory) as the only positional argument defaulting to the current directory and have a `--help` option.

### :lucide-check: Checking

Sirocco provides a few commands to help users check the workflow configuration.

#### `verify`

Try to load the configuration. This is helpful to catch validation issues.

#### `represent`

Unroll the workflow graph and print it as a string formatted à la `yaml`. It is mainly used as a serialization method for testing but can also help debugging.

#### `visualize`

Generate a visual representation of the workflow graph as an `svg` file. By default, it is written in the configuration directory and named after it: `<configuration directory name>.svg`. Use `--output` (`-o`) to choose another path. An example is displayed [in the cycles section](../configuration/cycles.md#example). It is pretty useful to confirm that the workflow graph corresponds to the intended nodes relationship.

!!! warning "long graph representation"

    The graph representation is produced via the [graphviz](https://graphviz.org/) library with the [dot layout engine](https://graphviz.org/docs/layouts/dot/). Trying to display the entire graph for long production workflows can lead to very long processing or even non converging algorithm for nodes and edges placement. It is advised to reduce the workflow duration for visualization.

#### `stviz`

Generate a graphical representation similar to `visualize` focusing on the [task front](../orchestration.md#the-deep-propagating-task-front) and dump it to `state.svg` in the current working directory. Use `--output` (`-o`) to choose another path. Only cycles containing tasks from the front are represented. Rank $0$ tasks (running or queued) and involved input/output data are displayed in bold. Other front tasks ($r \geq 1$) and involved input/output data are unchanged compared to `visualize`. Other tasks and data nodes are grayed out. Task ranks are also added to the tooltip (hover on the task nodes to see).

<!-- Use object to keep the embedded javascript runnable -->
<object type="image/svg+xml" data="../../assets/example_config/state.svg" width="100%">
  Your browser does not support interactive SVGs.
</object>
<figcaption markdown="span"  style="text-align: left;  font-style: normal; font-size: smaller;">
*Example status graph corresponding to the execution of [the configuration example](../configuration/cycles.md#example) with a front depth of 2*.
</figcaption>

### :material-play-pause: Controlling

Sirocco has the 3 following self-explanatory commands to control the workflow. Each of them, as well as the [continuation tasks](../orchestration.md#standalone-engine), logs information to `sirocco.log` (see [below](#example-run)) located in the configuration directory. By default Sirocco uses [ANSI escape codes](https://en.wikipedia.org/wiki/ANSI_escape_code) for coloring, which can be disabled with `--no-ansi` as a global option coming before the actual command like `sirocco --no-ansi <command> <args>`.

Commands changing the workflow, including the continuation tasks, hold a lock on it (`run/.sirocco/lock`), so that they never act on the workflow at the same time. A command waits while another one holds the lock, up to `--wait` seconds (60 by default), then gives up. Each command ends with an exit code telling how it ended:

| Exit code | Outcome |
|---|---|
| 0 | done, or nothing to do (e.g. stopping a stopped workflow) |
| 1 | failed |
| 3 | refused (e.g. restarting a running workflow) |
| 4 | busy: another command still holds the lock |
| 5 | the lock was left by a command that no longer runs: make sure none of the jobs it may have submitted is left, then remove the lock |

#### `start`

Start the workflow. Use `--cleanup` to force a fresh start from an existing workflow and wipe the `run` directory. The cleanup is refused while the workflow runs, or while tasks kept by a cool-down stop still run. Add `--force` to clean up without these checks, e.g. when the state file can't be read: first make sure no job of the workflow still runs.

#### `stop`

Stop the workflow, which means cancel all front tasks. Use `--cool-down` to keep the tasks that run or completed and only cancel the others. Tasks don't wait for the continuation task, only for their parents, so tasks of any generation of the front may already run or have completed: they are all kept.

!!! warning "Manual task cancellation"

    Do not cancel tasks manually, especially the Sirocco continuation one, this would break the workflow state.

#### `restart`

Restart a stopped workflow, even if it was stopped in cool-down mode. The tasks kept by a cool-down stop are picked up rather than submitted again, unless they failed meanwhile.

#### Example run

The workflow log and folder hierarchy below were produced by running [the configuration example](../configuration/cycles.md#example) with the default front depth of 2. The workflow was started, stopped in cool-down mode, restarted and then left to run to completion. See [Workflow folder hierarchy](../orchestration.md#workflow-folder-hierarchy) for how the run directories are organized.

``` { .ansi .scroll-y title="sirocco.log" }
--8<-- "assets/sirocco.log"
```

/// caption
Workflow log.
///

``` { .text .scroll-y title="Folder hierarchy" }
--8<-- "assets/workflow_tree.txt"
```

/// caption
Configuration directory after the workflow completed.
///

#### Troubleshooting

In the case of a failing task, the [continuation task](../orchestration.md#front-propagation) stops the workflow in [cool-down mode](#stop), letting the other running tasks terminate, and marks the workflow as failed. If needed, the workflow can later be restarted via `sirocco restart`, which picks up the tasks that kept running.

Sirocco is also designed so that any workflow task can be re-submitted interactively, so not as part of the workflow, for testing or troubleshooting purposes.

!!! example "Recovery"

    A workflow recovery mechanism will be implemented in a later version

### :material-remote: Remote handling

!!! example "Remote checking and controlling"

    Remote checking and controlling from users machines through either [FirecREST :lucide-external-link:](https://eth-cscs.github.io/firecrest-v2/) or `ssh` will be implemented in a later version.
