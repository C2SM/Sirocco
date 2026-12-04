---
title: Plugins
icon: lucide/plug
---

# Plugins

On top of general task specifications like scheduler related ones, the actual behavior of
tasks is implemented in so-called task plugins. Two of them are currently available, namely [`shell`](shell.md) and [`icon`](icon.md). The former can be considered as an **all rounder** task where users bring their own set of files (typically scripts) and the latter, as the name indicates, is specifically designed as an **interface to the ICON model**.

Specifications corresponding to a particular plugin are listed at the same level as [the ones applying to any task](../configuration/tasks.md) like `plugin` itself.

## Context file

When submitting a task with the standalone engine, Sirocco writes a `sirocco_context.yaml` file into its run directory. Both shell and ICON tasks receive this file after their runtime files have been prepared. This file describes the task's resolved inputs, outputs, and [`wait_on`](../configuration/cycles.md#wait_on) dependencies, and it exposes resolved data paths and [coordinates](../glossary.md#coordinates).

### File contents

The file contains:

- `task`: the task name, coordinates, and run directory.
- `wait_on`: task dependencies, each containing its name, coordinates, and run directory. Dependencies implied by inputs are not included here.
- `inputs` and `outputs` for shell tasks, or `components` for ICON tasks, as described below.

Input and output ports map to lists of data objects. Each input has its name, resolved absolute path, and coordinates. Each output has its name and resolved absolute path; its coordinates match `task.coordinates` and are therefore ommitted.

### Shell tasks

Shell tasks expose ports under `inputs` and `outputs`. This complements the `{PORT::port_name}` command-line placeholders.

The following example corresponds to the task `statistics foo` from the [parameterized workflow](../configuration/parameters.md#example-of-a-parameterized-workflow):

```sirocco-yaml title="sirocco_context.yaml"
task:
  name: statistics foo
  coordinates:
    date: '2026-01-01T00:00:00+00:00'
    bar: 1.5
  run_dir: /workflow/run/statistics-foo-bar1.5
inputs:
  in:
    - name: processed
      path: /workflow/run/post-proc-foo0-bar1.5/processed_output
      coordinates:
        date: '2026-01-01T00:00:00+00:00'
        bar: 1.5
        foo: 0
    - name: processed
      path: /workflow/run/post-proc-foo1-bar1.5/processed_output
      coordinates:
        date: '2026-01-01T00:00:00+00:00'
        bar: 1.5
        foo: 1
    - name: processed
      path: /workflow/run/post-proc-foo2-bar1.5/processed_output
      coordinates:
        date: '2026-01-01T00:00:00+00:00'
        bar: 1.5
        foo: 2
outputs:
  out:
    - name: stat foo
      path: /workflow/run/statistics-foo-bar1.5/stat_foo
wait_on: []
```

### ICON tasks

ICON tasks expose ports under `components.<component_name>.inputs` and `components.<component_name>.outputs`, following the [component names](icon.md#components) in the workflow configuration.

The following example describes two components with separate `restart_out` ports.

```sirocco-yaml title="sirocco_context.yaml"
task:
  name: icon_task
  coordinates:
    date: '2026-01-01T00:00:00+00:00'
  run_dir: /workflow/run/icon-task
components:
  atm:
    inputs: {}
    outputs:
      restart_out:
        - name: atm_restart
          path: /workflow/run/icon-task/multifile_restart_atm.mfr
  ocean:
    inputs: {}
    outputs:
      restart_out:
        - name: ocean_restart
          path: /workflow/run/icon-task/multifile_restart_ocean.mfr
wait_on: []
```
