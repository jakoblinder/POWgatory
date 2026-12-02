# POWgatory

POWgatory runs multi-stage [POWHEG-BOX](https://powhegbox.mib.infn.it/) campaigns on a Slurm cluster, or locally. One YAML file describes the run; POWgatory expands it with [b2luigi](https://b2luigi.readthedocs.io/) into per-seed jobs, submits and tracks them stage by stage, and merges the histograms at the end.

> [!TIP]
> Using Claude Code, e.g. in VS Code? Install the POWgatory skill once, and Claude knows how to set up and run POWgatory: see [Using POWgatory with Claude Code](#using-powgatory-with-claude-code).

## Contents

- [Installation](#installation)
- [Quick start](#quick-start)
- [How a run proceeds](#how-a-run-proceeds)
- [Configuration](#configuration)
- [Slurm and local execution](#slurm-and-local-execution)
- [Grid combination](#grid-combination)
- [Analyses](#analyses)
- [Merging histograms](#merging-histograms)
- [CLI reference](#cli-reference)
- [Run directory layout](#run-directory-layout)
- [Troubleshooting](#troubleshooting)
- [Known limitations](#known-limitations)
- [How it works](#how-it-works)
- [Using POWgatory with Claude Code](#using-powgatory-with-claude-code)

## Installation

Requirements:

- Python 3.11 to 3.14.
- `git`, since `b2luigi` and `luigi` are installed from GitHub.
- For Slurm runs: `sinfo`, `scontrol`, `sbatch`, `squeue`, `sacct` and `scancel` on `PATH`.
- [Apptainer](https://apptainer.org/), if POWHEG runs in a container.
- A POWHEG-BOX build (`pwhg_main`) and its input template.

POWgatory needs a `b2luigi` that no release provides yet. It installs the `powgatory` branch of the fork [jakoblinder/b2luigi](https://github.com/jakoblinder/b2luigi/tree/powgatory), which adds Slurm array and MPI submission (`submission_type`, proposed upstream in [belle2/b2luigi#6](https://github.com/belle2/b2luigi/pull/6)) and the handling of stuck and lost Slurm jobs (see [Slurm and local execution](#slurm-and-local-execution)). With a `b2luigi` from PyPI, `submission_type` is silently ignored. `luigi` comes from a pinned commit on GitHub, because no `luigi` release supports Python 3.14 yet.

Install into a virtual environment on a file system the batch nodes can see; batch jobs run with the same Python as the `powgatory` command that submitted them:

```bash
python3.14 -m venv /path/to/venv    # any Python 3.11-3.14; the system python3 may be older
source /path/to/venv/bin/activate
pip install git+https://github.com/jakoblinder/POWgatory.git    # or: pip install /path/to/POWgatory
powgatory --version
```

**Updating.** pip does not fetch new commits of a branch by itself. Reinstall POWgatory with its dependencies:

```bash
pip install --force-reinstall git+https://github.com/jakoblinder/POWgatory.git
```

Reinstall POWgatory, not `b2luigi` alone: pip applies POWgatory's `luigi` pin only when POWgatory is part of the command, and a `luigi` from PyPI (3.6.0) fails on Python 3.14. Don't add `--no-deps` either; new commits of the fork can bring new dependencies (e.g. `xrootd`).

**Development.** Install both checkouts in editable mode, POWgatory first:

```bash
pip install -e /path/to/POWgatory
pip install -e /path/to/b2luigi    # checkout of the powgatory branch
```

## Quick start

```bash
mkdir my_run && cd my_run
cp /path/to/powheg-box/pwhg_main /path/to/powheg-box/powheg.input-save .
cp /path/to/powheg-box/pwgseeds.dat-save .    # optional; otherwise a bundled seeds file is used

powgatory --init                   # writes run.yaml from your template or the packaged example
$EDITOR run.yaml
powgatory -c run.yaml --dry-run    # validates the config and shows what would run
powgatory -c run.yaml              # runs the campaign
```

POWgatory has to keep running until the campaign is done, often for hours or days: start it in `tmux` or `screen` on a login node. Don't edit `run.yaml` or update POWgatory while a campaign runs (see [How it works](#how-it-works)).

## How a run proceeds

```
stage 1, grid 1 → … → stage 1, grid N → stage 2 → [stage3_fullgrid] → stage 3 → stage 4 → [analysis] + [analysis] + …
                                            └→ merge stage 2                                └→ merge of each analysis
```

- Each stage runs `ntasks` seeds in parallel and starts only when the previous stage is complete. Stage 1 runs `grid_iterations` times. Optional stages are in brackets: the [grid combination](#grid-combination) and the [analyses](#analyses), e.g. `lhef` and `pythia`.
- POWgatory writes each stage's `powheg.input` from your template with the stage's `powheg_parameters` (parameters missing in the template are appended), and sets `parallelstage` and `xgriditeration` itself. Placeholders like `parallelstage %(parallelstage)s` in the template are replaced as well. `manyseeds 1`, which every seed's run needs, is in the default `powheg_parameters`.
- A seed is complete when its POWHEG output files exist and are non-empty; the exit code is not used. Running `powgatory -c run.yaml` again therefore runs only what is incomplete. Seeds above 9999 (5-digit file names) work.
- Before a seed runs again, leftovers of an earlier attempt are moved to `incomplete_run_backups/`, since POWHEG refuses to overwrite e.g. an event file. When POWHEG exits with an error, its outputs are moved there too (it writes its counters file also on failure).
- A failed seed is not rerun automatically. Everything that does not depend on it still runs, and the summary at the end shows `:(`. Fix the cause and start POWgatory again.
- Only one POWgatory can run per run directory: a second one stops at once ("Another POWgatory is already running …"), also when started from another directory or node. The lock is released when the first one ends, also after a crash.
- `powgatory -c a.yaml b.yaml …` runs several independent configs in one process; hundreds work. Each needs its own `run_dir`: to analyse one run in several ways, put the analyses into one config (see [Analyses](#analyses)).

## Configuration

`run.yaml` is merged over the defaults. **All options, each with its explanation, are in [`powgatory/config/config_default.yaml`](powgatory/config/config_default.yaml)**, which `powgatory --show-defaults` prints. A typical run sets only a few (this is [`example.yaml`](powgatory/config/example.yaml), which `powgatory --init` writes without a template of your own):

```yaml
powheg_executable: "./pwhg_main"
powheg_input_template: "powheg.input-save"

job_settings:
  run_dir: "powheg_output"          # where POWHEG runs and writes its output
  log_dir: "powheg_output/logs"
  container_image: "oras://gitlab-registry.mpcdf.mpg.de/mpp/containers/jlinder/powheg:powheg-latest"

stages:
  stage1:
    enabled: true
    grid_iterations: 3
  stage2:
    enabled: true
  stage3_fullgrid:
    enabled: false
    resources:
      batch_system: local
  stage3:
    enabled: true
  stage4:
    enabled: true

analyses:                           # analyses of the stage-4 events, see Analyses
  lhef:
    enabled: false
    executable: "./lhef_analysis"
  pythia:
    enabled: false
    executable: "./main-PYTHIA82-lhef"

resources:                          # every stage, unless the stage overrides a key
  batch_system: slurm               # slurm or local
  partition: alma
  submission_type: array
  ntasks: 10                        # seeds per stage
  time: "24:00:00"
  mem: 3500                         # MB per seed

powheg_parameters:                  # values that replace those in powheg.input-save, every stage
  # ncall1:  20000
  # ncall2:  20000
  # nubound: 10000
  # numevts:  1000
```

`resources` and `powheg_parameters` can be set at the top level and per stage or analysis (`stages.<stage>.resources`, `analyses.<name>.powheg_parameters`, …). They are merged key by key: a stage that sets only `ntasks` keeps the top-level `partition`, `time` and so on. Paths are relative to the directory POWgatory is started from, or absolute. For example:

```yaml
stages:
  stage1:
    resources:
      ntasks: 1                     # per-stage settings override the global ones, key by key
    powheg_parameters:
      ncall1: 500
```

## Slurm and local execution

**Submission.** `resources.submission_type` selects how a stage's seeds go to Slurm:

- `array` (default): one job array per stage.
- `single`: one `sbatch` per seed.
- `mpi`: one multi-node job, one seed per task (`srun`). It packs one seed per core onto a node where Slurm starts one task per core (`CR_ONE_TASK_PER_CORE`, as on Viper: 128 per node), else one per CPU, and requests `mem` (per seed) times the seeds per node, since `--mem` counts per node.

`resources.max_grouping_size` is the most seeds per submission. `auto` (default) is the largest group every enabled Slurm stage can submit: for `array` the most elements of a job array (`MaxArraySize`, or `max_array_tasks` in `SchedulerParameters` if lower; Viper: 1000), for `mpi` the most nodes of a job on the stage's partition times the seeds per node (Viper `general`: 128 × 128 = 16384). Set it in the top-level `resources`: stages 1–4 and `stage3_fullgrid` share one value (luigi takes it from the first of their tasks), so a per-stage value may not take effect, and `auto` is the smallest of the stages' limits.

At startup, POWgatory checks every Slurm stage against `sinfo` and `scontrol show partition`: an unknown partition is an error, and so is a job that needs more memory per node (`mem`, for `mpi` times the seeds per node) than the partition's largest node has or than its `MaxMemPerNode` allows. A `time` above the partition's limit, more memory per node than its smallest nodes have, an `mpi` group larger than a job may be, or an `array` stage on a cluster that does not allow job arrays (`MaxArraySize` 0; use `mpi`, `single` or `batch_system: local` there) is a warning. The default `mem` is 3500 MB per seed, so that 128 seeds fit a normal Viper node (480000 MB). `sbatch` calls are at least 2 s apart.

**Limits.** `job_settings.workers` (default 250, `--workers` overrides it) is the number of jobs b2luigi keeps submitted or running at once. A grouped Slurm submission counts once for all its seeds, pending or running; each local seed and each short local helper task counts once.

`batch_system: local` runs a stage's seeds as processes on the node POWgatory runs on. At most `job_settings.local_parallel_tasks` of them run at the same time, over all stages and configs, and the presubmit scripts count among them; `auto` is the number of cores free at startup (the cores the process may use, also limited by a cgroup CPU quota such as the 4 cores per user on the MPP login nodes, at most the node's cores minus its 5-minute load average). Each POWgatory process counts for itself, so with several started side by side, give a smaller number. Right after a previous local run, its processes still count in that average, so set a number then. `job_settings.local_niceness` (0–19) runs them with that niceness. A local seed waiting for a core takes no worker. With several configs, the smallest `workers` and `local_parallel_tasks` among them apply.

**Job environment.** Slurm jobs are submitted with `--export=NIL`: they start with only the `SLURM_*` variables, and every other `--export` (also `PATH` or `NONE`) makes slurmd load the login environment on the node, where Slurm 23.11.3 deadlocks when many jobs start at once (the jobs then hang in COMPLETING). Instead, each job's wrapper sources `job_settings.job_env_script` with the `PATH`, `HOME` and `USER` of the shell POWgatory runs in as arguments. The default, `scripts/job_env.sh`, exports exactly these, so jobs find the programs that shell finds (e.g. `apptainer` from a module loaded before starting POWgatory); a script of your own can, e.g., load modules. POWgatory sets `SBATCH_EXPORT` in its own environment to the same value, since `sbatch` would prefer it over the submit file (MPCDF sets `SBATCH_EXPORT=NONE` in every login shell on Viper and Raven).

**Submission throttle.** All POWgatory processes of a user on one login node submit one after the other: at least 2 s apart, and a submission of n jobs (array elements) makes the next one wait n × `job_settings.submit_seconds_per_job` seconds (default 1, i.e. at most 60 job starts per minute), because Slurm 23.11.3's slurmd can hang when a node gets many job starts within a minute. Each submission logs `[submit throttle] waited … s, submitting … jobs`.

**Containers.** `job_settings.container_image` runs POWHEG and the analysis programs in Apptainer:

- a registry URL (`oras://…`) is pulled once into `<run_dir>/powheg.sif` before any stage runs;
- a local `.sif` is copied there, or used in place with `copy_container_image: false` (e.g. one image for many runs);
- an existing `<run_dir>/powheg.sif` is reused; `""` runs without a container;
- every Slurm job copies the image for each of its seeds into `container_job_dir` on the worker node (default `/tmp/$SLURM_JOB_ID`, which the MPP cluster's Slurm prolog creates and its epilog deletes, not Slurm itself) and runs it from there, so that no two runs read the same image file; the copy is deleted after the run, and `""` runs the image where it is. On the clusters in `container_job_dir_skip_clusters` (default `raven`, `viper`, whose user guides ask to keep data off `/tmp` and use `/ptmp`), the image is always run where it is.

Apptainer mounts only the home directory, under `$HOME`. POWgatory also binds, each at its own path, the directory it was started from, `run_dir`, its own package (`run_program.sh`, the default seeds template), the program's directory, the seeds template's directory and the analyses' `link_files` directories. Paths from the config are made absolute without resolving symlinks, so a path written as `/u/<user>/...` stays visible through the home mount even where `/u` is a symlink (Viper: to `/viper/u1`). Other files the programs read, e.g. PDF sets outside these directories, have to be under `$HOME`.

**Stuck, lost and failed jobs.** For `single` and `array`, b2luigi checks the jobs at every status poll (every 2 minutes):

| Situation | What happens |
|---|---|
| Job hangs in `COMPLETING`, the seed's outputs are complete | The seed counts as done, and the next stage can start. |
| Job `COMPLETING` for `completing_grace` seconds without the seed's outputs | The seed is resubmitted, at most `retries` times. |
| Job lost by Slurm (`NODE_FAIL`, `BOOT_FAIL`, `PREEMPTED`) | The seed is resubmitted, at most `retries` times. |
| Job `RUNNING` for `hung_start_minutes` without POWHEG output in its log | The job is cancelled and the seed resubmitted, at most `retries` times. This is typically a hanging container mount. |
| POWHEG failed, timed out or ran out of memory | The seed fails and is **not** resubmitted: it would fail again with the same seed and input. |

`retries`, `completing_grace` and `hung_start_minutes` are in `job_settings`.

## Grid combination

At the start of stage 3, POWHEG combines the stage-2 grids of each contribution (btilde, remn, reg) into a fullgrid file. One seed does this per contribution, while all other seeds wait. This can take hours, and every stage-3 job then needs a time limit that covers it. With `stage3_fullgrid`, these first seeds run as a stage of their own; stage 3 runs its other seeds afterwards:

```yaml
stages:
  stage3_fullgrid:
    enabled: true
    contributions: auto        # or 1, 2, 3
    resources:
      batch_system: local      # e.g. on the login node, without a Slurm time limit
```

- The stage has its own `resources`: run it locally, or keep Slurm and give only this stage a longer `time`. Its own `ntasks` is not used.
- Its seeds are stage-3 seeds 1 to `contributions`, with stage 3's `powheg_parameters` (it can't have its own). Stage 3 therefore needs more seeds (`ntasks`) than `contributions`.
- `contributions: auto` reads the number from `powheg_input_template` and stage 3's `powheg_parameters`, by POWHEG-BOX-RES's rules (`bbinit.f`): btilde unless `withbtilde 0`; remn with `hdamp > 0`, `hfact > 0`, `withdamp 1` or `bornzerodamp 1`, unless `withremnants 0`; reg unless `withregular 0`; remn and reg never with `bornonly 1`, `LOevents 1` or `virtonly 1`. A process without regular contributions gets one seed more than needed, which waits and then does normal stage-3 work. For other POWHEG versions, set 1, 2 or 3.
- Logs: `logs/stage3_fullgrid-s<seed>.log`; `timings.yaml` has an entry `stage3_fullgrid`.
- While a seed combines a contribution, POWHEG holds `pwg-<contribution>-fullgrid.lock`. A killed seed leaves its lock behind and all other seeds wait for it; POWgatory moves the lock into `incomplete_run_backups/` when that seed runs again (also in stage 3). A lock whose seed is no longer part of the run, or an empty one (the seed was killed right after creating it), has to be deleted by hand, while no stage-3 job runs.

## Analyses

An analysis runs its `executable` once per stage-4 seed, on that seed's event file, in its own directory `<run_dir>/<name>/`. All analyses run in parallel after stage 4, with stage 4's `ntasks`; all other `resources` and the `powheg_parameters` can be set per analysis. One run can have any number of them: the defaults have `lhef` and `pythia` (disabled), and further ones can be added under names of their own.

```yaml
analyses:
  lhef:
    enabled: true
    executable: "./lhef_analysis"
    link_files: ["powheg_output/FlavRegList"]   # further files the program needs; globs allowed
  pythia:
    enabled: true
    executable: "./main-PYTHIA82-lhef"
    resources:
      time: "48:00:00"
  pythia_nompi:                                 # an analysis of your own, in <run_dir>/pythia_nompi/
    enabled: true
    executable: "./main-PYTHIA82-lhef-nompi"
    histogram: "pwgoutput_py8_histos-{seed}"
    weight_correction: true
    link_files: []
    merge_method: 1
    powheg_parameters:
      py8MPI: 0
```

- `lhef` and `pythia` take every key they don't set from the defaults (`powgatory --show-defaults`). An analysis of your own has no defaults: it sets `enabled`, `executable`, `histogram`, `weight_correction`, `link_files` and `merge_method`. Its name may have letters, digits and `_`; it must not start with `stage`, be `p<number>` or `addweights`, or be a directory POWgatory uses in `run_dir` (`logs`, `task_files`, …).
- `histogram` is the name of the histogram file the program writes for a seed, without `.top`, with `{seed}` for the seed: `pwgLHEF_analysis-{seed}` for `lhef_analysis`, `pwgoutput_py8_histos-{seed}` for `main-PYTHIA8`. A seed is complete when this file is non-empty, with several weights `…-<seed>-W1.top`, `-W2.top`, ….
- `weight_correction: true` applies POWHEG's upper bound correction: the factors `ub_btilde_corr` and `ub_remn_corr` of every seed are computed once from `pwgcounters-st4-<seed>.dat` into `<run_dir>/ub_corrections.yaml`, as POWHEG-BOX's `FindReweightFromCounters.py` does (also by hand: `python -m powgatory.ub_correction pwgcounters-st4-*.dat`). The counters contain the numbers only with `ubexcess_correct 1` in the POWHEG input.
- Each seed gets `<seed>-powheg.input` (template, the analysis's `powheg_parameters`, the seed's factors) and links to its event file and the `link_files`. The program reads the seed and the event file on stdin.
- To add an analysis to a finished run, add it to `run.yaml` and start POWgatory again: stages 1–4 and the other analyses are complete and don't run again. A second config with the same `run_dir` is refused, since it would run stages 1–4 a second time.

Configs from before version 2.6 had `lhef` and `pythia` under `stages:` and the top-level `lhef_executable` and `pythia_executable`. Move them under `analyses:`, each with its `executable`; their directories, logs and merged files keep their names.

## Merging histograms

At the end, the histogram files (`.top`) of all seeds are merged, one file per weight, with the stage's or analysis's `merge_method`:

| Stage | Files | Merged file |
|---|---|---|
| `stage2` | `pwg-<seed>-NLO.top` (only with `testplots 1`) | `pwg-mean-NLO.top` |
| an analysis | `<name>/<histogram>[-W<n>].top` | `<name>/<histogram with mean for the seed>[-W<n>].top` |
| e.g. `lhef` | `lhef/pwgLHEF_analysis-<seed>[-W<n>].top` | `lhef/pwgLHEF_analysis-mean[-W<n>].top` |

| `merge_method` | Combination |
|---|---|
| 1 `mean` (default) | Mean of sets with equal statistics; errors added in quadrature and divided by the number of files |
| 2 `uneven` | Mean weighted with 1/error², for sets with different statistics |
| 3 `sum` | Sum (e.g. born + virtual + real) |
| 4 `max`, 5 `min` | Maximum or minimum, with its error |
| 6 `sum-last` | Sum of all but the last set, minus the last set |
| 0 | No merge for this stage |

`merge_method` can also be a list of methods, each written to a file of its own: e.g. `[1, 4, 5]` gives `…-mean…`, `…-max…` and `…-min….top`, all in the same merge job.

The merged file has the method's name in place of the seed. Seeds without a file are left out with a warning; without any file (e.g. stage 2 without `testplots 1`) nothing is merged. Each merge is one job with its stage's `resources`; stage 2's runs while stage 3 runs.

The merge (`powgatory/merge.py`) writes the same output as POWHEG's `mergedata` and reads one file at a time. All files need the same bins. By hand:

```bash
python -m powgatory.merge 1 pwgLHEF_analysis-*-W1.top             # → pwgLHEF_analysis-mean-W1.top
python -m powgatory.merge 2 files... -out merged.top -modern       # error-weighted, E notation
```

## CLI reference

```
powgatory -c run.yaml [run2.yaml ...] [OPTIONS]
powgatory --init [FILE]
powgatory --save-template FILE
powgatory --show-defaults

Options:
  -c, --config_file FILE [FILE ...]   One or more run.yaml files
  --workers N                         Jobs b2luigi keeps running at once (overrides job_settings.workers)
  --dry-run                           Validate the config and show what would run, without running it
  --clean                             Move the previous run in run_dir aside and exit (with --dry-run: only list it)
  -v, --verbose                       Print the configuration file path(s)
  --version                           Print the installed version and exit
  --init [FILE]                       Write a run config to start from into FILE (default: run.yaml) and exit
  --save-template FILE                Save FILE as your own template for --init and exit
  --show-defaults                     Print every option with its default and explanation, and exit
```

Further arguments are passed on to b2luigi.

`--clean` starts a run over from stage 1 without deleting anything: it moves everything in `run_dir` except `powheg.sif` into `run_dir/run_backups/<timestamp>/`, and the contents of a `log_dir` outside `run_dir` into its `logs/`. Earlier backups stay in `run_backups/`. It refuses while a POWgatory runs in the run directory. A POWgatory stopped with Ctrl-C cancels its Slurm jobs, but one that ended otherwise (`kill`, a dropped SSH session, `kill -9`) leaves them queued or running; they are not noticed and would write into the cleaned directory, so `scancel` them first. `--clean --dry-run` lists what would be moved.

`--init` never overwrites a file. It copies the first template that exists: `$POWGATORY_TEMPLATE`, `~/.config/powgatory/template.yaml`, or the packaged `example.yaml`. A personal template holds what stays the same from run to run, such as `container_image` or `partition`. `--save-template` copies a file to the first of the two user locations, and asks before overwriting; the template may also be a symlink, e.g. into a dotfiles repository.

## Run directory layout

Inside `job_settings.run_dir`:

- POWHEG's input and output files (`p<N>-powheg.input`, `pwg*.dat`, `pwgevents-*.lhe`, …) and the `powheg.input`/`pwgseeds.dat` symlinks of the current stage.
- `logs/<job_code>.log`: POWHEG's (or the analysis program's) output of one seed. The job code is e.g. `p1-x2-s7` (stage 1, grid iteration 2, seed 7), `p3-s12`, `stage3_fullgrid-s1` or, for an analysis, `lhef-s3`.
- `logs/<job_code>/stdout`, `stderr`: the batch job's own output.
- `timings.yaml`: run times per finished stage (shortest, longest, average, total).
- `incomplete_run_backups/`: files of earlier failed or killed attempts.
- `run_backups/<timestamp>/`: earlier runs, moved aside by `--clean`.
- `ub_corrections.yaml` and a directory per analysis, e.g. `lhef/`: see [Analyses](#analyses); `pwg-mean-NLO.top`: see [Merging histograms](#merging-histograms).
- `task_files/`: b2luigi's generated job scripts.

The lock file `.powgatory-run-dirs.lock` is in the directory that contains the run directory.

## Troubleshooting

- **A seed fails with `pwhg_main failed: …` (or the analysis program's name) or `Output files … never appeared`**: read `logs/<job_code>.log`. Rerunning `powgatory` runs only the incomplete seeds.
- **`task id … does not exist in the locally reproduced task graph`**: `run.yaml` or POWgatory changed while jobs were queued. Stop POWgatory and start it again; finished seeds stay done.
- **`Stage … uses partition '…', which sinfo does not report`**: wrong partition name; the message lists the existing ones.
- **`Stage … requests … MB per node, but partition '…' has nodes with at most … MB`** (or `allows at most … MB per node`): no node of the partition can run the job. Lower `mem`; for `mpi` it is multiplied by the seeds per node.
- **`Another POWgatory is already running in …`**: one is still running on that run directory.
- **`Unknown submission_type '…'`**: a typo in `submission_type`.
- **`stages: has lhef, but the stages are …`**: a config from before version 2.6; see the end of [Analyses](#analyses).
- **A stage silently doesn't run**: read the warnings printed at startup (e.g. a stage enabled while the stage before it is disabled).
- **`ModuleNotFoundError: No module named 'pkg_resources'`**: `luigi` 3.6.0 got installed, usually by updating `b2luigi` on its own. Reinstall POWgatory (see [Installation](#installation)).
- **Container pull fails**: check that `apptainer` is on `PATH` and the registry is reachable.
- **`No such file or directory: 'apptainer'`** in a job's `stderr`: `apptainer` was not on `PATH` in the shell POWgatory was started from. Load it there (e.g. `module load apptainer`) and start POWgatory again.

## Known limitations

- The `addweights` stage is in the configuration but has no implementation; enabling it has no effect.
- `lhef_analysis` writes its `.top` files every 20000 events, not only at the end. An analysis seed with more events that is killed during the run can leave files that count as complete; delete them to rerun that seed.
- A stage's input file is written only once: `powheg_parameters` or a template changed later are not applied to a `run_dir` in which the stage's `<stage_code>-powheg.input` already exists. Delete it and `symlinks_<stage>_grid<N>.done` to have it written again; seeds that are already complete keep their results.
- A job that hangs before POWgatory has moved an earlier attempt's log aside is not detected as hung, because that old log already shows POWHEG output. It runs into its time limit and the seed fails; `scancel` it and rerun `powgatory`.

## How it works

Each stage is a chain of b2luigi tasks (`powgatory/tasks.py`): `POWHEGStageSetup` writes the stage's input file, `POWHEGCreateSymlinks` points `powheg.input` and `pwgseeds.dat` at it, one `POWHEGStage` per seed runs POWHEG (`scripts/run_program.sh`, optionally in the container), and `POWHEGStageTimings` writes `timings.yaml`. The timings task is the join point: the next stage depends on it. `POWHEGPresubmit` runs `job_settings.presubmit` and prepares the container once, before everything else. The analyses add `POWHEGWeightCorrection`, `POWHEGAnalysisSetup` and `POWHEGAnalysis`, the merges `POWHEGMerge`.

A batch job gets only the config file and its task ID. It rebuilds the config and the task graph and looks its task up by the ID, which contains a hash of the whole config. Editing `run.yaml` or updating POWgatory while jobs are queued therefore makes them fail ("task id … does not exist"). Nothing queried from Slurm goes into the config, so batch jobs send no request to the Slurm controller.

## Using POWgatory with Claude Code

This repository is also a Claude Code plugin marketplace. Its plugin `powgatory` brings a skill that tells Claude how to set up, start, monitor and debug POWgatory runs, so you can ask Claude in any run directory, e.g. "start a POWHEG run with 200 seeds from this powheg.input-save". Claude still asks before it starts a run, and shows what would be submitted first.

> [!TIP]
> **Installation in the VS Code extension** ([docs](https://code.claude.com/docs/en/vs-code#manage-plugins)):
> 1. Type `/plugins` in the Claude Code prompt box. This opens the plugin manager.
> 2. In its **Marketplaces** tab, add the marketplace `jakoblinder/POWgatory`.
> 3. In its **Plugins** tab, install `powgatory` for yourself (user scope), so that it is available in all your projects.

In Claude Code in the terminal: `/plugin install powgatory --marketplace jakoblinder/POWgatory` (before Claude Code 2.1.275: `/plugin marketplace add jakoblinder/POWgatory`, then `/plugin install powgatory@powgatory`).

Update with `claude plugin update powgatory@powgatory` (then `/reload-plugins` in an open session). The skill is `claude-plugin/skills/powgatory/SKILL.md`; a new version is published by raising `version` in `claude-plugin/.claude-plugin/plugin.json`.

## License

GNU General Public License v3.0 — see [LICENSE](LICENSE).
