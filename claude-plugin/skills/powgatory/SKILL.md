---
name: powgatory
description: Set up, start, monitor and debug POWHEG-BOX runs with POWgatory (stages 1-4 on Slurm or locally, LHEF analysis, PYTHIA shower, merged histograms). Use when the user wants to start, configure, check, rerun or debug a POWHEG run, or mentions powgatory, run.yaml, pwhg_main, powheg.input, POWHEG stages or seeds.
---

# POWgatory

POWgatory runs a POWHEG-BOX campaign from one `run.yaml`: it expands the stages into per-seed
jobs (b2luigi), submits them as Slurm job arrays or MPI jobs or runs them as local processes, and waits until
each stage is done before starting the next one:

stage 1 (`grid_iterations` iterations) → stage 2 → optional grid combination `stage3_fullgrid` →
stage 3 → stage 4 → optional analyses of the event files (`lhef`, `pythia` and any of the user's
own) → merge of the histograms of stage 2 and of each analysis.

A branch counts as done when its output files exist and are non-empty, not by exit code. Running
`powgatory -c run.yaml` again therefore only (re)runs what is incomplete.

## Rules

- Do not start a run (`powgatory -c ...` without `--dry-run`) before the user has agreed to it.
  Show what will be submitted first: the dry run, plus `ntasks`, `partition`, `time` per stage.
- The POWgatory process must keep running until the campaign is finished, often for hours or
  days. Suggest starting it in `tmux` or `screen` on a login node. If you start it yourself, use
  `nohup powgatory -c run.yaml > powgatory.log 2>&1 &` in the run's start directory, not a
  foreground command, which a timeout would kill.
- Do not edit `run.yaml` or update POWgatory while a campaign is running: the batch jobs rebuild
  the task graph from the config and the installed code, and must find the same tasks.
- Never delete or overwrite a run directory, event files or results without asking.
- POWgatory locks each run directory (one byte of `.powgatory-run-dirs.lock` in its parent
  directory), so a second process on the same run directory stops at once ("Another POWgatory is
  already running ..."). Check for a running one instead.
- Each seed writes about 20 files per stage. GPFS file systems such as `/ptmp` limit the number of
  files per user; check the quota (`mmlsquota`) before campaigns with many seeds.

## Installation

- Check first: `powgatory --version`. Ask before installing or updating anything.
- Install into a venv on a file system the batch nodes see (batch jobs use the same Python), with
  Python 3.11-3.14: `pip install git+https://github.com/jakoblinder/POWgatory.git`. It brings the
  b2luigi fork and the pinned luigi; never install `b2luigi` from PyPI, which silently ignores
  `submission_type`.
- Update: `pip install --force-reinstall git+https://github.com/jakoblinder/POWgatory.git`.
  Always reinstall POWgatory, never `b2luigi` alone, and without `--no-deps`.
- `No module named 'pkg_resources'`: luigi 3.6.0 got in; reinstall POWgatory as above.
- Never while a campaign is running (see Rules).

## Starting a run

1. The start directory holds the POWHEG executable (`pwhg_main`), the input template
   (`powheg.input-save`), and optionally `pwgseeds.dat-save`. Paths in `run.yaml` are relative to
   this directory or absolute.
2. `powgatory --init` writes `run.yaml`, from the user's template (`$POWGATORY_TEMPLATE` or
   `~/.config/powgatory/template.yaml`) or else the packaged example.
3. Adapt it. `powgatory --show-defaults` prints every option with its explanation and default:
   read it instead of guessing option names. The usual ones:
   - `powheg_executable`, `powheg_input_template`
   - `job_settings.run_dir` (all outputs go there), `job_settings.container_image`
     (registry URL, local `.sif`, or `""`). Each Slurm seed runs its own copy of the image in
     `job_settings.container_job_dir` on the node (default `/tmp/$SLURM_JOB_ID`, made by the MPP
     cluster's prolog); not on Raven and Viper (`container_job_dir_skip_clusters`).
   - `stages.<stage>.enabled`, `stages.stage1.grid_iterations`
   - `analyses.<name>.enabled` and `.executable` (see Analyses below)
   - `resources`: `batch_system` (`slurm` or `local`), `submission_type` (`array`, `single` or
     `mpi`: one multi-node job, one seed per core), `partition`, `ntasks` (number of seeds),
     `time`, `mem`
   - `powheg_parameters`: values that override the template, e.g. `ncall1`, `ncall2`,
     `nubound`, `numevts`
   `resources` and `powheg_parameters` can be set at the top level and per stage or analysis
   (`stages.<stage>.resources`, `analyses.<name>.resources`), merged key by key.
4. The POWHEG input needs `manyseeds 1`, which the default `powheg_parameters` set: POWgatory
   gives each branch its seed number. It sets `parallelstage` and `xgriditeration` itself.
   Stage 2 writes the NLO histograms `pwg-<seed>-NLO.top` only with `testplots 1`; the upper bound
   weight correction of the analyses needs `ubexcess_correct 1`.
5. `powgatory -c run.yaml --dry-run` validates the config (executables, partitions from `sinfo`,
   time limits, memory per node) and lists what would run.
6. `powgatory -c run.yaml` starts the run, from a shell in which `apptainer` is on `PATH` if a
   `container_image` is set (e.g. after `module load apptainer`). Slurm jobs start with only the
   `SLURM_*` variables (`--export=NIL`, because Slurm 23.11.3 deadlocks when it loads the login
   environment for many jobs at once); `job_settings.job_env_script` sets up the rest, by default
   the `PATH`, `HOME` and `USER` of this shell. Several configs: `powgatory -c a.yaml b.yaml ...`
   (hundreds work), each with its own `run_dir` (a shared one is refused); they share the limits
   below, and the smallest value applies.
   - `job_settings.workers` (default 250, `--workers N` overrides it): jobs submitted or running
     at the same time; a grouped Slurm submission counts once.
   - `job_settings.local_parallel_tasks` (`auto`: cores free at startup, within a cgroup CPU
     quota such as 4 per user on the MPP login nodes) and `job_settings.local_niceness` (0-19):
     local branches and presubmit scripts running at the same time, and their niceness. Each
     POWgatory process counts for itself, so with several side by side give a smaller number.
   - `resources.max_grouping_size: auto` (default): the largest job array or MPI job all Slurm
     stages can submit (Viper: 1000 array elements; `mpi` on `general` 128 nodes x 128 seeds).
   - `mem` (default 3500) is MB per seed; an `mpi` job requests it times the seeds per node. More
     than the partition's largest node has, or than its `MaxMemPerNode`, is an error.
   - `job_settings.submit_seconds_per_job` (default 1; here the largest value applies): all
     POWgatory processes of the user on the login node wait this long per submitted job before
     the next submission, so at most 60 jobs start per minute; many starts per node within a
     minute can hang Slurm 23.11.3's slurmd.

## Grid combination before stage 3

At the start of stage 3, one seed per contribution (btilde, remn, reg) combines the stage-2 grids
into a fullgrid file while all other seeds wait; this can take hours. Suggest
`stages.stage3_fullgrid.enabled: true` when stage-3 jobs run into their time limit, or when the
user mentions fullgrid files or grid combination:

- Its seeds are the first stage-3 seeds, one per contribution. Stage 3 runs the others only
  afterwards, and needs more seeds (`ntasks`) than `contributions`.
- `contributions: auto` (default) reads the number from the input; `1`, `2` or `3` sets it, e.g.
  for older POWHEG versions. The config output names the contributions it found.
- `stages.stage3_fullgrid.resources.batch_system: local` runs it on the node POWgatory runs on,
  without a Slurm time limit. Or give only this stage a longer `time`.
- It uses stage 3's `powheg_parameters` and cannot have its own. Its logs are
  `stage3_fullgrid-s<seed>.log`.
- A killed seed leaves its `pwg-<contribution>-fullgrid.lock` in the run directory, and the other
  seeds wait for it. POWgatory moves the lock aside when that seed runs again. If stage-3 seeds
  hang on "lock ... already there, waiting" while the seed named in the lock does not run (an
  empty lock, or a seed no longer in the run), ask before deleting the lock, and only when no
  stage-3 job is running.

## Analyses and merged histograms

- Each entry under `analyses:` runs its `executable` once per stage-4 seed, in
  `<run_dir>/<name>/`, with `weight_correction` (the factors `ub_btilde_corr`, `ub_remn_corr`
  from `pwgcounters-st4-<seed>.dat`) and `link_files` (further files the program needs). A seed is
  done when its `histogram` file (`<pattern with the seed>[-W1].top`) is non-empty.
- The defaults have `lhef` (`pwgLHEF_analysis-{seed}`) and `pythia`
  (`pwgoutput_py8_histos-{seed}`), disabled. For several analyses of one run (e.g. PYTHIA with
  and without MPI), add entries with names of their own (letters, digits, `_`) to the same
  config; such an entry has no defaults and sets `enabled`, `executable`, `histogram`,
  `weight_correction`, `link_files` and `merge_method`. Don't write a second config with the
  same `run_dir`: POWgatory refuses it, since it would run stages 1-4 again.
- Adding an analysis to a finished run: add it to `run.yaml` and start POWgatory again; only
  the new analysis runs (with the user's agreement, as for any run).
- `stages: has lhef, but the stages are ...`: a config from before version 2.6. Move
  `stages.lhef`/`stages.pythia` under `analyses:`, with `executable` in place of the top-level
  `lhef_executable`/`pythia_executable`, which are no longer read.
- `merge_method` for `stage2` and per analysis: 1 mean (default), 2 weighted with 1/error², 3
  sum, 4 max, 5 min, 6 sum minus the last, 0 no merge; or a list, e.g. `[1, 4, 5]`, for one
  merged file per method (`-mean`, `-max`, `-min`). Results: `pwg-mean-NLO.top`, and the
  `histogram` pattern with the method's name for the seed, e.g.
  `lhef/pwgLHEF_analysis-mean[-W<n>].top`.
- By hand: `python -m powgatory.merge 1 files... -out merged.top` (like `mergedata`), and
  `python -m powgatory.ub_correction pwgcounters-st4-*.dat` (like `FindReweightFromCounters.py`).

## Checking a run

- The POWgatory output ends with a summary: `:)` everything done, `:(` something failed.
- `squeue -u $USER`, `sacct -u $USER -S <time>` for the jobs.
- `<run_dir>/timings.yaml`: per finished stage, the number of runs and their run times.
- `<run_dir>/logs/<job_code>.log`: the program's output of one branch; `<job_code>` is e.g.
  `p1-x2-s7` (stage 1, grid iteration 2, seed 7), `p4-s12`, `stage3_fullgrid-s1`, `lhef-s3`.
  `<run_dir>/logs/<job_code>/stdout` and `stderr`: the batch job's output.
- `<run_dir>/incomplete_run_backups/`: files of earlier failed or interrupted attempts.
- `<run_dir>/run_backups/<timestamp>/`: earlier runs, moved aside by `powgatory -c run.yaml --clean`.
  `--clean` moves everything in `run_dir` but `powheg.sif` there (and a `log_dir` outside it), so the
  next run starts from stage 1; `--clean --dry-run` lists what would be moved. Like starting a run,
  only clean with the user's agreement. A POWgatory stopped with Ctrl-C has cancelled its jobs; after
  any other end (`kill`, a dropped SSH session) check `squeue` and `scancel` that run's jobs first.

## When something fails

- Fix the cause, then run `powgatory -c run.yaml` again: only incomplete branches run.
- A branch whose program failed, timed out or ran out of memory is not resubmitted
  automatically; Slurm jobs that were lost, stuck in COMPLETING or hung are, up to
  `job_settings.retries` times.
- `pwhg_main failed: ...` (or the analysis program) or `Output files ... never appeared`: read
  `<run_dir>/logs/<job_code>.log`.
- `task id ... does not exist in the locally reproduced task graph`: the config or POWgatory
  changed while jobs were queued. Stop POWgatory and start it again; finished branches stay done.
- `Stage ... uses partition '...', which sinfo does not report`: wrong partition name; the
  message lists the existing ones.
- `Unknown submission_type '...'`: a typo in `submission_type` (`single`, `array` or `mpi`).
- `Stage ... requests ... MB per node, but partition '...' has nodes with at most ... MB` (or
  `allows at most ... MB per node`): lower `mem`; for `mpi` it is multiplied by the seeds per node.
- Changed `powheg_parameters` (or template) have no effect on a stage whose
  `<run_dir>/<stage_code>-powheg.input` already exists: it is written only once. Ask, then delete
  it and `<run_dir>/symlinks_<stage>_grid<N>.done`; complete seeds keep their old results.
- `No such file or directory: 'apptainer'` in `<run_dir>/logs/<job_code>/stderr`: by default
  jobs get the `PATH` of the shell POWgatory was started from (via `job_env_script`). Load
  apptainer there (e.g. `module load apptainer`) and start POWgatory again, or load it in a
  `job_env_script` of your own.
- Many jobs hang in COMPLETING right after many started at once, and the hung check keeps
  resubmitting: Slurm 23.11.3's slurmd deadlocks while loading the login environment. POWgatory
  avoids that (`--export=NIL`, the submit throttle); if it still happens, the cluster's admins
  have to clean up the nodes.
- `Another POWgatory is already running in ...`: see Rules.

The full documentation is the README at https://github.com/jakoblinder/POWgatory.
