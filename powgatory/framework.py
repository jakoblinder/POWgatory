#!/usr/bin/env python3
"""
b2luigi Framework Base Classes for POWHEG-BOX Workflow

This module provides the base task classes and workflow definitions
that leverage b2luigi for workflow orchestration.
"""

import os
import fcntl
import getpass
import hashlib
import shutil
import socket
import luigi
import b2luigi
import subprocess
from pathlib import Path
from typing import Iterable, List, Tuple

from luigi.task import TASK_ID_INVALID_CHAR_REGEX

from .config import POWHEGConfig, container_image_in_place, stage_config


def container_hash_file(run_dir) -> Path:
    """The file with the SHA-256 of the run's container image, by which the jobs name its copy on their node."""
    return Path(run_dir) / "container.sha256"


def own_directory(directory: Path) -> Path:
    """
    directory if it is missing or belongs to this user, else (e.g. /tmp, shared by all users) its
    subdirectory named after the user.
    """
    if directory.exists() and directory.stat().st_uid != os.getuid():
        return directory / getpass.getuser()
    else:
        return directory


def file_sha256(path) -> str:
    with open(path, "rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def get_stage_number(stage: str) -> int:
    """The number of a stage: 1-4 for stage1-stage4, 3 for stage3_fullgrid, 4 for addweights."""
    if stage.startswith("stage") and not stage.endswith("_fullgrid"):
        return int(stage.replace("stage", ""))
    elif stage == "addweights":
        return 4
    elif stage == "stage3_fullgrid":
        return 3
    else:
        raise ValueError(f"Unknown stage: {stage}")


def get_stage_str(stage_number: int) -> str:
    """The name of stage 1-4, e.g. stage2."""
    assert stage_number in [1, 2, 3, 4], "Stage number must be between 1 and 4"

    return f"stage{stage_number}"


def stage_code(stage: str, grid: int = -1) -> str:
    """
    The short name of a stage in file names: p1-x2 for stage1 grid iteration 2, p3 for stage3,
    the name itself for stage3_fullgrid and the analyses (e.g. lhef).
    """
    if stage.startswith("stage") and not stage.endswith("_fullgrid"):
        if grid > 0:
            return f"p{get_stage_number(stage)}-x{grid}"
        else:
            return f"p{get_stage_number(stage)}"
    else:
        return stage


def readable_task_id(task: luigi.Task, label: str) -> str:
    """
    The task ID with label in place of luigi's summary of the parameters, which shows the first
    16 characters of the first three parameters by name, e.g.
    POWHEGStage__1__5__10__6__8____powheg_executa_1_34f94f46de. luigi's hash of all parameters
    stays at the end and keeps the ID unique. Batch jobs find their task by this ID, so label may
    depend on nothing but the parameters.
    """
    parameter_hash = task.task_id.rsplit("_", 1)[1]
    parts          = [task.get_task_family(), TASK_ID_INVALID_CHAR_REGEX.sub("_", label), parameter_hash]
    return "_".join(part for part in parts if part)


def seed_runs(seeds: Iterable[int]) -> List[Tuple[int, int]]:
    """The seeds as runs of consecutive numbers (first, last): e.g. (1, 2, 3, 5) -> [(1, 3), (5, 5)]."""
    runs = []
    for seed in sorted(seeds):
        if runs and seed == runs[-1][1] + 1:
            runs[-1] = (runs[-1][0], seed)
        else:
            runs.append((seed, seed))
    return runs


def short_repr(task: luigi.Task, hidden: Iterable[str] = ()) -> str:
    """
    The task as e.g. POWHEGStage(stage=stage1, grid_iteration=2, config=run.yaml, branch_id=1-3,5),
    for luigi's log lines: the config by its file, relative to the directory POWgatory started in,
    instead of the whole dictionary. The grid iteration only for stage 1, the only stage with
    several, no version, which POWgatory prints once at the start, and none of the parameters
    in hidden, which the task does not use.
    """
    params = dict(task.get_params())
    stage  = task.param_kwargs.get("stage")
    repr_parts = []
    for name, value in task.get_param_values(task.get_params(), [], task.param_kwargs):
        if not params[name].significant or name == "version" or name in hidden or (name == "grid_iteration" and stage != "stage1"):
            continue
        elif name == "config" and not value:
            continue  # POWHEGMultiConfigWorkflow has its configs in configuration_files
        elif name == "config":
            config_file = Path(value.get("config_file", "unknown_config.yaml")).relative_to(Path(value["cwd"]))
            repr_parts.append(f"config={config_file}")
        elif name == "branch_id" and isinstance(value, tuple):
            runs = ",".join(f"{first}-{last}" if last > first else f"{first}" for first, last in seed_runs(value))
            repr_parts.append(f"branch_id={runs}")
        else:
            repr_parts.append(f"{name}={params[name].serialize(value)}")

    return f"{task.get_task_family()}({', '.join(repr_parts)})"


class SharedDictParameter(b2luigi.DictParameter):
    """
    A DictParameter whose equal values share one frozen dict and one serialized string per process.

    luigi freezes a new copy of the dict for every task, and the scheduler keeps a JSON string of it
    per task. With thousands of branches per config, and many configs in one POWgatory, those copies
    fill the memory. The caches are keyed by the JSON text, which is what the task ID is computed
    from: FrozenOrderedDict compares equal regardless of the key order, the JSON does not.
    """
    _frozen_by_text = {}
    _shared_texts   = {}

    def normalize(self, value):
        frozen = super().normalize(value)
        return self._frozen_by_text.setdefault(super().serialize(frozen), frozen)

    def serialize(self, value):
        text = super().serialize(value)
        return self._shared_texts.setdefault(text, text)


class Task(b2luigi.Task):
    """
    Base task class for all POWHEG tasks.

    Provides:
    - Version parameter for output organization
    - Local target helpers for storing outputs
    - Common configuration access
    """

    version = luigi.Parameter(
        default="v1",
        description="Output version identifier for organizing results"
    )

    def store_parts(self):
        """
        Define the directory structure for task outputs.
        Override in subclasses for custom organization.
        """
        # return (self.__class__.__name__, self.version)
        return ()

    def base_path(self):
        raise NotImplementedError("Subclasses must implement base_path() to define output paths.")

    def local_path(self, *path):
        """
        Build local path for task outputs.
        Relative to base_path(), i.e. the run directory from the configuration.
        Arguments:
            *path (list[str]): Additional path components.
        """
        base_dir = self.base_path()
        parts    = (base_dir,) + self.store_parts() + path
        return os.path.join(*parts)

    def local_target(self, *path):
        """
        Create a local file target for task outputs.
        """
        return b2luigi.LocalTarget(self.local_path(*path))

    @property
    def __name__(self):
        """
        Return the name of the task class. (Can be overridden for custom naming.)
        """
        return self.__class__.__name__

    def publish_message(self, message: str):
        """
        Log a message to the user.
        """
        print(f"[{self.__name__}] {message}")


class POWHEGBaseTask(Task):
    """
    Base class for all POWHEG tasks.

    Provides:
    - Configuration loading
    - Container management
    - Script generation utilities
    """

    stage          = b2luigi.Parameter(
        default="stage1",
        description="POWHEG stage (stage1, stage2, stage3, stage4, stage3_fullgrid, addweights) or the name of an analysis"
    )
    grid_iteration = b2luigi.IntParameter(
        default=-1,
        description="Grid iteration number (1, 2, 3, ...) of stage 1, -1 for the other stages"
    )

    config = SharedDictParameter(hashed=True,
                                 default={},
                                 description="POWHEG configuration dictionary",
                                )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.task_id = readable_task_id(self, self.task_label())

    def task_label(self) -> str:
        """The label of the task ID: the stage and grid iteration as in file names, e.g. p1-x2."""
        return stage_code(self.stage, self.grid_iteration)

    @property
    def retry_count(self) -> int:
        """
        luigi disables a task after this many failures, so 1 means luigi never retries it.
        luigi cannot tell why a task failed, and a POWHEG failure would only fail again with the
        same seed and input. b2luigi itself resubmits Slurm jobs that were lost, stuck in
        COMPLETING or hung (see POWHEGStage.slurm_max_resubmissions and job_settings.retries).
        """
        return 1

    def __repr__(self):
        return short_repr(self)

    def base_path(self, *path):
        """
        Return the base path for task outputs, derived from the configuration.
        """
        return self.config["job_settings"]["run_dir"]

    @property
    def stage_config(self) -> dict:
        """The settings of this task's stage or analysis."""
        return stage_config(self.config, self.stage)

    @property
    def stage_number(self) -> int:
        """Return the numeric stage number for resource lookup."""
        return get_stage_number(self.stage)

    @property
    def stage_name(self) -> str:
        """The stage and grid iteration, e.g. stage1-grid2 or stage3: the key in timings.yaml and part of the Slurm job names."""
        if self.grid_iteration > 0:
            return f"{self.stage}-grid{self.grid_iteration}"
        else:
            return self.stage

    def get_config(self) -> POWHEGConfig:
        """
        Convert the stored dictionary back to a POWHEGConfig instance.
        """
        if isinstance(self.config, POWHEGConfig):
            return self.config
        else:
            return POWHEGConfig(**self.config)

    def get_log_file_dir(self):
        # Directory where b2luigi task and log files are stored
        path = os.path.join(self.config["job_settings"]["log_dir"])
        return path

    def link_stage_input(self, stage: str, grid: int = -1):
        """Point powheg.input in the run_dir at the input of stage and grid, and pwgseeds.dat at the seeds template."""

        if grid > 0:
            self.publish_message(f"Creating symlinks for {stage}, grid {grid}")
        else:
            self.publish_message(f"Creating symlinks for {stage}")

        input_file = Path(self.local_path(f"{stage_code(stage, grid)}-powheg.input"))

        self.publish_message(f"Creating symlink for powheg.input: {input_file}")

        powheg_input_link = Path(self.local_path("powheg.input"))  # The file that is needed.
        if powheg_input_link.exists() or powheg_input_link.is_symlink():
            powheg_input_link.unlink()
        # Create symlink to the input file
        powheg_input_link.symlink_to(input_file)


        # Log if source doesn't exist
        if not input_file.exists():
            self.publish_message(f"WARNING: {input_file} not found, symlink points to non-existent file")

        # Create symlink to pwgseeds.dat for POWHEG to find
        seeds_template = Path(self.config['powheg_seeds_template'])
        seeds_link     = Path(self.local_path('pwgseeds.dat'))  # Where the file is needed.

        # Always create symlink, even if source doesn't exist yet
        # (POWHEG might create it, or it might already be in place)
        if seeds_link.exists() or seeds_link.is_symlink():
            seeds_link.unlink()
        # Create symlink to the template
        seeds_link.symlink_to(seeds_template)

        # Log if source doesn't exist
        if not seeds_template.exists():
            self.publish_message(f"WARNING: {seeds_template} not found, symlink points to non-existent file")

    def setup_container(self):
        """
        Setup container image if needed.
        - If container_image is empty: run without container
        - If container_image is a local path: copy to powheg.sif,
          or use it in place if job_settings.copy_container_image is false
        - If container_image is a registry URL: pull to powheg.sif

        Returns:
            Path to the container image (powheg.sif, or the local image used in place) if used, else None.
        """
        container_image = self.config['job_settings']['container_image']
        sif_path = Path(self.config['job_settings']['run_dir']) / 'powheg.sif'

        if not container_image:
            self.publish_message("No container image specified - will run directly")
            return None

        # Many runs can share one local image, instead of a copy per run directory.
        if container_image_in_place(self.config):
            local_path = Path(container_image).resolve()
            if not local_path.exists():
                raise FileNotFoundError(f"Local container image not found: {local_path}")
            self.publish_message(f"Using local container in place: {local_path}")
            return local_path

        if sif_path.exists():
            self.publish_message(f"Container already exists at {sif_path}")
            return sif_path

        # Check if it's a local path:
        # If the container_image string contains "://", treat it as a registry URL; otherwise, treat it as a local path.
        if "://" not in container_image:
            local_path = Path(container_image).resolve()
            # if not local_path.is_absolute():
            #     local_path = Path(self.config["cwd"]) / local_path

            if local_path.exists():
                self.publish_message(f"Copying local container from {local_path}")
                shutil.copy2(local_path, sif_path)
            else:
                raise FileNotFoundError(f"Local container image not found: {local_path}")
        else:
            # It's a registry URL - pull it
            self.publish_message(f"Pulling container image: {container_image}")
            result = subprocess.run(
                ['apptainer', 'pull', str(sif_path), container_image],
                cwd=self.config["job_settings"]["run_dir"],
                capture_output=True,
                text=True
            )
            if result.returncode != 0:
                raise RuntimeError(f"Failed to pull container: {result.stderr}")
            # The jobs name their copy on the node by it (node_local_container). A local image,
            # copied or not, is hashed when powgatory starts (cli.write_container_hashes).
            elif self.config['job_settings']['container_node_dir']:
                container_hash_file(self.config['job_settings']['run_dir']).write_text(file_sha256(sif_path) + "\n")

        return sif_path

    def node_local_container(self, image: Path | None) -> Path | None:
        """
        The container image to run: with job_settings.container_node_dir a copy of image on this
        node, <container_node_dir>/<sha256>.sif (<container_node_dir>/<user>/<sha256>.sif if the
        directory belongs to someone else, e.g. /tmp), so that apptainer reads it from the node's
        disk instead of the shared filesystem, else image itself. The jobs on a node share one copy per
        image and never delete it, since other jobs may still run from it. If the copy cannot be
        made (e.g. the disk is full), image is used. Stages with batch_system local run on the node
        powgatory runs on, typically a login node, and use image, too.
        """
        node_dir = self.config['job_settings']['container_node_dir']
        if image and node_dir and self.batch_system != "local":
            try:
                image_hash  = container_hash_file(self.config['job_settings']['run_dir']).read_text().strip()
                local_image = own_directory(Path(os.path.expandvars(node_dir))) / f"{image_hash}.sif"
                self._copy_once_per_node(image, local_image, image_hash)
            except OSError as error:
                self.publish_message(f"WARNING: Running the container image from {image}, since it could not be copied to the node {socket.gethostname()}: {error}")
                return image
            else:
                return local_image
        else:
            return image

    def _copy_once_per_node(self, image: Path, local_image: Path, image_hash: str):
        """
        Copy image to local_image, unless a job on this node did so before. The lock makes the
        other jobs on the node wait for the copy, instead of each copying the image at the same time.
        """
        copy_dir = local_image.parent
        copy_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        # /tmp is shared by all users of the node: never run an image someone else put there.
        if copy_dir.stat().st_uid != os.getuid():
            raise PermissionError(f"{copy_dir} belongs to another user")

        with open(local_image.with_suffix(".lock"), "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if local_image.exists():
                self.publish_message(f"Using the container image already copied to this node: {local_image}")
                # systemd-tmpfiles deletes files in /tmp untouched for some days (5 on the MPP
                # cluster), so a copy in use is kept and an unused one goes.
                os.utime(local_image)
            else:
                self._copy_verified(image, local_image, image_hash)

    def _copy_verified(self, image: Path, local_image: Path, image_hash: str):
        """
        Copy image to local_image through a partial file, which gets local_image's name only once
        its SHA-256 is image_hash, so that no job runs a half-written or a wrong copy.
        """
        partial_copy = local_image.with_suffix(".partial")
        self.publish_message(f"Copying the container image {image} to {local_image}")
        shutil.copyfile(image, partial_copy)
        copy_hash = file_sha256(partial_copy)
        if copy_hash == image_hash:
            os.replace(partial_copy, local_image)
        else:
            partial_copy.unlink()
            raise RuntimeError(
                f"The copy of the container image {image} on the node {socket.gethostname()} has the SHA-256 {copy_hash}, but "
                f"{container_hash_file(self.config['job_settings']['run_dir'])} has {image_hash}: "
                f"the image was replaced after it was hashed."
            )

    def format_branch_id(self, seed: int | tuple) -> str:
        """
        The seed, or a group of seeds (a tuple), for job names and file names: e.g. s7, or
        s1to3_5_8to10 for (1, 2, 3, 5, 8, 9, 10).
        """
        if isinstance(seed, tuple):
            return "s" + "_".join(f"{first}to{last}" if last > first else f"{first}" for first, last in seed_runs(seed))
        else:
            return f"s{seed}"

    def job_code(self, stage: str, grid: int = -1, seed: int | tuple = 1) -> str:
        """
        Generate unique job identifier.
        Args:
            stage (str): Stage or analysis name (e.g., "stage1", "stage2", "stage3", "stage4", "lhef").
            grid (int): Grid iteration number (default: -1, meaning no grid iteration).
            seed (int | tuple): Seed of the job, or a group of seeds (default: 1).
        Returns:
            str: Unique job identifier (e.g., "p1-x1-s1" for stage1 grid iteration 1 with seed 1,
                 or "p1-x1-s1to10" for a group).
        """
        return f"{stage_code(stage, grid)}-{self.format_branch_id(seed)}"


class POWHEGWrapperTask(b2luigi.WrapperTask):
    """
    Main workflow task that orchestrates all stages.

    This is a wrapper task that requires the appropriate final stage
    based on the run.yaml configuration.
    """

    version = b2luigi.Parameter(
        default="v1",
        description="Output version identifier for organizing results",
        hashed=True
    )

    config = SharedDictParameter(hashed=True,
                                 default={},
                                 description="POWHEG configuration dictionary"
                                )

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.task_id = readable_task_id(self, self.task_label())

    def task_label(self) -> str:
        """The label of the task ID: none, the class name says what the task does."""
        return ""

    def __repr__(self):
        return short_repr(self)

    def get_config(self) -> POWHEGConfig:
        """
        Convert the stored dictionary back to a POWHEGConfig instance.
        """
        if isinstance(self.config, POWHEGConfig):
            return self.config
        else:
            return POWHEGConfig(**self.config)
