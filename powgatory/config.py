#!/usr/bin/env python3
"""
POWHEG-BOX b2luigi workflow configuration manager

"""
from pathlib import Path
import functools
import math
import os
import re
import shutil
import yaml
import sys
import subprocess
from typing import Dict, Any, List, Optional, Tuple

from .merge import METHOD_NAMES
from .grid_contributions import grid_contributions

# The settings every analysis has; lhef and pythia get them from config_default.yaml, an analysis
# of the user's own has to set them all.
ANALYSIS_KEYS = ("enabled", "executable", "histogram", "weight_correction", "link_files", "merge_method")

# merge_method of a stage whose histogram files are not merged.
NO_MERGE = 0

# The environment of the Slurm jobs, as for sbatch --export: NIL gives them only the SLURM_*
# variables, and job_settings.job_env_script sets up the rest (POWHEGStage.env_script). Any other
# value without ALL (e.g. PATH, NONE) makes slurmd load the user's login environment on the node,
# in a forked child that deadlocks in Slurm 23.11.3 when many jobs start at once (confirmed by the
# MPP cluster's admins, 1 Dec 2026); the jobs then stay in COMPLETING. Used for the submit file
# (POWHEGStage.slurm_settings) and for SBATCH_EXPORT (cli.py), which sbatch would prefer over it.
SLURM_EXPORT = "NIL"

# The Slurm queries below are cached, so that a POWgatory with many configs sends each of them
# once: the Slurm controller limits the requests per user (rl_enable in SlurmctldParameters), and
# hundreds of them in a row make the commands fail.


@functools.cache
def slurm_partitions() -> Dict[str, Dict[str, Any]]:
    """
    The nodes and limits of every partition, from sinfo and `scontrol show partition`:
    - nodes: the number of nodes; max_job_nodes: the most nodes one job may have (MaxNodes, at
      most the number of nodes);
    - cpus, cores: the CPUs (hardware threads) and cores per node, the smallest of its nodes;
    - min_memory, max_memory: the memory of its smallest and largest node in MB;
    - max_mem_per_node: the partition's MaxMemPerNode in MB, None if unlimited;
    - time_limit: as sinfo prints it.
    With --exact, sinfo prints one row per node configuration, instead of lower bounds marked with
    "+" for nodes that differ. It is not stored in the config: batch jobs rebuild the config to find
    their task ID and would otherwise each have to query Slurm again, and get exactly the same answer.
    """
    output = subprocess.check_output(["sinfo", "--exact", "--noheader", "-o", "%P %D %c %z %m %l %s"]).decode()

    partitions: Dict[str, Dict[str, Any]] = {}
    job_sizes: Dict[str, str] = {}
    for line in output.strip().splitlines():
        partition, nodes, cpus, sct, memory, time_limit, job_size = line.split()
        partition = partition.rstrip("*")  # sinfo marks the default partition with "*"
        sockets, cores_per_socket, _ = (int(field.rstrip("+")) for field in sct.split(":"))
        cpus, cores, memory = int(cpus.rstrip("+")), sockets * cores_per_socket, int(memory.rstrip("+"))
        entry = partitions.setdefault(partition, {
            "nodes": 0, "cpus": cpus, "cores": cores, "min_memory": memory, "max_memory": memory,
            "max_mem_per_node": None, "time_limit": time_limit,
        })
        entry["nodes"]     += int(nodes)  # one row per node configuration (and state) of the partition
        entry["cpus"]       = min(entry["cpus"], cpus)
        entry["cores"]      = min(entry["cores"], cores)
        entry["min_memory"] = min(entry["min_memory"], memory)
        entry["max_memory"] = max(entry["max_memory"], memory)
        job_sizes[partition] = job_size  # e.g. "1-128", "1" or "1-infinite", the same in every row

    for partition, entry in partitions.items():
        max_nodes = job_sizes[partition].rpartition("-")[2]
        entry["max_job_nodes"] = min(int(max_nodes), entry["nodes"]) if max_nodes.isdigit() else entry["nodes"]

    # sinfo does not print MaxMemPerNode (e.g. Viper's shared partition small: half a node)
    if shutil.which("scontrol") is not None:
        output = subprocess.check_output(["scontrol", "--oneliner", "show", "partition"]).decode()
        for line in output.splitlines():
            settings = dict(re.findall(r"(\S+?)=(\S*)", line))
            max_mem_per_node = settings.get("MaxMemPerNode", "UNLIMITED")
            if settings.get("PartitionName") in partitions and max_mem_per_node.isdigit():
                partitions[settings["PartitionName"]]["max_mem_per_node"] = int(max_mem_per_node)

    return partitions


@functools.cache
def slurm_config() -> Dict[str, str]:
    """`scontrol show config` as a dict of strings, or {} where there is no Slurm."""
    if shutil.which("scontrol") is None:
        return {}
    # scontrol ends the output with a ping of the controller and exits with 1 if the ping fails,
    # e.g. while the controller is busy, although the configuration before it is complete. So the
    # output counts if it has every setting POWgatory reads (slurm_max_array_size,
    # slurm_tasks_per_node); scontrol prints each of them, as "(null)" if it is not set.
    result = subprocess.run(["scontrol", "show", "config"], capture_output=True, text=True)
    settings = {key.strip(): value.strip() for key, sep, value in (line.partition("=") for line in result.stdout.splitlines()) if sep}
    missing = [key for key in ("MaxArraySize", "MaxTasksPerNode", "SchedulerParameters", "SelectTypeParameters") if key not in settings]
    if missing:
        raise RuntimeError(f"ERROR: 'scontrol show config' (exit code {result.returncode}) did not report {', '.join(missing)}: {result.stderr.strip()}")
    return settings


def container_job_dir(config) -> str:
    """
    job_settings.container_job_dir, or "" on a cluster in container_job_dir_skip_clusters. Only for
    the process that submits the jobs: it asks Slurm for the cluster's name (ClusterName).
    """
    job_settings = config["job_settings"]
    if slurm_config().get("ClusterName") in job_settings["container_job_dir_skip_clusters"]:
        return ""
    else:
        return job_settings["container_job_dir"]


def slurm_max_array_size() -> int:
    """
    The most elements a job array may have, or 1 where there is no Slurm (local branches are never
    grouped). Job array indices run from 0 to MaxArraySize - 1, and b2luigi numbers the elements
    from 0, so a job array can have MaxArraySize elements, unless max_array_tasks in
    SchedulerParameters is lower (Viper: MaxArraySize 30001, max_array_tasks 1000).
    """
    settings = slurm_config()
    if not settings:
        return 1
    max_array_size = int(settings["MaxArraySize"])
    for parameter in settings.get("SchedulerParameters", "").split(","):
        name, _, value = parameter.partition("=")
        if name.strip() == "max_array_tasks" and value.strip().isdigit():
            max_array_size = min(max_array_size, int(value))
    return max_array_size


def slurm_tasks_per_node(partition_info: Dict[str, Any]) -> int:
    """
    The most seeds an MPI job runs on one node of a partition (partition_info from
    slurm_partitions()): one per core where Slurm starts at most one task per core
    (CR_ONE_TASK_PER_CORE in SelectTypeParameters, as on Viper, where 256 tasks on a node of 128
    cores are refused), else one per CPU. MaxTasksPerNode only caps it: it limits what srun starts,
    not what the hardware has.
    """
    settings = slurm_config()
    if "CR_ONE_TASK_PER_CORE" in settings.get("SelectTypeParameters", "").upper():
        tasks_per_node = partition_info["cores"]
    else:
        tasks_per_node = partition_info["cpus"]
    max_tasks_per_node = settings.get("MaxTasksPerNode", "")
    if max_tasks_per_node.isdigit():
        tasks_per_node = min(tasks_per_node, int(max_tasks_per_node))
    return tasks_per_node


def slurm_max_mpi_size(partition: str) -> int:
    """The most seeds of one MPI job on a partition: its most nodes per job x seeds per node."""
    partition_info = slurm_partitions()[partition]
    return partition_info["max_job_nodes"] * slurm_tasks_per_node(partition_info)


def analysis_names(config) -> List[str]:
    """The names of the analyses (analyses:), each also the name of its directory in run_dir."""
    return list(config["analyses"])


def stage_configs(config) -> Dict[str, Dict[str, Any]]:
    """
    The settings of every stage and analysis by name, the POWHEG stages first. Inside the tasks an
    analysis is a stage like the others, so the names of stages and analyses never overlap.
    """
    return {**config["stages"], **config["analyses"]}


def stage_config(config, stage: str) -> Dict[str, Any]:
    """The settings of a stage or an analysis."""
    if stage in config["analyses"]:
        return config["analyses"][stage]
    else:
        return config["stages"][stage]


def slurm_submissions(config) -> Tuple[Tuple[str, str], ...]:
    """The (submission_type, partition) pairs of a config's enabled Slurm stages and analyses, sorted."""
    return tuple(sorted({
        (stage["resources"]["submission_type"], stage["resources"]["partition"])
        for stage in stage_configs(config).values()
        if stage["enabled"] and stage["resources"]["batch_system"] == "slurm"
    }))


@functools.cache
def auto_grouping_size(submissions: Tuple[Tuple[str, str], ...]) -> int:
    """
    max_grouping_size auto for the (submission_type, partition) pairs of a config's Slurm stages
    (slurm_submissions()): the largest group every one of them can submit as one job, i.e. the
    smallest of the largest job array and the largest MPI job of each partition. luigi takes one
    group size per task family, from its first task, so all stages need the same value. A single
    stage submits one job per seed and has no limit; without any limit, auto is the largest job
    array, as before there were MPI stages. Printed once per value.
    """
    limits = {}
    for submission_type, partition in submissions:
        if submission_type == "array":
            limits["elements of a job array"] = slurm_max_array_size()
        elif submission_type == "mpi":
            partition_info = slurm_partitions()[partition]
            tasks_per_node = slurm_tasks_per_node(partition_info)
            limits[f"mpi on {partition}: {partition_info['max_job_nodes']} nodes x {tasks_per_node} seeds per node"] = (
                partition_info["max_job_nodes"] * tasks_per_node
            )
    if not limits:
        limits["elements of a job array"] = slurm_max_array_size()

    reason, value = min(limits.items(), key=lambda limit: limit[1])
    if slurm_config():
        print(f"max_grouping_size: auto -> {value} ({reason})")
    return value


def slurm_memory_mb(mem: Any) -> Optional[int]:
    """mem as sbatch --mem takes it (MB, or a number with the unit K, M, G or T) in MB, None otherwise."""
    if isinstance(mem, bool):
        return None
    if isinstance(mem, int):
        return mem
    match = re.fullmatch(r"\s*(\d+)\s*([KMGT]?)B?\s*", str(mem), flags=re.IGNORECASE)
    if match is None:
        return None
    factor = {"K": 1 / 1024, "": 1, "M": 1, "G": 1024, "T": 1024 ** 2}[match.group(2).upper()]
    return math.ceil(int(match.group(1)) * factor)


class POWHEGConfig:
    """
    Configuration manager that loads run.yaml and queries live per-partition Slurm info.
    """

    def __init__(self, **kwargs):
        """
        Args:
            **kwargs: Configuration entries, usually the parsed run.yaml (see from_yaml).
                      They are merged onto the defaults from config/config_default.yaml.
        """
        # Merge provided kwargs onto the defaults, recursively, so that a nested override
        # (e.g. a "resources" block missing a key like "max_grouping_size") doesn't wipe out
        # the sibling defaults for that same section.
        defaults    = POWHEGConfig.get_defaults()
        self.config = POWHEGConfig._deep_merge(defaults, kwargs)
        self.validate_stages_and_analyses(stage_names=list(defaults["stages"]))

        if "cwd" not in self.config:
            # Put the directory where the workflow is run into the config, so that tasks can use it.
            # Do it only once, so that it is not overwritten if it is part of the config file.
            self.config["cwd"] = Path.cwd()

        if "python" not in self.config:
            # Put the path to the python executable into the config, so that tasks can use it.
            # Do it only once, so that it is not overwritten if it is part of the config file.
            self.config["python"] = Path(sys.executable)


        # Make the paths absolute with os.path.abspath: it joins a relative path to the current
        # directory and removes "." and ".." by name, but, unlike Path.resolve(), keeps symlinks, so
        # that the paths stay as written. On Viper e.g. /u/<user> is a symlink to /viper/u1/<user>, and
        # the container, which mounts the home directory as $HOME, only has the former.
        for key in ["powheg_executable", "powheg_input_template", "powheg_seeds_template", "script_dir", "cwd"]:
            if key in self.config:
                self.config[key] = Path(os.path.abspath(self.config[key]))

        # A string, not a Path, since nested values are not converted in to_dict.
        for analysis in self["analyses"].values():
            analysis["executable"] = os.path.abspath(analysis["executable"])

        # Output directories, the same way
        for key in ["run_dir", "log_dir"]:
            if key in self.config["job_settings"]:
                self.config["job_settings"][key] = Path(os.path.abspath(self.config["job_settings"][key]))

        # Create directories
        self["job_settings"]["run_dir"].mkdir(exist_ok=True)
        self["job_settings"]["log_dir"].mkdir(exist_ok=True)

        # The grid combination runs stage-3 seeds, which all have to run with the same input.
        if "powheg_parameters" in self["stages"]["stage3_fullgrid"]:
            raise ValueError(
                "ERROR: stage3_fullgrid runs stage-3 seeds with stage3's powheg_parameters. "
                "Set them under stages.stage3.powheg_parameters instead."
            )

        # Complete resources and powheg_parameters information for each stage and analysis,
        # so that each has its own resources and powheg_parameters,
        # either from its own config or from the global defaults.
        for settings in stage_configs(self).values():
            if "resources" not in settings:
                settings["resources"] = self["resources"]
            else:
                for resource in self["resources"]:
                    if resource not in settings["resources"]:
                        settings["resources"][resource] = self["resources"][resource]
            if "powheg_parameters" not in settings:
                settings["powheg_parameters"] = self["powheg_parameters"]
            else:
                for param in self["powheg_parameters"]:
                    if param not in settings["powheg_parameters"]:
                        settings["powheg_parameters"][param] = self["powheg_parameters"][param]

        # The grid combination runs the first stage-3 seeds, one per contribution whose grids
        # POWHEG combines (see tasks.grid_combination_seeds). The count is read from the files,
        # so that batch jobs get the same config and task IDs.
        grid_combination = self["stages"]["stage3_fullgrid"]
        grid_combination["powheg_parameters"] = self["stages"]["stage3"]["powheg_parameters"]
        if grid_combination["enabled"] and grid_combination["contributions"] == "auto":
            contributions = grid_contributions(self["powheg_input_template"], grid_combination["powheg_parameters"])
            grid_combination["contributions"] = len(contributions)
            print(f"stage3_fullgrid: the grids of {', '.join(contributions) or 'no contribution'} are combined, "
                  f"according to {self['powheg_input_template']} and stage3's powheg_parameters.")

        exclude_nodes = self["job_settings"]["exclude_nodes"] or []
        if isinstance(exclude_nodes, str):
            exclude_nodes = [node.strip() for node in exclude_nodes.split(",")]
        self["job_settings"]["exclude_nodes"] = exclude_nodes

        # merge_method is one method or a list of them, each merged into a file of its own.
        for merged_stage in ["stage2", *analysis_names(self)]:
            merge_method = stage_config(self, merged_stage)["merge_method"]
            if isinstance(merge_method, list):
                merge_methods = merge_method
            elif merge_method == NO_MERGE:
                merge_methods = []
            else:
                merge_methods = [merge_method]
            stage_config(self, merged_stage)["merge_method"] = merge_methods

        for warning in self.validate_workflow_structure():
            print(warning)

        print(f"Configuration loaded from {self['config_file']}:")
        for key, value in self.items():
            print(f"  {key}: {value}")

    @staticmethod
    def _deep_merge(base: Dict[str, Any], overrides: Dict[str, Any]) -> Dict[str, Any]:
        """Recursively merge `overrides` onto `base`, without dropping base keys that `overrides` doesn't set."""
        merged = dict(base)
        for key, value in overrides.items():
            if isinstance(value, dict) and isinstance(merged.get(key), dict):
                merged[key] = POWHEGConfig._deep_merge(merged[key], value)
            else:
                merged[key] = value
        return merged

    @staticmethod
    def get_defaults():
        """Set default values for missing configuration keys."""
        # config/ and scripts/ ship inside the package, so they are found the same way
        # in a regular and in an editable install.
        package_path = Path(os.path.abspath(Path(__file__).parent))  # absolute, symlinks kept
        default_config_file = package_path / "config/config_default.yaml"
        with open(default_config_file, 'r') as f:
            config_dict = yaml.safe_load(f)
        config_dict['config_file'] = default_config_file

        # Load default pwgseeds.dat-save from workflow config directory
        pwgseeds_default = package_path / "config/pwgseeds.dat-save"
        config_dict['powheg_seeds_template'] = pwgseeds_default

        config_dict['script_dir'] = package_path / "scripts"

        if config_dict["powheg_parameters"] == None:
            config_dict["powheg_parameters"] = {}
        if config_dict["resources"] == None:
            config_dict["resources"] = {}

        return config_dict

    @staticmethod
    def _parse_slurm_time(time_str: str) -> Optional[int]:
        """
        Parse a Slurm-style time limit into a number of seconds, or None if unlimited.

        Accepts every format Slurm uses (e.g. sinfo prints "30:00" for a 30 minute limit):
        "MM", "MM:SS", "HH:MM:SS", "D-HH", "D-HH:MM", "D-HH:MM:SS", and "UNLIMITED"/"infinite".
        Raises ValueError for anything else.
        """
        time_str = time_str.strip()
        if time_str.lower() in ("unlimited", "infinite", "infinite*"):
            return None

        days = 0
        if "-" in time_str:
            days_str, time_str = time_str.split("-")
            days = int(days_str)
            # With a day count, the fields are hours[:minutes[:seconds]].
            fields = [int(field) for field in time_str.split(":")]
            if not 1 <= len(fields) <= 3:
                raise ValueError(f"Invalid Slurm time format: {time_str}")
            h, m, s = (fields + [0, 0])[:3]
        else:
            # Without a day count, the fields are [[hours:]minutes:]seconds, except that a
            # single number means minutes.
            fields = [int(field) for field in time_str.split(":")]
            if len(fields) == 1:
                h, m, s = 0, fields[0], 0
            elif len(fields) == 2:
                h, (m, s) = 0, fields
            elif len(fields) == 3:
                h, m, s = fields
            else:
                raise ValueError(f"Invalid Slurm time format: {time_str}")

        return days * 86400 + h * 3600 + m * 60 + s

    @classmethod
    def from_yaml(cls, config_file: str) -> 'POWHEGConfig':
        """Create config instance from YAML file."""
        # Resolved, unlike the other paths: framework.py makes it relative to cwd, which getcwd()
        # always returns with the symlinks resolved.
        config_file = Path(config_file).resolve()
        try:
            with open(config_file, 'r') as f:
                config_dict = yaml.safe_load(f)
            config_dict['config_file'] = str(config_file)

            # A block that is missing, or present with every entry commented out (parsed as None),
            # falls back to the defaults via the deep merge in __init__.
            for key in ["powheg_parameters", "resources", "analyses"]:
                if config_dict.get(key) is None:
                    config_dict[key] = {}

            return cls(**config_dict)

        except yaml.YAMLError as e:
            print(f"ERROR: Failed to parse {config_file}: {e}")
            sys.exit(1)

    def to_dict(self):
        """Return the configuration dictionary."""
        output_dict = self.config.copy()
        # Convert Path objects to strings for serialization
        for key in ["powheg_executable", "powheg_input_template", "powheg_seeds_template", "script_dir", "cwd", "python"]:
            if key in output_dict:
                output_dict[key] = str(output_dict[key])
        for key in ["run_dir", "log_dir"]:
            if key in output_dict.get("job_settings", {}):
                output_dict["job_settings"][key] = str(output_dict["job_settings"][key])
        return output_dict

    def validate_stages_and_analyses(self, stage_names: List[str]):
        """
        Check that stages: has only the POWHEG stages (stage_names, those of config_default.yaml)
        and that every analysis has a name usable as directory name, distinct from the stages, and
        every key in ANALYSIS_KEYS. Raises ValueError otherwise.
        """
        unknown_stages = [name for name in self["stages"] if name not in stage_names]
        if unknown_stages:
            raise ValueError(
                f"ERROR: stages: has {', '.join(unknown_stages)}, but the stages are {', '.join(stage_names)}. "
                f"Analyses of the stage-4 events are set under analyses:."
            )

        # The name is the analysis's directory in run_dir and the start of its log files
        # (<name>-s<seed>.log), so it must differ from what the stages and POWgatory's own tasks
        # use: framework.stage_code takes a name starting with "stage" for a POWHEG stage, the
        # stages' logs start with p<N>-, and POWHEGStageTimings finds an analysis's logs by
        # "<name>-", which with a "-" in names would also match those of an analysis <name>-<more>.
        reserved_names = ("logs", "task_files", "run_backups", "incomplete_run_backups", "presubmit", "weight_correction")
        for name, analysis in self["analyses"].items():
            if not re.fullmatch(r"[A-Za-z0-9_]+", name):
                raise ValueError(f"ERROR: The analysis {name!r} needs a name of letters, digits and _, since it is also its directory in run_dir.")
            elif name in stage_names or name.startswith("stage") or re.fullmatch(r"p[0-9]+", name) or name in reserved_names:
                raise ValueError(
                    f"ERROR: The analysis {name!r} needs another name: addweights, names starting with stage and "
                    f"p<number> belong to the stages, and {', '.join(reserved_names)} are used in run_dir."
                )
            elif not isinstance(analysis, dict):
                raise ValueError(f"ERROR: The analysis {name} is {analysis!r}, expected its settings {', '.join(ANALYSIS_KEYS)}.")

            missing_keys = [key for key in ANALYSIS_KEYS if key not in analysis]
            if missing_keys:
                raise ValueError(
                    f"ERROR: The analysis {name} has no {', '.join(missing_keys)}. An analysis other than lhef and "
                    f"pythia has no defaults; see powgatory --show-defaults for what lhef and pythia set."
                )
            elif not isinstance(analysis["histogram"], str) or "{seed}" not in analysis["histogram"]:
                raise ValueError(
                    f"ERROR: The analysis {name} has histogram {analysis['histogram']!r}, expected the name of a "
                    f"seed's histogram file without .top, with {{seed}} in place of the seed, e.g. pwgLHEF_analysis-{{seed}}."
                )

    def validate_workflow_structure(self):
        """
        Validate that enabled stages are consistent with their dependencies.

        Stage dependencies (noting that Stage 1 has iterations):
        - Stage 1 (all iterations) → Stage 2
        - Stage 2 → Stage 3 grid combination (stage3_fullgrid, optional) → Stage 3
        - Stage 3 → Stage 4
        - Stage 4 → analyses/AddWeights (optional)

        Args:
            config: POWHEGConfig instance

        Returns:
            List of warning messages (empty if all valid)
        """
        stages = self['stages']
        warnings = []

        # Helper to check if stage is enabled
        def is_enabled(stage_name):
            stage_config = stages.get(stage_name, {})
            if isinstance(stage_config, dict):
                return stage_config.get('enabled', False)
            return stage_config is True

        # Check Stage 2 requires Stage 1
        if is_enabled('stage2') and not is_enabled('stage1'):
            warnings.append("WARNING: Stage 2 is enabled but Stage 1 is disabled")

        # Check Stage 3 requires Stage 2
        if is_enabled('stage3') and not is_enabled('stage2'):
            warnings.append("WARNING: Stage 3 is enabled but Stage 2 is disabled")

        # Check the Stage 3 grid combination requires Stage 2
        if is_enabled('stage3_fullgrid') and not is_enabled('stage2'):
            warnings.append("WARNING: Stage stage3_fullgrid is enabled but Stage 2 is disabled")

        # The grid combination runs the first seeds of Stage 3, which needs seeds of its own: its
        # timings task fails without any.
        if is_enabled('stage3_fullgrid'):
            contributions = stages['stage3_fullgrid']['contributions']
            stage3_ntasks = stages['stage3']['resources']['ntasks']
            if contributions not in (1, 2, 3):
                raise ValueError(f"ERROR: Stage stage3_fullgrid has {contributions!r} contributions, expected 1, 2 or 3 (or auto).")
            elif stage3_ntasks <= contributions:
                raise ValueError(
                    f"ERROR: Stage stage3_fullgrid runs the first {contributions} seeds of Stage 3, which has only "
                    f"{stage3_ntasks} (ntasks). Give Stage 3 more seeds, or disable stage3_fullgrid."
                )

        # Check Stage 4 requires Stage 3
        if is_enabled('stage4') and not is_enabled('stage3'):
            warnings.append("WARNING: Stage 4 is enabled but Stage 3 is disabled")

        # Check the analyses require Stage 4
        for name, analysis in self['analyses'].items():
            if analysis['enabled'] and not is_enabled('stage4'):
                warnings.append(f"WARNING: The analysis {name} is enabled but Stage 4 is disabled")

        # Check AddWeights requires Stage 4
        if stages.get('addweights', {}).get('enabled', False) and not is_enabled('stage4'):
            warnings.append("WARNING: AddWeights is enabled but Stage 4 is disabled")

        # Check Stage 1 grid iterations configuration
        stage1_config = stages.get('stage1', {})
        if isinstance(stage1_config, dict) and stage1_config.get('enabled', False):
            grid_iters = stage1_config.get('grid_iterations', 3)
            if grid_iters < 1:
                warnings.append(f"WARNING: Stage 1 has {grid_iters} grid iterations (should be >= 1)")

        # The b2luigi workers, and the local branches running at the same time (see cli.py)
        workers = self['job_settings']['workers']
        if not isinstance(workers, int) or workers < 1:
            raise ValueError(f"ERROR: job_settings.workers is {workers!r}, expected a positive number.")

        local_parallel_tasks = self['job_settings']['local_parallel_tasks']
        if local_parallel_tasks != "auto" and (not isinstance(local_parallel_tasks, int) or local_parallel_tasks < 1):
            raise ValueError(f"ERROR: job_settings.local_parallel_tasks is {local_parallel_tasks!r}, expected a positive number or auto.")

        # A user without privileges can only raise the niceness.
        local_niceness = self['job_settings']['local_niceness']
        if not isinstance(local_niceness, int) or not 0 <= local_niceness <= 19:
            raise ValueError(f"ERROR: job_settings.local_niceness is {local_niceness!r}, expected a number from 0 to 19.")

        # Make sure the time limits are valid for each stage and analysis
        for stage_name, settings in stage_configs(self).items():
            if not settings['enabled']:
                continue

            time_limit = settings['resources']['time']
            try:
                total_seconds = self._parse_slurm_time(time_limit)
            except ValueError:
                warnings.append(f"WARNING: Stage {stage_name} has invalid time limit format: {time_limit} (expected HH:MM:SS)")
                continue

            if total_seconds is not None and total_seconds <= 0:
                warnings.append(f"WARNING: Stage {stage_name} has non-positive time limit: {time_limit}")

        # An MPI job requests mem times its ranks per node (POWHEGStage.slurm_settings).
        for stage_name in self.slurm_stages():
            resources = stage_config(self, stage_name)['resources']
            if resources['submission_type'] == 'mpi' and not isinstance(resources['mem'], int):
                raise ValueError(
                    f"ERROR: Stage {stage_name} has submission_type mpi and mem {resources['mem']!r}, expected "
                    f"a number of MB per seed, which is multiplied by the seeds per node."
                )

        return warnings

    def slurm_stages(self) -> List[str]:
        """The enabled stages and analyses that are submitted to Slurm."""
        return [
            stage_name for stage_name, settings in stage_configs(self).items()
            if settings['enabled'] and settings['resources']['batch_system'] == 'slurm'
        ]

    def stage_seed_count(self, stage_name: str) -> int:
        """
        The most seeds a stage runs (tasks.stage_seeds): stage 4's for the analyses, one per
        contribution for stage3_fullgrid, else its ntasks.
        """
        if stage_name in analysis_names(self):
            return self['stages']['stage4']['resources']['ntasks']
        elif stage_name == 'stage3_fullgrid' and isinstance(self['stages'][stage_name]['contributions'], int):
            return self['stages'][stage_name]['contributions']
        else:
            return self['stages'][stage_name]['resources']['ntasks']

    def validate_partitions(self, partitions: Dict[str, Dict[str, Any]]) -> List[str]:
        """
        Check every enabled Slurm stage against the partitions (slurm_partitions()): the partition
        has to exist, the time limit should fit, a job must not request more memory per node than a
        node of the partition has or the partition allows, and an mpi group should fit into one job.
        Only the process that starts the run calls this, so that batch jobs don't query Slurm.

        Returns:
            List of warning messages (empty if all valid)
        """
        warnings = []
        for stage_name in self.slurm_stages():
            resources = stage_config(self, stage_name)['resources']
            partition = resources['partition']
            if partition not in partitions:
                raise ValueError(
                    f"ERROR: Stage {stage_name} uses partition '{partition}', which sinfo does not "
                    f"report on this cluster. Available partitions: {', '.join(sorted(partitions))}"
                )

            partition_info = partitions[partition]
            try:
                stage_seconds = self._parse_slurm_time(resources['time'])
            except ValueError:
                stage_seconds = None  # validate_workflow_structure warns about the format
            partition_seconds = self._parse_slurm_time(partition_info['time_limit'])
            if stage_seconds is not None and partition_seconds is not None and stage_seconds > partition_seconds:
                warnings.append(
                    f"WARNING: Stage {stage_name} time limit {resources['time']} exceeds partition "
                    f"'{partition}' limit {partition_info['time_limit']}"
                )

            # The largest group of the stage. auto is at least a full node of seeds, unless the
            # stage has fewer (see auto_grouping_size).
            group_size = self.stage_seed_count(stage_name)
            if resources['max_grouping_size'] != 'auto':
                group_size = min(group_size, int(resources['max_grouping_size']))
            tasks_per_node = slurm_tasks_per_node(partition_info)

            # Memory per node: a single or array job runs one seed, an MPI job up to tasks_per_node
            # seeds per node, each with mem (POWHEGStage.slurm_settings).
            mem = slurm_memory_mb(resources['mem'])
            if mem is not None:
                if resources['submission_type'] == 'mpi':
                    seeds_per_node = min(group_size, tasks_per_node)
                    node_memory    = mem * seeds_per_node
                    request        = f"mem {resources['mem']} MB x {seeds_per_node} seeds = {node_memory} MB per node"
                else:
                    node_memory = mem
                    request     = f"mem {mem} MB"
                memory_limits = [partition_info['max_memory']]
                if partition_info['max_mem_per_node'] is not None:
                    memory_limits.append(partition_info['max_mem_per_node'])
                if node_memory > min(memory_limits):
                    raise ValueError(
                        f"ERROR: Stage {stage_name} requests {request}, but partition '{partition}' has nodes "
                        f"with at most {partition_info['max_memory']} MB"
                        + (f" and allows at most {partition_info['max_mem_per_node']} MB per node"
                           if partition_info['max_mem_per_node'] is not None else "")
                        + ", so the job never starts. Lower mem."
                    )
                elif node_memory > partition_info['min_memory']:
                    warnings.append(
                        f"WARNING: Stage {stage_name} requests {request}, more than the {partition_info['min_memory']} MB "
                        f"of the smallest nodes of partition '{partition}', so it runs only on the nodes with more "
                        f"memory: fewer nodes, a longer wait, and clusters may allow fewer of them per job "
                        f"(Viper: at most 64)."
                    )

            if resources['submission_type'] == 'array' and slurm_max_array_size() == 0:
                warnings.append(
                    f"WARNING: Stage {stage_name} is submitted as a job array, but this cluster does not allow job "
                    f"arrays (MaxArraySize 0), so sbatch refuses the job. Set submission_type to mpi or single, "
                    f"or batch_system to local."
                )
            elif resources['submission_type'] == 'mpi':
                max_mpi_size = partition_info['max_job_nodes'] * tasks_per_node
                if group_size > max_mpi_size:
                    warnings.append(
                        f"WARNING: Stage {stage_name} (mpi) groups up to {group_size} seeds (max_grouping_size), but a job "
                        f"on partition '{partition}' has at most {partition_info['max_job_nodes']} nodes x "
                        f"{tasks_per_node} seeds = {max_mpi_size} seeds, so sbatch refuses the job. Set "
                        f"max_grouping_size to auto or at most {max_mpi_size}."
                    )

        return warnings

    def validate_run_directory(self):
        """
        Validate that run directory has necessary files.
        """
        # Check for POWHEG executable
        if not self['powheg_executable'].exists():
            raise FileNotFoundError(f"ERROR: POWHEG executable not found: {self['powheg_executable']}")

        # Check for input template
        if not self['powheg_input_template'].exists():
            raise FileNotFoundError(f"ERROR: POWHEG input template not found: {self['powheg_input_template']}")

        # Check for seeds file template.
        # It None is given, the one taken within the powgatory package will be used.
        # This error is only raised if a user explicitly sets a seeds template that does not exist.
        if not self['powheg_seeds_template'].exists():
            raise FileNotFoundError(f"ERROR: pwgseeds.dat-save not found: {self['powheg_seeds_template']}")

        # Check for the executables of the enabled analyses
        for name, analysis in self['analyses'].items():
            if analysis['enabled'] and not Path(analysis['executable']).exists():
                raise FileNotFoundError(f"ERROR: Executable of the analysis {name} not found: {analysis['executable']}")

        # Every Slurm job sources the job environment script; better to stop here than in every job.
        job_env_script = self['job_settings']['job_env_script']
        if job_env_script and not (Path(self['cwd']) / job_env_script).exists():
            raise FileNotFoundError(f"ERROR: job_settings.job_env_script not found: {job_env_script}")

        skip_clusters = self['job_settings']['container_job_dir_skip_clusters']
        if not (isinstance(skip_clusters, list) and all(isinstance(name, str) for name in skip_clusters)):
            raise ValueError(f"ERROR: job_settings.container_job_dir_skip_clusters must be a list of cluster names, not {skip_clusters!r}")

        # Check the merge methods of the stages whose histogram files are merged
        for merged_stage in ["stage2", *analysis_names(self)]:
            merge_methods = stage_config(self, merged_stage)['merge_method']
            if any(merge_method not in METHOD_NAMES for merge_method in merge_methods):
                raise ValueError(f"ERROR: Stage {merged_stage} has merge_method {merge_methods}, expected one of {sorted(METHOD_NAMES)} or a list of them, or {NO_MERGE} for no merge.")

    # Dict-like interface delegation to self.config
    def __getitem__(self, key):
        """Enable bracket access: config["key"] → config.config["key"]"""
        return self.config[key]

    def __setitem__(self, key, value):
        """Enable bracket assignment: config["key"] = value"""
        self.config[key] = value

    def __delitem__(self, key):
        """Enable bracket deletion: del config["key"]"""
        del self.config[key]

    def __contains__(self, key):
        """Enable membership test: "key" in config"""
        return key in self.config

    def __iter__(self):
        """Enable iteration: for key in config"""
        return iter(self.config)

    def __len__(self):
        """Enable len(): len(config)"""
        return len(self.config)

    def keys(self):
        """Get all keys: config.keys()"""
        return self.config.keys()

    def values(self):
        """Get all values: config.values()"""
        return self.config.values()

    def items(self):
        """Get all items: config.items()"""
        return self.config.items()

    def get(self, key, default=None):
        """Safe access with default: config.get("key", default)"""
        return self.config.get(key, default)

