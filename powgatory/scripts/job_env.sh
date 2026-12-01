#!/bin/bash
# The default job_env_script: the environment of POWgatory's Slurm jobs, sourced in every job's
# executable_wrapper.sh. Jobs are submitted with --export=NIL and start with only the SLURM_*
# variables; POWgatory passes the PATH, HOME and USER of the shell it runs in as arguments, and
# this script exports them. PATH is what the jobs need, e.g. for apptainer from a module.
# A job_env_script of your own gets the same three arguments.
export PATH="$1" HOME="$2" USER="$3"
