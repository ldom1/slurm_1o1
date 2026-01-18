#!/bin/bash
#SBATCH --job-name=simple
#SBATCH --output=logs/simple/simple.out
#SBATCH --error=logs/simple/simple.err
#SBATCH --time=00:01:00
#SBATCH --partition=local
#SBATCH --nodes=1
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=1
#SBATCH --mem=100m
#SBATCH --mail-type=END,FAIL
#SBATCH --array=1-10

srun uv run python -m slurm_1o1.simple_task --run_id ${SLURM_ARRAY_TASK_ID}