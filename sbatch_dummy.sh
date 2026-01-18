#!/bin/bash
#SBATCH --job-name=dummy
#SBATCH --output=logs/dummy/dummy.out
#SBATCH --error=logs/dummy/dummy.err
#SBATCH --time=00:01:00
#SBATCH --partition=local
#SBATCH --nodes=1
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=1
#SBATCH --mem=100m
#SBATCH --mail-type=END,FAIL

echo "Dummy job started"
sleep 30
echo "Dummy job completed" > results/dummy/dummy.out