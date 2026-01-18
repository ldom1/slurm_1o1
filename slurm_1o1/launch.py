import datetime
import pickle
import subprocess
import uuid

from pydantic import BaseModel

from slurm_1o1.task import Task


class SlurmConfig(BaseModel):
    job_name: str
    output_file: str
    error_file: str
    time: str = datetime.datetime.now().strftime("%H:%M:%S")
    partition: str
    nodes: int
    ntasks_per_node: int
    cpus_per_task: int
    mem: str
    mail_type: str = "END,FAIL"


def write_sbatch(task_pickle_file: str):
    """Write a SLURM sbatch script that will unpickle and run the task."""
    run_id = uuid.uuid1()
    sbatch_file = f"artifacts/sbatch_{run_id}.sh"

    # Config
    job_name = f"slurm-1o1-{run_id}"
    output_log = f"logs/slurm_1o1/{job_name}.out"
    error_log = f"logs/slurm_1o1/{job_name}.err"
    partition = "local"

    slurm_config = SlurmConfig(
        job_name=job_name,
        output_file=output_log,
        error_file=error_log,
        partition=partition,
        nodes=1,
        ntasks_per_node=1,
        cpus_per_task=1,
        mem="100m",
    )

    # Write the sbatch script
    with open(sbatch_file, "w") as f:
        f.write("#!/bin/bash\n")
        f.write(f"#SBATCH --job-name={slurm_config.job_name}\n")
        f.write(f"#SBATCH --output={slurm_config.output_file}\n")
        f.write(f"#SBATCH --error={slurm_config.error_file}\n")
        f.write(f"#SBATCH --time={slurm_config.time}\n")
        f.write(f"#SBATCH --partition={slurm_config.partition}\n")
        f.write(f"#SBATCH --nodes={slurm_config.nodes}\n")
        f.write(f"#SBATCH --ntasks-per-node={slurm_config.ntasks_per_node}\n")
        f.write(f"#SBATCH --cpus-per-task={slurm_config.cpus_per_task}\n")
        f.write(f"#SBATCH --mem={slurm_config.mem}\n")
        f.write(f"#SBATCH --mail-type={slurm_config.mail_type}\n")
        f.write("\n")
        f.write(f"# Unpickle and run the task from {task_pickle_file}\n")
        f.write('uv run python -c "')
        f.write("import pickle; ")
        f.write(f"task = pickle.load(open('{task_pickle_file}', 'rb')); ")
        f.write("task.run(); ")
        f.write('"\n')
    return sbatch_file


def run(task: Task):
    """Pickle the task and launch it using SLURM."""
    # Pickle the task
    filename = f"artifacts/task_{uuid.uuid1()}.pkl"
    with open(filename, "wb") as f:
        pickle.dump(task, f)

    # Write the sbatch script
    sbatch_file = write_sbatch(task_pickle_file=filename)

    # Submit the job to SLURM
    result = subprocess.run(["sbatch", sbatch_file], capture_output=True, text=True)

    if result.returncode == 0:
        job_id = result.stdout.strip().split()[-1]
        print(f"Job submitted successfully with ID: {job_id}")
        return job_id
    else:
        print(f"Error submitting job: {result.stderr}")
        raise RuntimeError(f"Failed to submit SLURM job: {result.stderr}")


if __name__ == "__main__":
    task = Task(id=1, description="Task Slurm 1o1", status="running")
    run(task)
