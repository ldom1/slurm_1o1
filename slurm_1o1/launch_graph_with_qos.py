import pickle
import subprocess
import uuid
from typing import Dict, List, Optional, Set

from pydantic import BaseModel

from slurm_1o1.task import Task


class SlurmConfig(BaseModel):
    job_name: str
    output_file: str
    error_file: str
    time: str = "00:05:00"  # request a duration, not a wall-clock timestamp
    partition: str
    nodes: int
    ntasks_per_node: int
    cpus_per_task: int
    mem: str
    mail_type: str = "END,FAIL"
    qos: str = "normal"


def write_sbatch_with_dependency(
    task_pickle_file: str, dependency_job_ids: Optional[List[str]] = None
):
    """Write a SLURM sbatch script that will unpickle and run the task with optional dependencies."""
    run_id = uuid.uuid1()
    sbatch_file = f"artifacts/sbatch_{run_id}.sh"

    # Config
    job_name = f"j{run_id}"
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

        # Add dependency if provided
        if dependency_job_ids:
            dependency_str = ":".join(dependency_job_ids)
            f.write(f"#SBATCH --dependency=afterok:{dependency_str}\n")

        f.write("\n")
        f.write(f"# Unpickle and run the task from {task_pickle_file}\n")
        f.write('uv run python -c "')
        f.write("import pickle; ")
        f.write(f"task = pickle.load(open('{task_pickle_file}', 'rb')); ")
        f.write("task.run(); ")
        f.write('"\n')
    return sbatch_file


def write_service_job_with_qos(dependency_job_id: Optional[str] = None):
    """Write a SLURM sbatch service job that can depend on another job."""
    run_id = uuid.uuid1()
    sbatch_file = f"artifacts/sbatch_service_{run_id}.sh"

    # Config
    job_name = f"j{run_id}"
    output_log = f"logs/slurm_1o1/{job_name}.out"
    error_log = f"logs/slurm_1o1/{job_name}.err"
    partition = "service"
    qos = "technical"

    slurm_config = SlurmConfig(
        job_name=job_name,
        output_file=output_log,
        error_file=error_log,
        partition=partition,
        qos=qos,
        nodes=1,
        ntasks_per_node=1,
        cpus_per_task=1,
        mem="100m",
    )

    with open(sbatch_file, "w") as f:
        f.write("#!/bin/bash\n")
        f.write(f"#SBATCH --job-name={slurm_config.job_name}\n")
        f.write(f"#SBATCH --output={slurm_config.output_file}\n")
        f.write(f"#SBATCH --error={slurm_config.error_file}\n")
        f.write(f"#SBATCH --time={slurm_config.time}\n")
        f.write(f"#SBATCH --partition={slurm_config.partition}\n")
        f.write(f"#SBATCH --qos={slurm_config.qos}\n")
        if dependency_job_id:
            f.write(f"#SBATCH --dependency=afterok:{dependency_job_id}\n")
        f.write("\n")
        f.write("# Stream logs to stdout\n")
        f.write("echo 'Sending logs to RabbitMQ cluster...'\n")
        f.write("sleep 10\n")
        f.write("echo 'Log sent successfully.'\n")
    return sbatch_file


def run_with_dependency(
    task: Task, dependency_job_ids: Optional[List[str]] = None
) -> str:
    """Pickle the task and launch it using SLURM with optional dependencies."""
    # Pickle the task
    filename = f"artifacts/task_{uuid.uuid1()}.pkl"
    with open(filename, "wb") as f:
        pickle.dump(task, f)

    # Write the sbatch script with dependency
    sbatch_file = write_sbatch_with_dependency(
        task_pickle_file=filename, dependency_job_ids=dependency_job_ids
    )

    # Submit the job to SLURM
    result = subprocess.run(["sbatch", sbatch_file], capture_output=True, text=True)

    if result.returncode == 0:
        job_id = result.stdout.strip().split()[-1]
        print(f"Job submitted successfully with ID: {job_id}")
        if dependency_job_ids:
            deps_str = ", ".join(dependency_job_ids)
            print(f"  (depends on jobs: {deps_str})")
        return job_id
    else:
        print(f"Error submitting job: {result.stderr}")
        raise RuntimeError(f"Failed to submit SLURM job: {result.stderr}")


def run_service_job(dependency_job_id: Optional[str] = None) -> str:
    """Run a service job to stream logs to stdout (after dependency completion)."""
    sbatch_file = write_service_job_with_qos(dependency_job_id=dependency_job_id)
    result = subprocess.run(["sbatch", sbatch_file], capture_output=True, text=True)
    if result.returncode == 0:
        job_id = result.stdout.strip().split()[-1]
        print(f"Service job submitted successfully with ID: {job_id}")
        return job_id
    else:
        print(f"Error submitting job: {result.stderr}")
        raise RuntimeError(f"Failed to submit SLURM job: {result.stderr}")


class Graph:
    """Workflow graph for managing task dependencies and execution order."""

    def __init__(self):
        self.tasks: Dict[Task, Task] = {}
        self.dependencies: Dict[
            Task, Set[Task]
        ] = {}  # task_id -> set of dependency task_ids
        self.job_ids: Dict[Task, str] = {}  # task -> SLURM job_id
        self.service_job_ids: Dict[Task, str] = {}  # task -> service job_id

    def add_task(self, task: Task) -> "Graph":
        """Add a task to the graph. Returns self for method chaining."""
        self.tasks[task] = task
        if task not in self.dependencies:
            self.dependencies[task] = set[Task]()
        return self

    def set_dependencies(self, task: Task, dependencies: List[Task]) -> "Graph":
        """Set dependencies for a task. Returns self for method chaining."""
        if task not in self.tasks:
            raise ValueError(
                f"Task {task.id} not found in graph. Add it first with add_task()."
            )
        for dep in dependencies:
            if dep not in self.tasks:
                raise ValueError(
                    f"Dependency task {dep.id} not found in graph. Add it first."
                )
        self.dependencies[task] = set[Task](dependencies)
        return self

    def add_dependency(self, task: Task, dependency: Task) -> "Graph":
        """Add a single dependency. Returns self for method chaining."""
        if task not in self.tasks:
            raise ValueError(
                f"Task {task} not found in graph. Add it first with add_task()."
            )
        if dependency not in self.tasks:
            raise ValueError(
                f"Dependency task {dependency} not found in graph. Add it first."
            )
        self.dependencies[task].add(dependency)
        return self

    def _topological_sort(self) -> List[Task]:
        """Return tasks in topological order (dependencies before dependents)."""
        # Build in-degree map using Task objects as keys
        in_degree = {task: 0 for task in self.tasks.keys()}
        for task, deps in self.dependencies.items():
            in_degree[task] = len(deps)

        # Kahn's algorithm
        queue = [task for task, degree in in_degree.items() if degree == 0]
        result = []

        while queue:
            current_task = queue.pop(0)
            result.append(current_task)

            # Find tasks that depend on this one
            for dependent_task, deps in self.dependencies.items():
                if current_task in deps:
                    in_degree[dependent_task] -= 1
                    if in_degree[dependent_task] == 0:
                        queue.append(dependent_task)

        if len(result) != len(self.tasks):
            raise ValueError("Circular dependency detected in graph!")

        return result

    def print_graph(self):
        """Print the graph in a readable format."""
        print("Dependency graph:")
        for task, deps in self.dependencies.items():
            dep_ids = [d.id for d in deps] if deps else []
            print(f"Task {task.id} depends on: {dep_ids}")
        print("=" * 60)

    def run(self) -> Dict[Task, str]:
        """
        Execute the workflow by submitting jobs in topological order.
        Returns a dictionary mapping Task to job_id.
        """
        print("Submitting tasks in dependency order...\n")

        # Get execution order
        execution_order = self._topological_sort()
        self.print_graph()

        # Submit jobs in order
        for task in execution_order:
            deps = self.dependencies.get(task, set[Task]())

            # Get job IDs of dependencies
            dependency_job_ids = [self.job_ids[dep] for dep in deps] if deps else None

            print(f"Submitting Task {task.id}...")
            job_id = run_with_dependency(task, dependency_job_ids=dependency_job_ids)
            self.job_ids[task] = job_id
            service_job_id = run_service_job(dependency_job_id=job_id)
            self.service_job_ids[task] = service_job_id

        print("\n" + "=" * 60)
        print("All tasks submitted successfully!")
        print("=" * 60)
        for task in execution_order:
            job_id = self.job_ids[task]
            service_job_id = self.service_job_ids.get(task, "N/A")
            print(
                f"Task {task.id} (job {job_id}) -> service job {service_job_id}: {task.description}"
            )

        return self.job_ids.copy()


if __name__ == "__main__":
    graph = Graph()

    # Define tasks
    task1 = Task(
        id=1, description="Task 1 (runs in parallel with Task 2)", status="pending"
    )
    task2 = Task(
        id=2, description="Task 2 (runs in parallel with Task 1)", status="pending"
    )
    task3 = Task(id=3, description="Task 3 (depends on Task 2)", status="pending")
    task4 = Task(
        id=4, description="Task 4 (depends on Task 3 and Task 1)", status="pending"
    )
    task5 = Task(id=5, description="Task 5 (depends on Task 3)", status="pending")
    task6 = Task(
        id=6, description="Task 6 (depends on Task 5 and Task 4)", status="pending"
    )

    # Build graph: add tasks and set dependencies
    graph.add_task(task1)
    graph.add_task(task2)
    graph.add_task(task3)
    graph.add_task(task4)
    graph.add_task(task5)
    graph.add_task(task6)

    graph.set_dependencies(task3, [task2])  # Task 3 depends on Task 2
    graph.set_dependencies(task4, [task3, task1])  # Task 4 depends on Task 3 and Task 1
    graph.set_dependencies(task5, [task3])  # Task 5 depends on Task 3
    graph.set_dependencies(task6, [task5, task4])  # Task 6 depends on Task 5 and Task 4

    # Execute the workflow
    job_ids = graph.run()
