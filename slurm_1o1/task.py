import time
from enum import Enum

from pydantic import BaseModel


class TaskStatus(Enum):
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class TaskResult(BaseModel):
    task_id: int
    task_description: str
    exit_code: int
    message: str
    duration: float


class Task:
    def __init__(self, id, description, status):
        self.id = id
        self.description = description
        self.status = status

    def run(self):
        start_time = time.time()
        print(f"Running task {self.id} (status: {TaskStatus.RUNNING})")
        time.sleep(5)
        end_time = time.time()
        duration = end_time - start_time

        result = TaskResult(
            task_id=self.id,
            task_description=self.description,
            exit_code=0,
            message="Successfully completed task.",
            duration=duration,
        )

        with open(f"results/slurm_1o1/task_{self.id}.out", "w") as f:
            f.write(result.model_dump_json())

        return result
