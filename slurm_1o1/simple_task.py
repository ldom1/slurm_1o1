import argparse
import random
import time


def fibonacci(n: int) -> int:
    if n <= 0:
        return 0
    elif n == 1:
        return 1
    else:
        return fibonacci(n - 1) + fibonacci(n - 2)


def main(run_id: str):
    start_time = time.time()
    random_number = random.randint(30, 40)
    fibonacci_number = fibonacci(random_number)
    duration = round(time.time() - start_time, 2)
    with open(f"results/simple/simple_task_{run_id}.out", "w") as f:
        f.write(f"Random number: {random_number}\n")
        f.write(f"Fibonacci number: {fibonacci_number}\n")
        f.write(f"Duration: {duration}s\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_id", type=str, required=True)
    args = parser.parse_args()
    main(run_id=args.run_id)
