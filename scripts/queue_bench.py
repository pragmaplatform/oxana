"""Run and compare release benchmarks. See BENCHMARKS.md for setup."""

import argparse
import hashlib
import json
import statistics
import subprocess
import sys
from pathlib import Path

SWEEP = (1, 2, 5, 10, 20, 50, 100)
CASES = [
    ("single",),
    ("batch",),
    *(("work", str(c)) for c in SWEEP),
    ("target_100k",),
    ("batch_worker",),
    ("end_to_end",),
    ("latency",),
    ("idle",),
]
REPEATS = 3


def run(enqueue_cpu, high_throughput):
    subprocess.run(
        ["cargo", "build", "--release", "--locked", "-p", "oxana", "--example", "queue_bench"],
        check=True,
    )
    metadata = subprocess.check_output(["cargo", "metadata", "--no-deps", "--format-version=1"])
    binary = Path(json.loads(metadata)["target_directory"]) / "release/examples/queue_bench"
    binary_hash = hashlib.sha256(binary.read_bytes()).hexdigest()
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    samples = {}
    for trial in range(REPEATS):
        for case in CASES:
            name = "/".join(case)
            print(f"{trial + 1}/{REPEATS} {name}", file=sys.stderr)
            command = [binary, *case]
            if high_throughput:
                command.append("--high-throughput")
            if enqueue_cpu is not None and case[0] in ("single", "batch"):
                command = ["taskset", "-c", str(enqueue_cpu), *command]
            row = json.loads(subprocess.check_output(command, timeout=120))
            for metric, value in row.items():
                samples.setdefault(f"{name}/{metric}", []).append(value)
    if binary_hash != hashlib.sha256(binary.read_bytes()).hexdigest():
        raise SystemExit("Benchmark executable changed during the run")
    return {
        "suite": 4,
        "profile": "high_throughput" if high_throughput else "default",
        "enqueue_cpu": enqueue_cpu,
        "revision": revision,
        "binary_sha256": binary_hash,
        "rustc": subprocess.check_output(["rustc", "-V"], text=True).strip(),
        "samples": samples,
    }


def describe(xs):
    return f"{statistics.median(xs):,.3f} [{min(xs):,.3f}, {max(xs):,.3f}]"


def compare(before, after):
    a, b = before["samples"], after["samples"]
    if before.get("enqueue_cpu") != after.get("enqueue_cpu"):
        raise SystemExit("Enqueue CPU settings differ")
    if before["suite"] != after["suite"] or a.keys() != b.keys():
        raise SystemExit("Benchmark cases differ")
    if (
        before.get("profile") != after.get("profile")
        and before["binary_sha256"] != after["binary_sha256"]
    ):
        raise SystemExit("Both the profile and binary changed. Compare one change at a time.")
    if "profile" in before and "profile" in after:
        print(f"before = {before['profile']}, after = {after['profile']}")
    print(f"{'case':<19} {'before [min, max]':>39} {'after [min, max]':>39}  change")
    for key, xs in a.items():
        ys = b[key]
        delta = statistics.median(ys) / statistics.median(xs) - 1
        print(f"{key:<19} {describe(xs):>39} {describe(ys):>39} {delta:+7.1%}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    benchmark = commands.add_parser("run")
    benchmark.add_argument(
        "--enqueue-cpu", type=int, help="pin producer-only cases to one logical CPU via taskset"
    )
    benchmark.add_argument(
        "--high-throughput", action="store_true", help="use RuntimeBuilder.high_throughput()"
    )
    comparison = commands.add_parser("compare")
    comparison.add_argument("before", type=Path)
    comparison.add_argument("after", type=Path)
    args = parser.parse_args()
    if args.command == "run":
        print(json.dumps(run(args.enqueue_cpu, args.high_throughput), indent=2))
    else:
        compare(json.loads(args.before.read_text()), json.loads(args.after.read_text()))
