import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
PROCESSES = []
LOGS = []


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def start(jar, log, environment=None):
    stream = log.open("w")
    LOGS.append((log, stream))
    process = subprocess.Popen(
        ["java", "-jar", str(ROOT / jar)],
        cwd=ROOT,
        env={**os.environ, **(environment or {})},
        stdout=stream,
        stderr=subprocess.STDOUT,
    )
    PROCESSES.append(process)
    return process


def wait_for(predicate, description, timeout=25):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        if any(process.poll() is not None for process in PROCESSES):
            raise AssertionError("A process exited while waiting for " + description)
        time.sleep(0.1)
    raise AssertionError("Timed out waiting for " + description)


def stop(process):
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)
    PROCESSES.remove(process)


def verify(directory):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 50051))
    scheduler_log = directory / "scheduler.log"
    worker_logs = [directory / f"worker-{index}.log" for index in range(1, 4)]
    ports = []
    while len(ports) < 4:
        port = free_port()
        if port != 50051 and port not in ports:
            ports.append(port)
    workers = []
    for index in range(3):
        workers.append(start("worker/target/worker-1.0-SNAPSHOT.jar", worker_logs[index], {
            "WORKER_ID": f"worker-{index + 1}", "WORKER_HOST": "127.0.0.1",
            "WORKER_PORT": str(ports[index]), "SCHEDULER_HOST": "127.0.0.1",
            "SCHEDULER_PORT": "50051", "WORKER_REGISTRATION_TIMEOUT_MS": "500",
            "WORKER_REGISTRATION_RETRY_MS": "100",
        }))
    wait_for(lambda: all("Registration retry:" in log.read_text() for log in worker_logs),
             "all workers retrying before scheduler startup")
    start("scheduler-node/target/scheduler-node-1.0-SNAPSHOT.jar", scheduler_log, {
        "NODE_ID": "registration-test", "PORT": "50051",
        "PEER_LIST": f"unused-peer@127.0.0.1:{free_port()}",
    })
    wait_for(lambda: all("Registered with scheduler" in log.read_text() for log in worker_logs),
             "three workers registered")
    lines = [line for line in scheduler_log.read_text().splitlines() if "Registered workers:" in line]
    complete_snapshot = next((line for line in lines if line.count("WorkerRecord[") == 3), None)
    assert complete_snapshot is not None, lines
    for index in range(3):
        assert f"workerId=worker-{index + 1}, host=127.0.0.1, port={ports[index]}, status=HEALTHY" in complete_snapshot
    print("PASS: three worker processes retry before scheduler startup and register correct addresses/status")
    stop(workers[1])
    replacement_log = directory / "replacement.log"
    start("worker/target/worker-1.0-SNAPSHOT.jar", replacement_log, {
        "WORKER_ID": "worker-2", "WORKER_HOST": "127.0.0.1", "WORKER_PORT": str(ports[3]),
        "SCHEDULER_HOST": "127.0.0.1", "SCHEDULER_PORT": "50051",
    })
    wait_for(lambda: "Registered with scheduler" in replacement_log.read_text(), "replacement registration")
    lines = [line for line in scheduler_log.read_text().splitlines() if "Registered workers:" in line]
    assert lines[-1].count("WorkerRecord[") == 3, lines[-1]
    assert f"workerId=worker-2, host=127.0.0.1, port={ports[3]}, status=HEALTHY" in lines[-1]
    assert f"port={ports[1]}," not in lines[-1]
    print("PASS: restarted worker updates its address without duplicating the registry entry")


def main():
    with tempfile.TemporaryDirectory(prefix="bieu01-") as temporary:
        try:
            verify(Path(temporary))
        except Exception:
            for log, stream in LOGS:
                stream.flush()
                print(f"--- {log.name} ---\n{log.read_text()}")
            raise
        finally:
            for process in list(PROCESSES):
                stop(process)
            for _, stream in LOGS:
                stream.close()


if __name__ == "__main__":
    main()
