"""Black-box tests for Celeris. Run with python3 tests/test_cluster.py on Linux.

Use a trusted, isolated host as an ordinary user. Celeris listens on network
interfaces and uses fixed /tmp/osn_job_<id> paths. Run one suite at a time.
"""

import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]


def available_port(kind):
    with socket.socket(socket.AF_INET, kind) as sock:
        sock.bind(("", 0))
        return str(sock.getsockname()[1])


class ClusterCase(unittest.TestCase):
    policy = "FIFO"

    @classmethod
    def setUpClass(cls):
        if os.geteuid() == 0:
            raise RuntimeError("Run these tests as a regular user.")
        build = tempfile.TemporaryDirectory(prefix="celeris-build-", dir="/tmp")
        cls.addClassCleanup(build.cleanup)
        cls.bin = Path(build.name)
        subprocess.run(
            ["make", "-s", "-j2", f"BUILD_DIR={cls.bin}"],
            cwd=ROOT, check=True, timeout=90,
        )
        subprocess.run(
            ["cc", "-std=c11", "-Wall", "-Wextra", "tests/checkpoint_job.c",
             "-o", str(cls.bin / "checkpoint_job")],
            cwd=ROOT, check=True, timeout=30,
        )

    def setUp(self):
        for job in (1, 2, 3):
            if os.path.lexists(f"/tmp/osn_job_{job}"):
                self.fail(f"/tmp/osn_job_{job} already exists. Use an idle test host.")
        tmp = tempfile.TemporaryDirectory(prefix="celeris-test-", dir="/tmp")
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)
        self.services = {}
        self.addCleanup(self.shutdown)
        self.port = available_port(socket.SOCK_STREAM)
        self.discovery = available_port(socket.SOCK_DGRAM)
        self.start("scheduler", "scheduler", self.port, self.policy)
        self.wait_for("scheduler", r"Listening for incoming connections")
        self.add_worker(1)
        self.start("client", "client", "127.0.0.1", self.port, "-user", "demo")
        self.wait_for("client", r"client> ")
        self.wait_for("scheduler", "Client 'demo' connected")

    def start(self, name, binary, *args):
        env = {"PATH": "/usr/bin:/bin", "HOME": str(self.work), "LANG": "C",
               "OSN_CACHE_DIR": str(self.work / (name + "-cache"))}
        with (self.work / name).open("wb") as output:
            self.services[name] = subprocess.Popen(
                [self.bin / binary, *args, "-discovery-port", self.discovery],
                cwd=self.work, env=env, stdin=subprocess.PIPE, stdout=output,
                stderr=subprocess.STDOUT, start_new_session=True,
            )

    def add_worker(self, number):
        self.start(f"worker{number}", "worker", "127.0.0.1", self.port,
                   "-cores", "1", "-ram", "256")
        self.wait_for("scheduler", rf"Worker {number} connected .*ALIVE")
        self.wait_for(f"worker{number}", "Registered successfully")

    def shutdown(self):
        # Closing the scheduler first lets the worker reap active jobs.
        scheduler = self.services.get("scheduler")
        if scheduler and scheduler.poll() is None:
            scheduler.terminate()
            try:
                scheduler.wait(timeout=2)
            except subprocess.TimeoutExpired:
                scheduler.kill()
        for name, process in self.services.items():
            if name.startswith("worker") and process.poll() is None:
                process.send_signal(signal.SIGINT)
            elif process.poll() is None:
                process.terminate()
        for process in self.services.values():
            process.stdin.close()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    def log(self, name):
        return (self.work / name).read_text(errors="replace")

    def wait_for(self, name, pattern, offset=0, timeout=12):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            exited = [key for key, p in self.services.items() if p.poll() is not None]
            if exited:
                break
            text = self.log(name)[offset:]
            if re.search(pattern, text):
                return text
            time.sleep(0.05)
        logs = "\n".join(f"--- {k} ---\n{self.log(k)[-1400:]}" for k in self.services)
        self.fail(f"Expected {pattern!r} in {name}. Exited: {exited}\n{logs}")

    def command(self, text):
        offset = len(self.log("client"))
        stream = self.services["client"].stdin
        stream.write((text + "\n").encode())
        stream.flush()
        return self.wait_for("client", "client> ", offset)

    def submit(self, program, seconds=10, priority=1):
        reply = self.command(f"submit {program} -cores 1 -ram 64 -time {seconds} -prio {priority}")
        match = re.search(r"Job ID assigned: (\d+)", reply)
        self.assertIsNotNone(match, reply)
        return int(match.group(1))

    def finished(self, job, state="COMPLETED"):
        self.wait_for("scheduler", rf"Job {job} RUNNING -> (COMPLETED|FAILED|CANCELLED)\b")
        status = self.command(f"status {job}")
        self.assertIn(f"[Job {job}] Status: {state}\n", status)
        return status

    def check_dispatch_order(self):
        # Occupy the only core until both requests are queued.
        held = self.submit(self.bin / "checkpoint_job", seconds=30)
        self.wait_for("scheduler", rf"Job {held} checkpoint #1 saved")
        older = self.submit("true", priority=3)
        urgent = self.submit("true", priority=1)
        for job in (older, urgent):
            self.assertIn("Status: QUEUED", self.command(f"status {job}"))
        self.command(f"cancel {held}")
        self.finished(held, "CANCELLED")
        self.finished(older)
        self.finished(urgent)
        order = re.findall(r"Job (\d+) QUEUED -> RUNNING", self.log("scheduler"))
        return [int(job) for job in order if int(job) != held], older, urgent


class PriorityTests(ClusterCase):
    policy = "PRIORITY"

    def test_priority_dispatch(self):
        order, older, urgent = self.check_dispatch_order()
        self.assertEqual(order, [urgent, older])


class ClusterTests(ClusterCase):
    def test_fifo_dispatch(self):
        order, older, urgent = self.check_dispatch_order()
        self.assertEqual(order, [older, urgent])

    def test_submit_and_read_output(self):
        self.assertRegex(self.command("nodes"), r"\b1\s+ALIVE\b")
        job = self.submit("uname")
        self.finished(job)
        self.assertIn("Linux", self.command(f"logs {job}"))

    def test_invalid_priority(self):
        reply = self.command("submit uname -cores 1 -ram 64 -time 10 -prio 4")
        self.assertIn("Usage: submit", reply)
        self.assertNotIn("SUBMITTED", self.log("scheduler"))

    def test_failure_and_recovery(self):
        failed = self.submit("false")
        self.assertIn("Exited with code 1", self.finished(failed, "FAILED"))
        self.finished(self.submit("true"))

    def test_executable_cache(self):
        first = self.submit("/usr/bin/uname")
        self.finished(first)
        self.assertIn(f"Job {first}: sent /usr/bin/uname", self.log("scheduler"))
        second = self.submit("/usr/bin/uname")
        self.finished(second)
        self.assertIn(f"Job {second} cache hit", self.log("worker1"))
        self.assertIn(f"Job {second}: /usr/bin/uname already cached", self.log("scheduler"))
        self.assertIn("Linux", self.command(f"logs {second}"))

    def test_wall_clock_limit(self):
        job = self.submit(self.bin / "checkpoint_job", seconds=1)
        self.assertIn("Wall-clock timeout exceeded", self.finished(job, "FAILED"))

    def test_checkpoint_migration(self):
        # Start the job first so placement on worker 1 is deterministic.
        job = self.submit(self.bin / "checkpoint_job", seconds=30)
        self.wait_for("scheduler", rf"Job {job} checkpoint #1 saved .*Worker 1")
        self.add_worker(2)
        self.assertIn("Checkpoint #1", self.command(f"ckpt-status {job}"))
        self.assertIn(f"MIGRATING {job}", self.command(f"migrate {job}"))
        status = self.finished(job)
        self.assertIn("Assigned to: Worker 2", status)
        self.assertIn(f"Received checkpoint for job {job}", self.log("worker2"))
        self.assertIn("resumed at 37", self.command(f"logs {job}"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
