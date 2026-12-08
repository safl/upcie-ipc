#!/usr/bin/env python3
# SPDX-License-Identifier: BSD-3-Clause
"""
Run upcie-conform and upcie-ipc-perf, the programs upcie-ipc installs as 'upcie conform' and
'upcie ipc-perf'

Usage: test_tools.py <upcie-conform> <upcie-ipc-perf>
"""
import os
import resource
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time


def run(prog, args, env, timeout=None):
    try:
        return subprocess.run(
            [prog] + args, env=env, capture_output=True, text=True, check=False, timeout=timeout
        )
    except subprocess.TimeoutExpired as exc:
        return subprocess.CompletedProcess(exc.cmd, -1, str(exc.stdout), str(exc.stderr))


def check(what, cond, proc=None):
    if cond:
        print(f"PASS: {what}")
        return 0
    print(f"FAIL: {what}")
    if proc is not None:
        print(f"  exit {proc.returncode}\n  stdout: {proc.stdout!r}\n  stderr: {proc.stderr!r}")
    return 1


def perf_ipc_rows(stdout):
    """The rows of the ipc section of 'upcie ipc-perf', each a dict of its fields"""
    rows = []
    for line in stdout.split("\n  ipc:\n    rows:\n", 1)[-1].splitlines():
        if not line.startswith("      - {"):
            break
        fields = line.strip()[3:-1].split(", ")
        rows.append(dict(field.split(": ", 1) for field in fields))
    return rows


def perf_ipc_ok(rows, maps_max):
    """Whether every row of the ipc section timed its requests, in both modes and every setup"""
    setups = {(r["mode"], r["threads"], r["connection"], r["held"]) for r in rows}
    want = set()
    for mode in ["local", "socket"]:
        for threads in ["1", "4", "16"]:
            for held in [0, maps_max // 2, maps_max - 1]:
                want.add((mode, threads, "own", str(held)))
        want.add((mode, "4", "shared", "0"))
    timed = all(
        "error" not in r
        and len([k for k in r if k.endswith("_ns")]) in (2, 4)
        and all(int(v) > 0 for k, v in r.items() if k.endswith("_ns"))
        for r in rows
    )
    return timed and setups == want and len(rows) == 5 * len(want)


def perf_ipc_without_threads(perf, env, tmpdir):
    """
    Run 'upcie ipc-perf' where pthread_create() fails, as glibc sizes a thread's
    stack by RLIMIT_STACK and 128 TiB exceeds the address space; returns the process and what
    it left in 'tmpdir', an empty directory
    """

    def limit():
        hard = resource.getrlimit(resource.RLIMIT_STACK)[1]
        resource.setrlimit(resource.RLIMIT_STACK, (1 << 47, hard))

    with subprocess.Popen(
        [perf, "--reps", "1"],
        env=dict(env, TMPDIR=tmpdir),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
        preexec_fn=limit,
    ) as proc_:
        try:
            _, stderr = proc_.communicate(timeout=60)
        except subprocess.TimeoutExpired:
            stderr = ""
        # A server left running holds stderr open; it is in the session's process group
        try:
            os.killpg(proc_.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc_.wait()
    left = os.listdir(tmpdir)
    for name in left:
        shutil.rmtree(os.path.join(tmpdir, name), ignore_errors=True)

    return subprocess.CompletedProcess(proc_.args, proc_.returncode, "", stderr), left


def group_runs(pgid):
    """
    Whether a process of the process group 'pgid' runs; a zombie does not, as a container's
    first process may never reap the orphans it inherits
    """
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        # A process name may hold any byte
        try:
            with open(f"/proc/{pid}/stat", "rb") as stat:
                line = stat.read()
        except OSError:
            continue
        state, _, pgrp = line[line.rindex(b")") + 2 :].split()[:3]
        if int(pgrp) == pgid and state != b"Z":
            return True
    return False


def perf_ipc_signalled(perf, env, tmpdir, sig, ignored=None):
    """
    Send 'sig' to 'upcie ipc-perf' once its server listens, after the signal
    'ignored', which the tool starts with ignored; returns the process, whether a process of its
    session outlived it, what it left in 'tmpdir', an empty directory, and whether it ran on
    after 'ignored'
    """

    def ignore():
        if ignored is not None:
            signal.signal(ignored, signal.SIG_IGN)

    with subprocess.Popen(
        [perf, "--reps", "1000"],
        env=dict(env, TMPDIR=tmpdir),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
        preexec_fn=ignore,
    ) as proc_:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and not any(
            os.path.exists(os.path.join(tmpdir, name, "server.sock")) for name in os.listdir(tmpdir)
        ):
            time.sleep(0.01)
        ran_on = True
        if ignored is not None:
            proc_.send_signal(ignored)
            time.sleep(0.5)
            ran_on = proc_.poll() is None
        proc_.send_signal(sig)
        try:
            _, stderr = proc_.communicate(timeout=30)
        except subprocess.TimeoutExpired:
            stderr = ""
        outlived = True
        deadline = time.monotonic() + 5
        while outlived and time.monotonic() < deadline:
            outlived = group_runs(proc_.pid)
            time.sleep(0.01)
        try:
            os.killpg(proc_.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc_.wait()
    left = os.listdir(tmpdir)
    for name in left:
        shutil.rmtree(os.path.join(tmpdir, name), ignore_errors=True)

    proc = subprocess.CompletedProcess(proc_.args, proc_.returncode, "", stderr)
    return proc, outlived, left, ran_on


def closing_server(path):
    """A SOCK_SEQPACKET server that closes every connection unanswered"""
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    sock.bind(path)
    sock.listen(16)

    def serve():
        while True:
            try:
                conn, _ = sock.accept()
            except OSError:
                return
            conn.close()

    threading.Thread(target=serve, daemon=True).start()
    return sock


def main():
    conform_bin, perf = sys.argv[1], sys.argv[2]
    fails = 0
    env = dict(os.environ)

    with tempfile.TemporaryDirectory() as tmp:
        for args, what in [
            ([], "'upcie conform' needs a socket"),
            (["a", "b"], "'upcie conform' takes one socket"),
            (["a", "--timeout-ms", "0"], "'upcie conform' refuses --timeout-ms 0"),
            (
                ["a", "--timeout-ms", "4294967297"],
                "'upcie conform' refuses a --timeout-ms above an int",
            ),
        ]:
            proc = run(conform_bin, args, env)
            fails += check(f"{what}, with exit status 2", proc.returncode == 2, proc)

        proc = run(conform_bin, ["a", "--check", "nosuch"], env)
        fails += check(
            "'upcie conform --check' of an unknown check is a usage error",
            proc.returncode == 2 and "no check named 'nosuch'" in proc.stderr,
            proc,
        )

        proc = run(conform_bin, ["--list-checks"], env)
        names = proc.stdout.split()
        fails += check(
            "'upcie conform --list-checks' prints the checks in the order they run",
            proc.returncode == 0
            and names[:2] == ["version", "version_as_observer"]
            and names[-1] == "posted_before_version"
            and len(names) == len(set(names)),
            proc,
        )

        proc = run(conform_bin, ["a", "--timeout-ms"], env)
        fails += check(
            "'upcie conform' says that an option without a value needs one",
            proc.returncode == 2 and "--timeout-ms needs a value" in proc.stderr,
            proc,
        )

        proc = run(conform_bin, [os.path.join(tmp, "nosuch.sock")], env)
        fails += check(
            "'upcie conform' bails out with the reason when it cannot connect",
            proc.returncode == 1
            and proc.stdout.startswith("Bail out! cannot connect to ")
            and "No such file or directory" in proc.stdout,
            proc,
        )

        proc = run(conform_bin, ["--help"], env)
        fails += check(
            "'upcie conform --help' prints the usage",
            proc.returncode == 0
            and proc.stdout.startswith("Usage: upcie conform")
            and "2 on a usage error" in proc.stdout,
            proc,
        )

        # Against a server that closes every connection, "version" fails and
        # "posted_before_version" passes, as a posted command ends the connection
        sock_path = os.path.join(tmp, "closing.sock")
        server = closing_server(sock_path)
        conform = [sock_path, "--timeout-ms", "200"]
        proc = run(conform_bin, conform + ["--expect-fail", "version"], env)
        fails += check(
            "'upcie conform --expect-fail' marks the expected failure TODO",
            proc.returncode == 1
            and "\nnot ok 1 - version # TODO " in "\n" + proc.stdout
            and "posted_before_version\n" in proc.stdout,
            proc,
        )
        proc = run(
            conform_bin,
            conform + ["--check", "posted_before_version", "--expect-fail", "posted_before_version"],
            env,
        )
        fails += check(
            "'upcie conform --expect-fail' on a check that passes fails",
            proc.returncode == 1 and "posted_before_version # TODO passed" in proc.stdout,
            proc,
        )
        proc = run(conform_bin, conform + ["--expect-fail", "version", "--expect-fail", "version"], env)
        fails += check(
            "'upcie conform' takes the same --expect-fail twice",
            "\nnot ok 1 - version # TODO " in "\n" + proc.stdout
            and "no check named" not in proc.stderr,
            proc,
        )
        proc = run(conform_bin, ["--timeout-ms", "200", "--", sock_path], env)
        fails += check(
            "'upcie conform' takes the argument after -- as the socket",
            proc.returncode == 1 and "\nnot ok 1 - version" in "\n" + proc.stdout,
            proc,
        )
        proc = run(conform_bin, conform + ["--expect-fail", "nosuch"], env)
        fails += check(
            "'upcie conform --expect-fail' of an unknown check fails",
            proc.returncode == 1 and "no check named 'nosuch'" in proc.stderr,
            proc,
        )
        proc = run(conform_bin, conform + ["--check", "observer", "--check", "version"], env)
        fails += check(
            "'upcie conform --check' runs only the named checks, in the order they run",
            proc.returncode == 1
            and [line.split(" - ")[-1].split(" #")[0] for line in proc.stdout.splitlines()][:2]
            == ["version", "observer"]
            and proc.stdout.splitlines()[-1] == "1..2",
            proc,
        )
        proc = run(
            conform_bin, conform + ["--check", "version", "--expect-fail", "posted_before_version"], env
        )
        fails += check(
            "'upcie conform --expect-fail' of a check --check did not select is not missing",
            "no check named" not in proc.stderr and proc.stdout.splitlines()[-1] == "1..1",
            proc,
        )
        server.close()

        for args, what in [
            (["--reps", "0"], "'upcie ipc-perf' refuses --reps 0"),
            (["--reps", "4294967297"], "'upcie ipc-perf' refuses a --reps above an int"),
            (["--maps-max", "3"], "'upcie ipc-perf' refuses a --maps-max below 4"),
            (["nosuch"], "'upcie ipc-perf' refuses an argument it does not take"),
        ]:
            proc = run(perf, args, env)
            fails += check(f"{what}, with exit status 2", proc.returncode == 2, proc)

        proc = run(perf, ["--reps"], env)
        fails += check(
            "'upcie ipc-perf' says that an option without a value needs one",
            proc.returncode == 2 and "--reps needs a value" in proc.stderr,
            proc,
        )

        proc = run(perf, ["--help"], env)
        fails += check(
            "'upcie ipc-perf --help' prints the usage",
            proc.returncode == 0 and proc.stdout.startswith("Usage: upcie ipc-perf"),
            proc,
        )

        proc = run(perf, ["--reps", "1", "--maps-max", "4"], env)
        fails += check(
            "'upcie ipc-perf' times every request, local and over a socket",
            proc.returncode == 0 and perf_ipc_ok(perf_ipc_rows(proc.stdout), 4),
            proc,
        )

        # Short, as the socket's path must fit a sun_path
        perf_tmp = tempfile.mkdtemp(prefix="upcie-t", dir="/tmp")
        proc = run(
            perf,
            ["--reps", "1"],
            dict(env, TMPDIR=os.path.join(perf_tmp, "none")),
        )
        fails += check(
            "'upcie ipc-perf' puts its server's socket under $TMPDIR",
            proc.returncode == 1 and "mkdtemp()" in proc.stdout,
            proc,
        )

        hard = resource.getrlimit(resource.RLIMIT_STACK)[1]
        if hard == resource.RLIM_INFINITY or hard >= 1 << 47:
            proc, left = perf_ipc_without_threads(perf, env, perf_tmp)
            # musl sizes a thread's stack without RLIMIT_STACK, and ThreadSanitizer
            # cannot lay out its memory under that limit
            if proc.returncode == 0 or "ThreadSanitizer" in proc.stderr:
                print("SKIP: pthread_create() does not fail under a 128 TiB RLIMIT_STACK here")
            else:
                fails += check(
                    "'upcie ipc-perf' stops its server and removes its socket when a thread fails",
                    proc.returncode == 1 and "pthread_create()" in proc.stderr and not left,
                    proc,
                )
        else:
            print("SKIP: no 128 TiB RLIMIT_STACK to fail pthread_create() with")
        for sig in [signal.SIGINT, signal.SIGTERM]:
            proc, outlived, left, _ = perf_ipc_signalled(perf, env, perf_tmp, sig)
            fails += check(
                f"'upcie ipc-perf' stops its server and removes its socket on {sig.name}",
                proc.returncode == -sig and not outlived and not left,
                proc,
            )
        proc, outlived, _, _ = perf_ipc_signalled(perf, env, perf_tmp, signal.SIGKILL)
        fails += check(
            "'upcie ipc-perf' takes its server with it on SIGKILL",
            proc.returncode == -signal.SIGKILL and not outlived,
            proc,
        )
        for sig in [signal.SIGINT, signal.SIGTERM]:
            other = signal.SIGTERM if sig == signal.SIGINT else signal.SIGINT
            proc, outlived, left, ran_on = perf_ipc_signalled(perf, env, perf_tmp, other, sig)
            fails += check(
                f"'upcie ipc-perf' keeps ignoring {sig.name} when it started with it ignored",
                ran_on and proc.returncode == -other and not outlived and not left,
                proc,
            )
        shutil.rmtree(perf_tmp)


    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
