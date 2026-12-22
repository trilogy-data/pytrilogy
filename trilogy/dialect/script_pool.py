"""Keeps python datasource scripts loaded between calls.

``uv run`` per call costs a process start, an interpreter and the script's
imports; a probe over thousands of targets makes thousands of calls to a handful
of scripts. A pool starts each script at most ``size`` times (``script_host``)
and hands back the Arrow file each call wrote.
"""

from __future__ import annotations

import json
import shlex
import subprocess
import tempfile
from pathlib import Path
from queue import SimpleQueue
from threading import Lock

from trilogy.dialect.python_source import (
    PythonDatasourceError,
    source_key,
    speaks_request,
)
from trilogy.dialect.script_host import READY

HOST = Path(__file__).with_name("script_host.py")


class HostUnavailable(RuntimeError):
    """The script cannot be served from a host; run it the ordinary way."""


def _uv(*args: str) -> str:
    done = subprocess.run(
        ["uv", *args], capture_output=True, text=True, encoding="utf-8", check=False
    )
    if done.returncode != 0:
        raise HostUnavailable(done.stderr.strip())
    return done.stdout.strip()


class ScriptHost:
    def __init__(self, script: str, python: str):
        self.script = script
        # A file, not a pipe: nobody reads it while a call is in flight.
        self._stderr = tempfile.TemporaryFile()  # noqa: SIM115
        self._process = subprocess.Popen(
            [python, str(HOST), script],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self._stderr,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        reply = self._read()
        if reply is None or not reply[READY]:
            self.close()
            raise HostUnavailable(f"{script} does not hand one source to trilogy.io")

    def _read(self) -> dict | None:
        assert self._process.stdout
        line = self._process.stdout.readline()
        return json.loads(line) if line else None

    def call(self, args: str, output: str) -> None:
        assert self._process.stdin
        request = json.dumps({"argv": shlex.split(args), "output": output})
        try:
            self._process.stdin.write(request + "\n")
            reply = self._read()
        except OSError:
            reply = None
        if reply is None:
            code = self._process.wait()
            self._stderr.seek(0)
            stderr = self._stderr.read().decode("utf-8", "replace")
            raise PythonDatasourceError(self.script, code, stderr)
        if reply["code"]:
            raise PythonDatasourceError(self.script, reply["code"], reply["stderr"])

    @property
    def alive(self) -> bool:
        return self._process.poll() is None

    def close(self) -> None:
        self._process.kill()
        self._process.wait()
        for stream in (self._process.stdin, self._process.stdout, self._stderr):
            if stream:
                stream.close()


class _Slots:
    """Up to ``size`` hosts for one script, started as calls need them."""

    def __init__(self, script: str, size: int):
        self.script = script
        self.python: str | None = None
        self.unavailable = False
        self.lock = Lock()
        self.free: SimpleQueue[ScriptHost | None] = SimpleQueue()
        for _ in range(size):
            self.free.put(None)

    def interpreter(self) -> str:
        with self.lock:
            if self.python is None:
                _uv("sync", "--quiet", "--script", self.script)
                self.python = _uv("python", "find", "--script", self.script)
            return self.python


class ScriptPool:
    def __init__(self, directory: Path, size: int):
        self.directory = directory
        self.size = size
        self._lock = Lock()
        self._slots: dict[str, _Slots] = {}

    def _slots_for(self, script: str) -> _Slots:
        with self._lock:
            return self._slots.setdefault(script, _Slots(script, self.size))

    def run(self, script: str, args: str) -> str | None:
        """The Arrow file this call wrote, or None if the script must be run by
        itself: only one declaring the current contract is known to go through
        ``trilogy.io.run``."""
        if Path(script).suffix != ".py" or not speaks_request(script):
            return None
        slots = self._slots_for(script)
        if slots.unavailable:
            return None
        output = (self.directory / f"{source_key(script, args)}.arrow").as_posix()
        host = slots.free.get()
        try:
            if host is None or not host.alive:
                host = ScriptHost(script, slots.interpreter())
            host.call(args, output)
        except HostUnavailable:
            slots.unavailable = True
            return None
        finally:
            slots.free.put(host)
        return output

    def close(self) -> None:
        for slots in self._slots.values():
            while not slots.free.empty():
                host = slots.free.get()
                if host is not None:
                    host.close()
