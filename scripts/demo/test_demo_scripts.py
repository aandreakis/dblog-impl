from __future__ import annotations

import atexit
import contextlib
import io
import json
import os
import pathlib
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

DEMO_DIR = pathlib.Path(__file__).resolve().parent
REPO_ROOT = DEMO_DIR.parent.parent
if str(DEMO_DIR) not in sys.path:
    sys.path.insert(0, str(DEMO_DIR))

import lib  # noqa: E402
import mysql_to_ndjson  # noqa: E402
import mysql_to_postgres  # noqa: E402
import postgres_to_mysql  # noqa: E402


class _FakeHttpResponse:
    def __init__(self, body: str) -> None:
        self._data = body.encode("utf-8")

    def read(self) -> bytes:
        return self._data

    def __enter__(self) -> "_FakeHttpResponse":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        return None


class StartAndStopRuntimeTests(unittest.TestCase):
    def test_start_runtime_background_quotes_spaces_and_passes_no_daemon_and_session(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log_path = pathlib.Path(tmp) / "runtime.log"
            bootrun_args = [
                "--dblog.boot-mode=runtime",
                "--dblog.runtime.state-path=/tmp/my demo workspace/state dir",
                "--dblog.sink.ndjson.path=/tmp/it's a demo/events.ndjson",
            ]
            captured: dict[str, object] = {}

            popen_cls = subprocess.Popen

            def fake_popen(cmd: list[str], **kwargs: object) -> mock.MagicMock:
                captured["cmd"] = cmd
                captured["kwargs"] = kwargs
                return mock.MagicMock(spec=popen_cls)

            with (
                mock.patch.dict(os.environ, {}, clear=False),
                mock.patch.object(lib.subprocess, "Popen", side_effect=fake_popen),
            ):
                os.environ.pop("DBLOG_DEMO_JAR", None)
                lib.start_runtime_background(log_path, bootrun_args)

            cmd = captured["cmd"]
            assert isinstance(cmd, list)
            self.assertIn("--no-daemon", cmd)
            self.assertLess(cmd.index("--no-daemon"), cmd.index("bootRun"))

            args_flags = [arg for arg in cmd if arg.startswith("--args=")]
            self.assertEqual(len(args_flags), 1)
            raw_args = args_flags[0][len("--args=") :]
            self.assertEqual(shlex.split(raw_args), bootrun_args)

            kwargs = captured["kwargs"]
            assert isinstance(kwargs, dict)
            if os.name != "nt":
                self.assertTrue(kwargs.get("start_new_session"))
            stdout_fp = kwargs["stdout"]
            self.assertTrue(getattr(stdout_fp, "closed", False))

    def test_start_runtime_background_closes_log_fp_when_popen_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log_path = pathlib.Path(tmp) / "runtime.log"
            captured_fps: list[io.BufferedWriter] = []

            def failing_popen(cmd: list[str], **kwargs: object) -> subprocess.Popen:
                captured_fps.append(kwargs["stdout"])  # type: ignore[arg-type]
                raise OSError("spawn failed")

            with (
                mock.patch.dict(os.environ, {"DBLOG_DEMO_JAR": "/tmp/app.jar"}),
                mock.patch.object(lib.subprocess, "Popen", side_effect=failing_popen),
            ):
                with self.assertRaises(OSError):
                    lib.start_runtime_background(log_path, ["--dblog.boot-mode=runtime"])

            self.assertEqual(len(captured_fps), 1)
            self.assertTrue(captured_fps[0].closed)

    @unittest.skipIf(os.name == "nt", "POSIX process group test")
    def test_stop_demo_process_terminates_entire_process_group_including_grandchild(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pid_file = pathlib.Path(tmp) / "grandchild.pid"
            parent_script = (
                "import pathlib, subprocess, sys, time\n"
                "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
                "pathlib.Path(sys.argv[1]).write_text(str(child.pid), encoding='utf-8')\n"
                "time.sleep(60)\n"
            )
            proc = subprocess.Popen(
                [sys.executable, "-c", parent_script, str(pid_file)],
                start_new_session=True,
            )

            grandchild_pid: int | None = None
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if pid_file.exists() and pid_file.read_text(encoding="utf-8").strip():
                    grandchild_pid = int(pid_file.read_text(encoding="utf-8").strip())
                    break
                time.sleep(0.05)

            self.assertIsNotNone(grandchild_pid, "grandchild did not start in time")
            assert grandchild_pid is not None

            def cleanup_leaked_processes() -> None:
                for pid in (grandchild_pid, proc.pid):
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                try:
                    proc.wait(timeout=2)
                except Exception:
                    pass

            self.addCleanup(cleanup_leaked_processes)

            lib.stop_demo_process(proc)

            alive_deadline = time.monotonic() + 2.0
            grandchild_alive = True
            while time.monotonic() < alive_deadline:
                try:
                    os.kill(grandchild_pid, 0)
                except ProcessLookupError:
                    grandchild_alive = False
                    break
                time.sleep(0.05)

            self.assertFalse(
                grandchild_alive,
                f"grandchild pid {grandchild_pid} survived stop_demo_process",
            )

    @unittest.skipIf(os.name == "nt", "POSIX process group test")
    def test_stop_demo_process_uses_killpg_sigterm_then_sigkill_on_timeout(self) -> None:
        fake_proc = mock.MagicMock(spec=subprocess.Popen)
        fake_proc.pid = 424242
        fake_proc.poll.return_value = None
        fake_proc.wait.side_effect = [
            subprocess.TimeoutExpired(cmd=["gradlew"], timeout=15),
            -signal.SIGKILL,
        ]

        killpg_calls: list[tuple[int, int]] = []

        def fake_killpg(pgid: int, sig: int) -> None:
            killpg_calls.append((pgid, sig))
            if sig == 0:
                raise ProcessLookupError()

        with (
            mock.patch.object(lib.os, "getpgid", return_value=424242),
            mock.patch.object(lib.os, "getpgrp", return_value=111111),
            mock.patch.object(lib.os, "killpg", side_effect=fake_killpg),
        ):
            lib.stop_demo_process(fake_proc)

        self.assertEqual(
            killpg_calls,
            [(424242, signal.SIGTERM), (424242, signal.SIGKILL)],
        )

    @unittest.skipIf(os.name == "nt", "POSIX process group test")
    def test_stop_demo_process_sigkills_stubborn_grandchild_after_parent_exits(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pid_file = pathlib.Path(tmp) / "stubborn.pid"
            grandchild_script = (
                "import os, pathlib, signal, sys, time\n"
                "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                "target = pathlib.Path(sys.argv[1])\n"
                "tmp = target.with_suffix('.tmp')\n"
                "tmp.write_text(str(os.getpid()), encoding='utf-8')\n"
                "os.replace(tmp, target)\n"
                "time.sleep(60)\n"
            )
            parent_script = (
                "import subprocess, sys, time\n"
                f"subprocess.Popen([sys.executable, '-c', {grandchild_script!r}, sys.argv[1]])\n"
                "time.sleep(60)\n"
            )
            proc = subprocess.Popen(
                [sys.executable, "-c", parent_script, str(pid_file)],
                start_new_session=True,
            )

            grandchild_pid: int | None = None
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if pid_file.exists() and pid_file.read_text(encoding="utf-8").strip():
                    grandchild_pid = int(pid_file.read_text(encoding="utf-8").strip())
                    break
                time.sleep(0.05)

            self.assertIsNotNone(grandchild_pid)
            assert grandchild_pid is not None

            def cleanup_stubborn() -> None:
                for pid in (grandchild_pid, proc.pid):
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                try:
                    proc.wait(timeout=2)
                except Exception:
                    pass

            self.addCleanup(cleanup_stubborn)

            lib.stop_demo_process(proc, timeout=0.3)

            alive_deadline = time.monotonic() + 2.0
            still_alive = True
            while time.monotonic() < alive_deadline:
                try:
                    os.kill(grandchild_pid, 0)
                except ProcessLookupError:
                    still_alive = False
                    break
                time.sleep(0.05)

            self.assertFalse(
                still_alive,
                f"stubborn grandchild pid {grandchild_pid} survived SIGKILL fallback",
            )

    @unittest.skipIf(os.name == "nt", "POSIX process group test")
    def test_stop_demo_process_escalates_to_sigkill_when_interrupted_again(self) -> None:
        for exc in (KeyboardInterrupt(), lib._DemoSignalExit(128 + signal.SIGTERM)):
            with self.subTest(exc=type(exc).__name__):
                fake_proc = mock.MagicMock(spec=subprocess.Popen)
                fake_proc.pid = 424242
                fake_proc.poll.return_value = None
                fake_proc.wait.side_effect = exc

                killpg_calls: list[tuple[int, int]] = []

                def fake_killpg(pgid: int, sig: int) -> None:
                    killpg_calls.append((pgid, sig))

                with (
                    mock.patch.object(lib.os, "getpgid", return_value=424242),
                    mock.patch.object(lib.os, "getpgrp", return_value=111111),
                    mock.patch.object(lib.os, "killpg", side_effect=fake_killpg),
                ):
                    with self.assertRaises(type(exc)):
                        lib.stop_demo_process(fake_proc)

                self.assertEqual(
                    killpg_calls,
                    [(424242, signal.SIGTERM), (424242, signal.SIGKILL)],
                )

    @unittest.skipIf(os.name == "nt", "POSIX process group test")
    def test_stop_demo_process_escalates_when_interrupted_during_first_sigterm(self) -> None:
        fake_proc = mock.MagicMock(spec=subprocess.Popen)
        fake_proc.pid = 424242
        fake_proc.poll.return_value = None

        killpg_calls: list[tuple[int, int]] = []

        def fake_killpg(pgid: int, sig: int) -> None:
            killpg_calls.append((pgid, sig))
            if sig == signal.SIGTERM:
                raise KeyboardInterrupt()

        with (
            mock.patch.object(lib.os, "getpgid", return_value=424242),
            mock.patch.object(lib.os, "getpgrp", return_value=111111),
            mock.patch.object(lib.os, "killpg", side_effect=fake_killpg),
            mock.patch.object(
                lib, "_kill_process_tree", wraps=lib._kill_process_tree
            ) as mock_kill_tree,
        ):
            with self.assertRaises(KeyboardInterrupt):
                lib.stop_demo_process(fake_proc)

        mock_kill_tree.assert_called_once_with(fake_proc, 424242)
        self.assertEqual(
            killpg_calls,
            [(424242, signal.SIGTERM), (424242, signal.SIGKILL)],
        )
        fake_proc.wait.assert_not_called()

    def test_background_runtime_keeps_atexit_hook_when_stop_is_interrupted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log_path = pathlib.Path(tmp) / "runtime.log"
            fake_proc = mock.MagicMock(spec=subprocess.Popen)
            with (
                mock.patch.object(lib, "start_runtime_background", return_value=fake_proc),
                mock.patch.object(lib, "stop_demo_process", side_effect=KeyboardInterrupt()),
                mock.patch.object(atexit, "register") as mock_register,
                mock.patch.object(atexit, "unregister") as mock_unregister,
            ):
                with self.assertRaises(KeyboardInterrupt):
                    with lib.background_runtime(log_path, ["--dblog.boot-mode=runtime"]):
                        pass
            mock_register.assert_called_once()
            mock_unregister.assert_not_called()

    def test_background_runtime_unregisters_atexit_on_clean_and_error_exit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log_path = pathlib.Path(tmp) / "runtime.log"
            fake_proc = mock.MagicMock(spec=subprocess.Popen)
            fake_proc.poll.return_value = 0

            registered: list[object] = []
            unregistered: list[object] = []

            def fake_register(func: object, *args: object, **kwargs: object) -> object:
                registered.append(func)
                return func

            def fake_unregister(func: object) -> None:
                unregistered.append(func)

            with (
                mock.patch.object(lib, "start_runtime_background", return_value=fake_proc),
                mock.patch.object(lib, "stop_demo_process"),
                mock.patch.object(atexit, "register", side_effect=fake_register),
                mock.patch.object(atexit, "unregister", side_effect=fake_unregister),
            ):
                with lib.background_runtime(log_path, ["--dblog.boot-mode=runtime"]):
                    pass

                with self.assertRaises(RuntimeError):
                    with lib.background_runtime(log_path, ["--dblog.boot-mode=runtime"]):
                        raise RuntimeError("boom")

            self.assertEqual(len(registered), 2)
            self.assertEqual(unregistered, registered)


class WaitForDemoDatabasesTests(unittest.TestCase):
    def test_empty_ps_output_must_not_succeed(self) -> None:
        monotonic_values = iter([0.0, 0.1, 10.0, 10.1])
        with (
            mock.patch.object(lib, "docker_compose_capture", return_value=""),
            mock.patch.object(lib.time, "monotonic", side_effect=lambda: next(monotonic_values)),
            mock.patch.object(lib.time, "sleep"),
            mock.patch.object(lib.subprocess, "run") as mock_run,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(SystemExit) as ctx:
                lib.wait_for_demo_databases("mysql", "postgres", timeout=5)

        self.assertEqual(ctx.exception.code, 1)
        log_cmds = [call.args[0] for call in mock_run.call_args_list if "logs" in call.args[0]]
        self.assertTrue(any(cmd[-1] == "mysql" for cmd in log_cmds))
        self.assertTrue(any(cmd[-1] == "postgres" for cmd in log_cmds))

    def test_exited_container_without_health_fails_fast_with_service_name_logs(self) -> None:
        exited_row = json.dumps(
            {
                "Service": "mysql",
                "Name": "dblog-myrepo-12345678-mysql-1",
                "State": "exited",
                "Health": "",
            }
        )
        with (
            mock.patch.object(lib, "docker_compose_capture", return_value=exited_row),
            mock.patch.object(lib.time, "sleep") as mock_sleep,
            mock.patch.object(lib.subprocess, "run") as mock_run,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(SystemExit) as ctx:
                lib.wait_for_demo_databases("mysql", timeout=60)

        self.assertEqual(ctx.exception.code, 1)
        mock_sleep.assert_not_called()
        log_cmds = [call.args[0] for call in mock_run.call_args_list if "logs" in call.args[0]]
        self.assertEqual(len(log_cmds), 1)
        self.assertEqual(log_cmds[0][-1], "mysql")

    def test_dead_and_unhealthy_containers_fail_fast(self) -> None:
        for state, health in (("dead", ""), ("running", "unhealthy")):
            with self.subTest(state=state, health=health):
                row = json.dumps(
                    {
                        "Service": "postgres",
                        "Name": "dblog-myrepo-12345678-postgres-1",
                        "State": state,
                        "Health": health,
                    }
                )
                monotonic_values = iter([0.0, 0.1, 100.0, 100.1])
                with (
                    mock.patch.object(lib, "docker_compose_capture", return_value=row),
                    mock.patch.object(
                        lib.time, "monotonic", side_effect=lambda: next(monotonic_values)
                    ),
                    mock.patch.object(lib.time, "sleep") as mock_sleep,
                    mock.patch.object(lib.subprocess, "run") as mock_run,
                    contextlib.redirect_stderr(io.StringIO()),
                ):
                    with self.assertRaises(SystemExit) as ctx:
                        lib.wait_for_demo_databases("postgres", timeout=60)

                self.assertEqual(ctx.exception.code, 1)
                mock_sleep.assert_not_called()
                log_cmds = [
                    call.args[0] for call in mock_run.call_args_list if "logs" in call.args[0]
                ]
                self.assertEqual(len(log_cmds), 1)
                self.assertEqual(log_cmds[0][-1], "postgres")

    def test_waits_until_every_expected_service_is_running_and_healthy(self) -> None:
        responses = [
            json.dumps(
                {
                    "Service": "mysql",
                    "Name": "dblog-repo-1234-mysql-1",
                    "State": "running",
                    "Health": "",
                }
            ),
            "\n".join(
                [
                    json.dumps(
                        {
                            "Service": "mysql",
                            "Name": "dblog-repo-1234-mysql-1",
                            "State": "running",
                            "Health": "healthy",
                        }
                    ),
                    json.dumps(
                        {
                            "Service": "postgres",
                            "Name": "dblog-repo-1234-postgres-1",
                            "State": "running",
                            "Health": "starting",
                        }
                    ),
                ]
            ),
            "\n".join(
                [
                    json.dumps(
                        {
                            "Service": "mysql",
                            "Name": "dblog-repo-1234-mysql-1",
                            "State": "running",
                            "Health": "healthy",
                        }
                    ),
                    json.dumps(
                        {
                            "Service": "postgres",
                            "Name": "dblog-repo-1234-postgres-1",
                            "State": "running",
                            "Health": "healthy",
                        }
                    ),
                ]
            ),
        ]
        with (
            mock.patch.object(lib, "docker_compose_capture", side_effect=responses) as mock_ps,
            mock.patch.object(lib.time, "sleep") as mock_sleep,
        ):
            lib.wait_for_demo_databases("mysql", "postgres", timeout=60)

        self.assertEqual(mock_ps.call_count, 3)
        self.assertEqual(mock_sleep.call_count, 2)

    def test_timeout_passes_service_name_not_container_name_to_logs(self) -> None:
        starting_row = json.dumps(
            {
                "Service": "mysql",
                "Name": "dblog-myrepo-12345678-mysql-1",
                "State": "running",
                "Health": "starting",
            }
        )
        monotonic_values = iter([0.0, 0.1, 10.0, 10.1])
        with (
            mock.patch.object(lib, "docker_compose_capture", return_value=starting_row),
            mock.patch.object(lib.time, "monotonic", side_effect=lambda: next(monotonic_values)),
            mock.patch.object(lib.time, "sleep"),
            mock.patch.object(lib.subprocess, "run") as mock_run,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(SystemExit) as ctx:
                lib.wait_for_demo_databases("mysql", timeout=5)

        self.assertEqual(ctx.exception.code, 1)
        log_cmds = [call.args[0] for call in mock_run.call_args_list if "logs" in call.args[0]]
        self.assertEqual(len(log_cmds), 1)
        self.assertEqual(log_cmds[0][-1], "mysql")

    def test_requires_all_expected_services_and_supports_json_array_format(self) -> None:
        only_mysql = json.dumps(
            [
                {
                    "Service": "mysql",
                    "Name": "dblog-repo-1234-mysql-1",
                    "State": "running",
                    "Health": "healthy",
                }
            ]
        )
        monotonic_values = iter([0.0, 0.1, 10.0, 10.1])
        with (
            mock.patch.object(lib, "docker_compose_capture", return_value=only_mysql),
            mock.patch.object(lib.time, "monotonic", side_effect=lambda: next(monotonic_values)),
            mock.patch.object(lib.time, "sleep"),
            mock.patch.object(lib.subprocess, "run") as mock_run,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(SystemExit) as ctx:
                lib.wait_for_demo_databases("mysql", "postgres", timeout=5)

        self.assertEqual(ctx.exception.code, 1)
        log_cmds = [call.args[0] for call in mock_run.call_args_list if "logs" in call.args[0]]
        self.assertEqual([cmd[-1] for cmd in log_cmds], ["postgres"])

        both_healthy_array = json.dumps(
            [
                {
                    "Service": "mysql",
                    "Name": "dblog-repo-1234-mysql-1",
                    "State": "running",
                    "Health": "healthy",
                },
                {
                    "Service": "postgres",
                    "Name": "dblog-repo-1234-postgres-1",
                    "State": "running",
                    "Health": "healthy",
                },
            ]
        )
        with mock.patch.object(lib, "docker_compose_capture", return_value=both_healthy_array):
            lib.wait_for_demo_databases("mysql", "postgres", timeout=5)


class ComposeAdoptionAndSignalTests(unittest.TestCase):
    def setUp(self) -> None:
        self._orig_cache = lib._PROJECT_NAME_CACHE
        lib._PROJECT_NAME_CACHE = None
        # Default: the demo project has no containers yet, so this run owns it.
        has_containers = mock.patch.object(lib, "_project_has_containers", return_value=False)
        self.mock_has_containers = has_containers.start()
        self.addCleanup(has_containers.stop)

    def tearDown(self) -> None:
        lib._PROJECT_NAME_CACHE = self._orig_cache

    def test_preflight_does_not_silently_adopt_existing_default_compose_stack(self) -> None:
        def fake_running_services(project: str, services: list[str]) -> set[str]:
            if project == lib._DEFAULT_COMPOSE_PROJECT_NAME:
                return set(services) - {"dblog"}
            return set()

        def fake_capture(*args: str) -> str:
            if lib.compose_project_name() == lib._DEFAULT_COMPOSE_PROJECT_NAME:
                return "container-123\n"
            return ""

        env = os.environ.copy()
        env.pop("DBLOG_COMPOSE_PROJECT_NAME", None)
        env.pop("DBLOG_DEMO_ADOPT_EXISTING_COMPOSE", None)

        with (
            mock.patch.dict(os.environ, env, clear=True),
            mock.patch.object(lib, "_running_services", side_effect=fake_running_services),
            mock.patch.object(lib, "port_has_listener", return_value=True),
            mock.patch.object(lib, "docker_compose_capture", side_effect=fake_capture),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(SystemExit) as ctx:
                lib.preflight_demo_ports_or_die(["mysql", "postgres"])

        self.assertEqual(ctx.exception.code, 1)
        self.assertNotEqual(lib.compose_project_name(), lib._DEFAULT_COMPOSE_PROJECT_NAME)

    def test_preflight_adopts_default_compose_stack_when_explicitly_opted_in(self) -> None:
        def fake_running_services(project: str, services: list[str]) -> set[str]:
            if project == lib._DEFAULT_COMPOSE_PROJECT_NAME:
                return set(services) - {"dblog"}
            return set()

        def fake_capture(*args: str) -> str:
            if lib.compose_project_name() == lib._DEFAULT_COMPOSE_PROJECT_NAME:
                return "container-123\n"
            return ""

        env = os.environ.copy()
        env.pop("DBLOG_COMPOSE_PROJECT_NAME", None)
        env["DBLOG_DEMO_ADOPT_EXISTING_COMPOSE"] = "1"

        with (
            mock.patch.dict(os.environ, env, clear=True),
            mock.patch.object(lib, "_running_services", side_effect=fake_running_services),
            mock.patch.object(lib, "port_has_listener", return_value=True),
            mock.patch.object(lib, "docker_compose_capture", side_effect=fake_capture),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            lib.preflight_demo_ports_or_die(["mysql", "postgres"])

        self.assertEqual(lib.compose_project_name(), lib._DEFAULT_COMPOSE_PROJECT_NAME)

    @unittest.skipIf(os.name == "nt", "POSIX SIGTERM signal test")
    def test_demo_databases_cleans_up_stack_on_sigterm_and_restores_handlers(self) -> None:
        prev_sigterm = signal.getsignal(signal.SIGTERM)
        prev_sigint = signal.getsignal(signal.SIGINT)
        sentinel_term = lambda signum, frame: None  # noqa: E731
        sentinel_int = lambda signum, frame: None  # noqa: E731
        signal.signal(signal.SIGTERM, sentinel_term)
        signal.signal(signal.SIGINT, sentinel_int)
        self.addCleanup(signal.signal, signal.SIGTERM, prev_sigterm)
        self.addCleanup(signal.signal, signal.SIGINT, prev_sigint)

        with (
            mock.patch.object(lib, "preflight_demo_ports_or_die"),
            mock.patch.object(lib, "_compose_up_demo_databases"),
            mock.patch.object(lib, "stop_demo_project") as mock_stop,
        ):
            with lib.demo_databases("mysql"):
                self.assertIsNot(signal.getsignal(signal.SIGTERM), sentinel_term)
                self.assertIsNot(signal.getsignal(signal.SIGINT), sentinel_int)

        self.assertIs(signal.getsignal(signal.SIGTERM), sentinel_term)
        self.assertIs(signal.getsignal(signal.SIGINT), sentinel_int)
        mock_stop.assert_called_once()

    @unittest.skipIf(os.name == "nt", "POSIX SIGTERM signal test")
    def test_demo_databases_real_sigterm_runs_stop_demo_project(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            marker_file = pathlib.Path(tmp) / "stopped.txt"
            ready_file = pathlib.Path(tmp) / "ready.txt"
            script = (
                "import pathlib, sys, time\n"
                f"sys.path.insert(0, {str(DEMO_DIR)!r})\n"
                "import lib\n"
                "lib.preflight_demo_ports_or_die = lambda services: None\n"
                "lib._compose_up_demo_databases = lambda *services: None\n"
                "lib._project_has_containers = lambda project: False\n"
                f"lib.stop_demo_project = lambda project: pathlib.Path({str(marker_file)!r}).write_text(project, encoding='utf-8')\n"
                "with lib.demo_databases('mysql'):\n"
                f"    pathlib.Path({str(ready_file)!r}).write_text('ready', encoding='utf-8')\n"
                "    time.sleep(30)\n"
            )
            proc = subprocess.Popen([sys.executable, "-c", script])
            self.addCleanup(lambda: (proc.kill(), proc.wait()) if proc.poll() is None else None)

            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not ready_file.exists():
                time.sleep(0.05)
            self.assertTrue(ready_file.exists(), "child process did not enter demo_databases")

            os.kill(proc.pid, signal.SIGTERM)
            rc = proc.wait(timeout=5)

            self.assertEqual(rc, 128 + signal.SIGTERM)
            self.assertTrue(
                marker_file.exists(),
                "stop_demo_project was not called on SIGTERM",
            )

    @unittest.skipIf(os.name == "nt", "POSIX signal test")
    def test_demo_databases_restores_handlers_on_start_error_and_sigint(self) -> None:
        prev_sigterm = signal.getsignal(signal.SIGTERM)
        prev_sigint = signal.getsignal(signal.SIGINT)
        sentinel_term = lambda signum, frame: None  # noqa: E731
        sentinel_int = lambda signum, frame: None  # noqa: E731
        signal.signal(signal.SIGTERM, sentinel_term)
        signal.signal(signal.SIGINT, sentinel_int)
        self.addCleanup(signal.signal, signal.SIGTERM, prev_sigterm)
        self.addCleanup(signal.signal, signal.SIGINT, prev_sigint)

        with (
            mock.patch.object(lib, "preflight_demo_ports_or_die"),
            mock.patch.object(
                lib,
                "_compose_up_demo_databases",
                side_effect=subprocess.CalledProcessError(1, ["docker", "compose", "up"]),
            ),
            mock.patch.object(lib, "stop_demo_project") as mock_stop,
        ):
            with self.assertRaises(subprocess.CalledProcessError):
                with lib.demo_databases("mysql"):
                    pass
        mock_stop.assert_called_once()
        self.assertIs(signal.getsignal(signal.SIGTERM), sentinel_term)
        self.assertIs(signal.getsignal(signal.SIGINT), sentinel_int)

        with (
            mock.patch.object(lib, "preflight_demo_ports_or_die"),
            mock.patch.object(lib, "_compose_up_demo_databases"),
            mock.patch.object(lib, "stop_demo_project") as mock_stop_int,
        ):
            with self.assertRaises(KeyboardInterrupt):
                with lib.demo_databases("mysql"):
                    handler = signal.getsignal(signal.SIGINT)
                    assert callable(handler)
                    handler(signal.SIGINT, None)
        mock_stop_int.assert_called_once()
        self.assertIs(signal.getsignal(signal.SIGTERM), sentinel_term)
        self.assertIs(signal.getsignal(signal.SIGINT), sentinel_int)

    @unittest.skipIf(os.name == "nt", "POSIX signal test")
    def test_demo_databases_does_not_teardown_project_when_preflight_interrupted(self) -> None:
        prev_sigterm = signal.getsignal(signal.SIGTERM)
        prev_sigint = signal.getsignal(signal.SIGINT)
        sentinel_term = lambda signum, frame: None  # noqa: E731
        sentinel_int = lambda signum, frame: None  # noqa: E731
        signal.signal(signal.SIGTERM, sentinel_term)
        signal.signal(signal.SIGINT, sentinel_int)
        self.addCleanup(signal.signal, signal.SIGTERM, prev_sigterm)
        self.addCleanup(signal.signal, signal.SIGINT, prev_sigint)

        for exc in (KeyboardInterrupt(), lib._DemoSignalExit(128 + signal.SIGTERM)):
            with self.subTest(exc=type(exc).__name__):
                with (
                    mock.patch.dict(
                        os.environ,
                        {"DBLOG_COMPOSE_PROJECT_NAME": "existing-user-stack"},
                        clear=False,
                    ),
                    mock.patch.object(lib, "preflight_demo_ports_or_die", side_effect=exc),
                    mock.patch.object(lib, "docker_compose_run") as mock_compose,
                    mock.patch.object(lib, "stop_demo_project") as mock_stop,
                ):
                    with self.assertRaises(type(exc)):
                        with lib.demo_databases("mysql"):
                            pass
                mock_compose.assert_not_called()
                mock_stop.assert_not_called()
                self.assertIs(signal.getsignal(signal.SIGTERM), sentinel_term)
                self.assertIs(signal.getsignal(signal.SIGINT), sentinel_int)

    @unittest.skipIf(os.name == "nt", "POSIX signal test")
    def test_demo_databases_ignores_signals_during_teardown_cleanup(self) -> None:
        prev_sigterm = signal.getsignal(signal.SIGTERM)
        prev_sigint = signal.getsignal(signal.SIGINT)
        sentinel_term = lambda signum, frame: None  # noqa: E731
        sentinel_int = lambda signum, frame: None  # noqa: E731
        signal.signal(signal.SIGTERM, sentinel_term)
        signal.signal(signal.SIGINT, sentinel_int)
        self.addCleanup(signal.signal, signal.SIGTERM, prev_sigterm)
        self.addCleanup(signal.signal, signal.SIGINT, prev_sigint)

        observed_normal: list[tuple[object, object]] = []

        def record_normal(_project: str) -> None:
            observed_normal.append((signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)))

        with (
            mock.patch.object(lib, "preflight_demo_ports_or_die"),
            mock.patch.object(lib, "docker_compose_run"),
            mock.patch.object(lib, "stop_demo_project", side_effect=record_normal),
        ):
            with lib.demo_databases("mysql"):
                pass

        self.assertEqual(observed_normal, [(signal.SIG_IGN, signal.SIG_IGN)])
        self.assertIs(signal.getsignal(signal.SIGTERM), sentinel_term)
        self.assertIs(signal.getsignal(signal.SIGINT), sentinel_int)

        observed_up_fail: list[tuple[object, object]] = []

        def record_up_fail(_project: str) -> None:
            observed_up_fail.append((signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)))

        with (
            mock.patch.object(lib, "preflight_demo_ports_or_die"),
            mock.patch.object(
                lib,
                "docker_compose_run",
                side_effect=subprocess.CalledProcessError(1, ["docker", "compose", "up"]),
            ),
            mock.patch.object(lib, "stop_demo_project", side_effect=record_up_fail),
        ):
            with self.assertRaises(subprocess.CalledProcessError):
                with lib.demo_databases("mysql"):
                    pass

        self.assertEqual(observed_up_fail, [(signal.SIG_IGN, signal.SIG_IGN)])
        self.assertIs(signal.getsignal(signal.SIGTERM), sentinel_term)
        self.assertIs(signal.getsignal(signal.SIGINT), sentinel_int)


    @unittest.skipIf(os.name == "nt", "POSIX signal test")
    def test_demo_databases_leaves_preexisting_project_containers_alone(self) -> None:
        prev_sigterm = signal.getsignal(signal.SIGTERM)
        prev_sigint = signal.getsignal(signal.SIGINT)
        self.addCleanup(signal.signal, signal.SIGTERM, prev_sigterm)
        self.addCleanup(signal.signal, signal.SIGINT, prev_sigint)
        self.mock_has_containers.return_value = True
        env = {"DBLOG_COMPOSE_PROJECT_NAME": "existing-user-stack"}
        env_without_keep = {
            k: v for k, v in os.environ.items() if k != "DBLOG_DEMO_KEEP_CONTAINERS"
        }
        env_without_keep.update(env)

        with (
            mock.patch.dict(os.environ, env_without_keep, clear=True),
            mock.patch.object(lib, "preflight_demo_ports_or_die"),
            mock.patch.object(lib, "_compose_up_demo_databases"),
            mock.patch.object(lib, "stop_demo_project") as mock_stop,
        ):
            with lib.demo_databases("mysql"):
                pass
        mock_stop.assert_not_called()
        self.mock_has_containers.assert_called_once_with("existing-user-stack")

        with (
            mock.patch.dict(os.environ, env_without_keep, clear=True),
            mock.patch.object(lib, "preflight_demo_ports_or_die"),
            mock.patch.object(
                lib,
                "_compose_up_demo_databases",
                side_effect=subprocess.CalledProcessError(1, ["docker", "compose", "up"]),
            ),
            mock.patch.object(lib, "stop_demo_project") as mock_stop_fail,
        ):
            with self.assertRaises(subprocess.CalledProcessError):
                with lib.demo_databases("mysql"):
                    pass
        mock_stop_fail.assert_not_called()

    def test_compose_up_and_down_do_not_remove_orphans(self) -> None:
        with mock.patch.object(lib, "_docker_compose_run_for_project") as mock_run:
            lib._compose_up_demo_databases("mysql")
            lib.stop_demo_project("some-project")
        for call in mock_run.call_args_list:
            self.assertNotIn("--remove-orphans", call.args)



class ProjectContainerOwnershipTests(unittest.TestCase):
    def test_project_has_containers_counts_stopped_containers(self) -> None:
        with mock.patch.object(
            lib, "_docker_compose_capture_for_project", side_effect=["abc123\n", "\n"]
        ) as mock_capture:
            self.assertTrue(lib._project_has_containers("p"))
            self.assertFalse(lib._project_has_containers("p"))
        mock_capture.assert_called_with("p", "ps", "--all", "--quiet", check=True)

    def test_project_has_containers_returns_false_for_empty_project(self) -> None:
        empty = subprocess.CompletedProcess(args=["docker"], returncode=0, stdout="", stderr="")
        with mock.patch.object(lib.subprocess, "run", return_value=empty) as mock_run:
            self.assertFalse(lib._project_has_containers("p"))
        self.assertTrue(mock_run.call_args.kwargs["check"])

    def test_project_has_containers_fails_closed_when_compose_ps_fails(self) -> None:
        failure = subprocess.CalledProcessError(
            1, ["docker", "compose", "ps"], output="", stderr="Cannot connect to the Docker daemon"
        )
        stderr = io.StringIO()
        with (
            mock.patch.object(lib.subprocess, "run", side_effect=failure),
            contextlib.redirect_stderr(stderr),
        ):
            with self.assertRaises(SystemExit) as ctx:
                lib._project_has_containers("p")
        self.assertEqual(ctx.exception.code, 1)
        self.assertIn("compose project 'p'", stderr.getvalue())
        self.assertIn("Cannot connect to the Docker daemon", stderr.getvalue())

    def test_demo_databases_does_not_tear_down_when_compose_ps_fails(self) -> None:
        failure = subprocess.CalledProcessError(1, ["docker", "compose", "ps"], output="", stderr="")
        with (
            mock.patch.object(lib, "preflight_demo_ports_or_die"),
            mock.patch.object(lib.subprocess, "run", side_effect=failure),
            mock.patch.object(lib, "_compose_up_demo_databases") as mock_up,
            mock.patch.object(lib, "stop_demo_project") as mock_stop,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(SystemExit):
                with lib.demo_databases("mysql"):
                    self.fail("demo body must not run when compose ps fails")
        mock_up.assert_not_called()
        mock_stop.assert_not_called()


class ControlPlanePortTests(unittest.TestCase):
    def test_choose_control_plane_port_rejects_invalid_env_values(self) -> None:
        invalid_values = [
            "0",
            "-1",
            "-42",
            "65536",
            "99999",
            "abc",
            "18086.5",
            "1_8086",
            "   ",
        ]
        for raw in invalid_values:
            with self.subTest(raw=raw):
                with mock.patch.dict(os.environ, {"DBLOG_CONTROL_PLANE_PORT": raw}):
                    with self.assertRaises(ValueError):
                        lib.choose_control_plane_port(18086)

    def test_choose_control_plane_port_rejects_invalid_default_port(self) -> None:
        env = os.environ.copy()
        env.pop("DBLOG_CONTROL_PLANE_PORT", None)
        for bad_default in (0, -1, 65536):
            with self.subTest(default_port=bad_default):
                with mock.patch.dict(os.environ, env, clear=True):
                    with self.assertRaises(ValueError):
                        lib.choose_control_plane_port(bad_default)

    def test_choose_control_plane_port_checks_port_has_listener(self) -> None:
        env = os.environ.copy()
        env.pop("DBLOG_CONTROL_PLANE_PORT", None)

        with (
            mock.patch.dict(os.environ, env, clear=True),
            mock.patch.object(lib, "port_is_available", return_value=True),
            mock.patch.object(lib, "port_has_listener", return_value=True),
            mock.patch.object(lib, "find_free_local_port", return_value=28086),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            chosen = lib.choose_control_plane_port(18086)
        self.assertEqual(chosen, 28086)

        with (
            mock.patch.dict(os.environ, {"DBLOG_CONTROL_PLANE_PORT": "18086"}),
            mock.patch.object(lib, "port_is_available", return_value=True),
            mock.patch.object(lib, "port_has_listener", return_value=True),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(SystemExit) as ctx:
                lib.choose_control_plane_port(18086)
        self.assertEqual(ctx.exception.code, 1)

    def test_find_free_local_port_skips_ports_with_active_listener(self) -> None:
        with mock.patch.object(lib, "port_has_listener", side_effect=[True, False]) as mock_listen:
            port = lib.find_free_local_port()
        self.assertTrue(1 <= port <= 65535)
        self.assertEqual(mock_listen.call_count, 2)


class RequestPollingAndDemoVerificationTests(unittest.TestCase):
    def test_wait_for_request_completed_polls_until_completed(self) -> None:
        responses = [
            _FakeHttpResponse(json.dumps({"requestId": "req-1", "state": "QUEUED"})),
            _FakeHttpResponse(json.dumps({"requestId": "req-1", "state": "ACTIVE"})),
            _FakeHttpResponse(json.dumps({"requestId": "req-1", "state": "COMPLETED"})),
        ]
        with (
            mock.patch.object(lib.urllib.request, "urlopen", side_effect=responses) as mock_open,
            mock.patch.object(lib.time, "sleep"),
        ):
            result = lib.wait_for_request_completed(18086, "req-1", timeout=30)

        self.assertEqual(result["state"], "COMPLETED")
        self.assertEqual(mock_open.call_count, 3)

    def test_wait_for_request_completed_raises_on_failed(self) -> None:
        failed_body = json.dumps(
            {
                "requestId": "req-fail",
                "state": "FAILED",
                "failureReason": "source unavailable",
            }
        )
        with (
            mock.patch.object(
                lib.urllib.request,
                "urlopen",
                return_value=_FakeHttpResponse(failed_body),
            ),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                lib.wait_for_request_completed(18086, "req-fail", timeout=30)

        self.assertIn("FAILED", str(ctx.exception))
        self.assertIn("source unavailable", str(ctx.exception))

    def test_wait_for_request_completed_raises_on_timeout(self) -> None:
        active_body = json.dumps({"requestId": "req-slow", "state": "ACTIVE"})
        monotonic_values = iter([0.0, 0.1, 10.0, 10.1])
        with (
            mock.patch.object(
                lib.urllib.request,
                "urlopen",
                side_effect=lambda *a, **kw: _FakeHttpResponse(active_body),
            ),
            mock.patch.object(lib.time, "monotonic", side_effect=lambda: next(monotonic_values)),
            mock.patch.object(lib.time, "sleep"),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(TimeoutError):
                lib.wait_for_request_completed(18086, "req-slow", timeout=5)

    def _run_mysql_to_postgres_scenario(
        self,
        *,
        request_state: str,
        initial_pg_rows: str,
        live_pg_rows: str,
        initial_mysql_rows: str = (
            "1\tseed-one\tPENDING\t2026-12-03 01:00:00\n"
            "2\tseed-two\tREADY\t2026-12-03 01:00:00\n"
        ),
        live_mysql_rows: str = (
            "1\tseed-one\tSYNCED\t2026-12-03 01:00:01\n"
            "3\tlive-three\tNEW\t2026-12-03 01:00:02\n"
        ),
        source_counts: tuple[str, str] = ("2", "2"),
    ) -> tuple[list[str], list[str]]:
        captured_args: list[str] = []
        polled_urls: list[str] = []
        live_phase = {"active": False}

        def fake_mysql_exec(sql: str) -> str:
            if "UPDATE sample_orders" in sql or "live-three" in sql:
                live_phase["active"] = True
                return ""
            if "SELECT COUNT(*)" in sql:
                return source_counts[1] if live_phase["active"] else source_counts[0]
            if "FROM sample_orders" in sql:
                return live_mysql_rows if live_phase["active"] else initial_mysql_rows
            return ""

        def fake_postgres_exec(sql: str) -> str:
            if "SELECT COUNT(*) FROM app.sample_orders WHERE id = 3" in sql:
                return "1" if live_phase["active"] else "0"
            if "SELECT COUNT(*) FROM app.sample_orders WHERE id = 2" in sql:
                return "0" if live_phase["active"] else "1"
            if "SELECT status FROM app.sample_orders WHERE id = 1" in sql:
                return "SYNCED" if live_phase["active"] else "PENDING"
            if "SELECT COUNT(*) FROM app.sample_orders" in sql:
                return "2"
            if "FROM app.sample_orders" in sql:
                return live_pg_rows if live_phase["active"] else initial_pg_rows
            return ""

        def fake_urlopen(req: object, timeout: float = 5) -> _FakeHttpResponse:
            url = req if isinstance(req, str) else getattr(req, "full_url", str(req))
            polled_urls.append(url)
            return _FakeHttpResponse(
                json.dumps(
                    {
                        "requestId": "req-m2p",
                        "state": request_state,
                        "failureReason": "dump boom" if request_state == "FAILED" else None,
                    }
                )
            )

        @contextlib.contextmanager
        def fake_demo_dbs(*services: str):
            yield

        @contextlib.contextmanager
        def fake_bg_runtime(log_file: pathlib.Path, bootrun_args: list[str]):
            captured_args.extend(bootrun_args)
            proc = mock.MagicMock(spec=subprocess.Popen)
            proc.poll.return_value = None
            yield proc

        with tempfile.TemporaryDirectory() as tmp:
            demo_dir = pathlib.Path(tmp)
            with (
                mock.patch.object(lib, "prepare_demo_dir", return_value=demo_dir),
                mock.patch.object(lib, "choose_control_plane_port", return_value=18086),
                mock.patch.object(lib, "demo_databases", side_effect=fake_demo_dbs),
                mock.patch.object(lib, "wait_for_demo_databases"),
                mock.patch.object(lib, "reset_mysql_sample_orders"),
                mock.patch.object(lib, "reset_postgres_app_sample_orders"),
                mock.patch.object(lib, "ensure_postgres_dblog_runtime_privileges"),
                mock.patch.object(lib, "background_runtime", side_effect=fake_bg_runtime),
                mock.patch.object(lib, "wait_for_http_endpoint"),
                mock.patch.object(
                    lib,
                    "submit_all_tables_request",
                    return_value=json.dumps(
                        {"accepted": True, "request": {"requestId": "req-m2p"}}
                    ),
                ),
                mock.patch.object(lib, "mysql_exec", side_effect=fake_mysql_exec),
                mock.patch.object(lib, "postgres_exec", side_effect=fake_postgres_exec),
                mock.patch.object(lib.urllib.request, "urlopen", side_effect=fake_urlopen),
                mock.patch.object(lib.time, "sleep"),
                contextlib.redirect_stdout(io.StringIO()),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                mysql_to_postgres.main()

        return captured_args, polled_urls

    def test_mysql_to_postgres_uses_dblog_credentials_and_verifies_completion_and_rows(
        self,
    ) -> None:
        captured_args, polled_urls = self._run_mysql_to_postgres_scenario(
            request_state="COMPLETED",
            initial_pg_rows=(
                "1|seed-one|PENDING|2026-12-03 01:00:00+00\n"
                "2|seed-two|READY|2026-12-03 01:00:00+00\n"
            ),
            live_pg_rows=(
                "1|seed-one|SYNCED|2026-12-03 01:00:01+00\n"
                "3|live-three|NEW|2026-12-03 01:00:02+00\n"
            ),
        )
        self.assertIn("--dblog.target.username=dblog", captured_args)
        self.assertIn("--dblog.target.password=dblog", captured_args)
        self.assertNotIn("--dblog.target.username=postgres", captured_args)
        self.assertNotIn("--dblog.target.password=postgres", captured_args)
        self.assertTrue(
            any(url.endswith("/api/v1/requests/req-m2p") for url in polled_urls),
            f"Expected polling /api/v1/requests/req-m2p, got {polled_urls}",
        )

    def test_mysql_to_postgres_fails_when_request_failed(self) -> None:
        with self.assertRaises(RuntimeError):
            self._run_mysql_to_postgres_scenario(
                request_state="FAILED",
                initial_pg_rows=(
                    "1|seed-one|PENDING|2026-12-03 01:00:00+00\n"
                    "2|seed-two|READY|2026-12-03 01:00:00+00\n"
                ),
                live_pg_rows=(
                    "1|seed-one|SYNCED|2026-12-03 01:00:01+00\n"
                    "3|live-three|NEW|2026-12-03 01:00:02+00\n"
                ),
            )

    def test_mysql_to_postgres_fails_on_corrupted_initial_or_live_rows(self) -> None:
        bad_initial_cases = [
            "1|WRONG-CUSTOMER|PENDING|2026-12-03 01:00:00+00\n2|seed-two|READY|2026-12-03 01:00:00+00\n",
            "1|seed-one|PENDING|\n2|seed-two|READY|2026-12-03 01:00:00+00\n",
        ]
        for bad_initial in bad_initial_cases:
            with self.subTest(bad_initial=bad_initial):
                ticks = {"t": 0.0}

                def ticking_monotonic() -> float:
                    ticks["t"] += 20.0
                    return ticks["t"]

                with mock.patch.object(lib.time, "monotonic", side_effect=ticking_monotonic):
                    with self.assertRaises((TimeoutError, RuntimeError, ValueError, SystemExit)):
                        self._run_mysql_to_postgres_scenario(
                            request_state="COMPLETED",
                            initial_pg_rows=bad_initial,
                            live_pg_rows=(
                                "1|seed-one|SYNCED|2026-12-03 01:00:01+00\n"
                                "3|live-three|NEW|2026-12-03 01:00:02+00\n"
                            ),
                        )

        bad_live_cases = [
            "1|seed-one|SYNCED|2026-12-03 01:00:01+00\n3|corrupted|NEW|2026-12-03 01:00:02+00\n",
            "1|seed-one|SYNCED|2026-12-03 01:00:01+00\n3|live-three|WRONG|2026-12-03 01:00:02+00\n",
            "1|seed-one|SYNCED|2026-12-03 01:00:01+00\n3|live-three|NEW|\n",
            (
                "1|seed-one|SYNCED|2026-12-03 01:00:01+00\n"
                "3|live-three|NEW|2026-12-03 01:00:02+00\n"
                "99|extra|EXTRA|2026-12-03 01:00:03+00\n"
            ),
        ]
        for bad_live in bad_live_cases:
            with self.subTest(bad_live=bad_live):
                ticks = {"t": 0.0}

                def ticking_monotonic() -> float:
                    ticks["t"] += 20.0
                    return ticks["t"]

                with mock.patch.object(lib.time, "monotonic", side_effect=ticking_monotonic):
                    with self.assertRaises((TimeoutError, RuntimeError, ValueError, SystemExit)):
                        self._run_mysql_to_postgres_scenario(
                            request_state="COMPLETED",
                            initial_pg_rows=(
                                "1|seed-one|PENDING|2026-12-03 01:00:00+00\n"
                                "2|seed-two|READY|2026-12-03 01:00:00+00\n"
                            ),
                            live_pg_rows=bad_live,
                        )

        ticks = {"t": 0.0}

        def parity_monotonic() -> float:
            ticks["t"] += 20.0
            return ticks["t"]

        with mock.patch.object(lib.time, "monotonic", side_effect=parity_monotonic):
            with self.assertRaises(TimeoutError):
                self._run_mysql_to_postgres_scenario(
                    request_state="COMPLETED",
                    initial_pg_rows=(
                        "1|seed-one|PENDING|2026-12-03 01:00:00+00\n"
                        "2|seed-two|READY|2026-12-03 01:00:00+00\n"
                    ),
                    live_pg_rows=(
                        "1|seed-one|SYNCED|2026-12-03 01:00:01+00\n"
                        "3|live-three|NEW|2026-12-03 01:00:02+00\n"
                    ),
                    source_counts=("2", "3"),
                )

    def _run_postgres_to_mysql_scenario(
        self,
        *,
        request_state: str,
        initial_mysql_rows: str,
        live_mysql_rows: str,
        initial_pg_rows: str = (
            "1|seed-pg-one|PENDING|2026-12-03 01:00:00.123456+00\n"
            "2|seed-pg-two|READY|2026-12-03 01:00:00.000000+00\n"
        ),
        live_pg_rows: str = (
            "1|seed-pg-one|SYNCED|2026-12-03 01:00:01.400000+00\n"
            "3|live-pg-three|NEW|2026-12-03 01:00:02.000000+00\n"
        ),
        source_counts: tuple[str, str] = ("2", "2"),
    ) -> list[str]:
        polled_urls: list[str] = []
        live_phase = {"active": False}

        def fake_postgres_exec(sql: str) -> str:
            if "UPDATE demo.sample_orders" in sql or "live-pg-three" in sql:
                live_phase["active"] = True
                return ""
            if "SELECT COUNT(*)" in sql:
                return source_counts[1] if live_phase["active"] else source_counts[0]
            if "FROM demo.sample_orders" in sql:
                return live_pg_rows if live_phase["active"] else initial_pg_rows
            return ""

        def fake_mysql_exec(sql: str) -> str:
            if "SELECT COUNT(*) FROM sample_orders WHERE id = 3" in sql:
                return "1" if live_phase["active"] else "0"
            if "SELECT COUNT(*) FROM sample_orders WHERE id = 2" in sql:
                return "0" if live_phase["active"] else "1"
            if "SELECT status FROM sample_orders WHERE id = 1" in sql:
                return "SYNCED" if live_phase["active"] else "PENDING"
            if "SELECT COUNT(*) FROM sample_orders" in sql:
                return "2"
            if "FROM sample_orders" in sql:
                return live_mysql_rows if live_phase["active"] else initial_mysql_rows
            return ""

        def fake_urlopen(req: object, timeout: float = 5) -> _FakeHttpResponse:
            url = req if isinstance(req, str) else getattr(req, "full_url", str(req))
            polled_urls.append(url)
            return _FakeHttpResponse(
                json.dumps(
                    {
                        "requestId": "req-p2m",
                        "state": request_state,
                        "failureReason": "pg dump failed" if request_state == "FAILED" else None,
                    }
                )
            )

        @contextlib.contextmanager
        def fake_demo_dbs(*services: str):
            yield

        @contextlib.contextmanager
        def fake_bg_runtime(log_file: pathlib.Path, bootrun_args: list[str]):
            proc = mock.MagicMock(spec=subprocess.Popen)
            proc.poll.return_value = None
            yield proc

        with tempfile.TemporaryDirectory() as tmp:
            demo_dir = pathlib.Path(tmp)
            with (
                mock.patch.object(lib, "prepare_demo_dir", return_value=demo_dir),
                mock.patch.object(lib, "choose_control_plane_port", return_value=18087),
                mock.patch.object(lib, "demo_databases", side_effect=fake_demo_dbs),
                mock.patch.object(lib, "wait_for_demo_databases"),
                mock.patch.object(lib, "reset_postgres_replication_resources"),
                mock.patch.object(lib, "ensure_postgres_dblog_runtime_privileges"),
                mock.patch.object(lib, "reset_postgres_demo_sample_orders"),
                mock.patch.object(lib, "ensure_postgres_demo_replica_identity_full"),
                mock.patch.object(lib, "reset_mysql_demo_sample_orders"),
                mock.patch.object(lib, "background_runtime", side_effect=fake_bg_runtime),
                mock.patch.object(lib, "wait_for_http_endpoint"),
                mock.patch.object(
                    lib,
                    "submit_all_tables_request",
                    return_value=json.dumps(
                        {"accepted": True, "request": {"requestId": "req-p2m"}}
                    ),
                ),
                mock.patch.object(lib, "postgres_exec", side_effect=fake_postgres_exec),
                mock.patch.object(lib, "mysql_exec", side_effect=fake_mysql_exec),
                mock.patch.object(lib.urllib.request, "urlopen", side_effect=fake_urlopen),
                mock.patch.object(lib.time, "sleep"),
                contextlib.redirect_stdout(io.StringIO()),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                postgres_to_mysql.main()

        return polled_urls

    def test_postgres_to_mysql_verifies_request_completion_and_rows(self) -> None:
        polled_urls = self._run_postgres_to_mysql_scenario(
            request_state="COMPLETED",
            initial_mysql_rows=(
                "1\tseed-pg-one\tPENDING\t2026-12-03 01:00:00\n"
                "2\tseed-pg-two\tREADY\t2026-12-03 01:00:00\n"
            ),
            live_mysql_rows=(
                "1\tseed-pg-one\tSYNCED\t2026-12-03 01:00:01\n"
                "3\tlive-pg-three\tNEW\t2026-12-03 01:00:02\n"
            ),
        )
        self.assertTrue(
            any(url.endswith("/api/v1/requests/req-p2m") for url in polled_urls),
            f"Expected polling /api/v1/requests/req-p2m, got {polled_urls}",
        )

    def test_postgres_to_mysql_fails_on_failed_request_or_null_updated_at(self) -> None:
        with self.assertRaises(RuntimeError):
            self._run_postgres_to_mysql_scenario(
                request_state="FAILED",
                initial_mysql_rows=(
                    "1\tseed-pg-one\tPENDING\t2026-12-03 01:00:00\n"
                    "2\tseed-pg-two\tREADY\t2026-12-03 01:00:00\n"
                ),
                live_mysql_rows=(
                    "1\tseed-pg-one\tSYNCED\t2026-12-03 01:00:01\n"
                    "3\tlive-pg-three\tNEW\t2026-12-03 01:00:02\n"
                ),
            )

        ticks = {"t": 0.0}

        def ticking_monotonic() -> float:
            ticks["t"] += 20.0
            return ticks["t"]

        with mock.patch.object(lib.time, "monotonic", side_effect=ticking_monotonic):
            with self.assertRaises((TimeoutError, RuntimeError, ValueError, SystemExit)):
                self._run_postgres_to_mysql_scenario(
                    request_state="COMPLETED",
                    initial_mysql_rows=(
                        "1\tseed-pg-one\tPENDING\t2026-12-03 01:00:00\n"
                        "2\tseed-pg-two\tREADY\t2026-12-03 01:00:00\n"
                    ),
                    live_mysql_rows=(
                        "1\tseed-pg-one\tSYNCED\tNULL\n"
                        "3\tlive-pg-three\tNEW\t2026-12-03 01:00:02\n"
                    ),
                )

    def _run_mysql_to_ndjson_with_events(self, raw_ndjson: str) -> None:
        @contextlib.contextmanager
        def fake_demo_dbs(*services: str):
            yield

        @contextlib.contextmanager
        def fake_bg_runtime(log_file: pathlib.Path, bootrun_args: list[str]):
            proc = mock.MagicMock(spec=subprocess.Popen)
            proc.poll.return_value = None
            yield proc

        with tempfile.TemporaryDirectory() as tmp:
            demo_dir = pathlib.Path(tmp)
            event_file = demo_dir / "events.ndjson"

            def fake_mysql_exec(sql: str) -> str:
                if "DELETE FROM sample_orders WHERE id=2" in sql and event_file.parent.exists():
                    event_file.write_text(raw_ndjson, encoding="utf-8")
                return ""

            with (
                mock.patch.object(lib, "prepare_demo_dir", return_value=demo_dir),
                mock.patch.object(lib, "choose_control_plane_port", return_value=18085),
                mock.patch.object(lib, "demo_databases", side_effect=fake_demo_dbs),
                mock.patch.object(lib, "wait_for_demo_databases"),
                mock.patch.object(lib, "reset_mysql_sample_orders"),
                mock.patch.object(lib, "background_runtime", side_effect=fake_bg_runtime),
                mock.patch.object(lib, "wait_for_http_endpoint"),
                mock.patch.object(lib, "mysql_exec", side_effect=fake_mysql_exec),
                mock.patch.object(lib.time, "sleep"),
                contextlib.redirect_stdout(io.StringIO()),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                mysql_to_ndjson.main()

    def test_mysql_to_ndjson_verifies_exact_ops_fields_and_rejects_seed_row(self) -> None:
        valid_events = [
            {
                "tableId": {
                    "databaseName": "mysql_ndjson_demo",
                    "schemaName": "app",
                    "tableName": "sample_orders",
                    "displayName": "mysql_ndjson_demo.app.sample_orders",
                },
                "operationType": "INSERT",
                "captureOrigin": "LOG",
                "primaryKey": {"id": 2},
                "beforeRow": None,
                "afterRow": {
                    "id": 2,
                    "customer_name": "alice-demo",
                    "status": "NEW",
                    "updated_at": "2026-12-03T01:00:00Z",
                },
            },
            {
                "tableId": {
                    "databaseName": "mysql_ndjson_demo",
                    "schemaName": "app",
                    "tableName": "sample_orders",
                    "displayName": "mysql_ndjson_demo.app.sample_orders",
                },
                "operationType": "UPDATE",
                "captureOrigin": "LOG",
                "primaryKey": {"id": 2},
                "beforeRow": {
                    "id": 2,
                    "customer_name": "alice-demo",
                    "status": "NEW",
                    "updated_at": "2026-12-03T01:00:00Z",
                },
                "afterRow": {
                    "id": 2,
                    "customer_name": "alice-demo",
                    "status": "SHIPPED",
                    "updated_at": "2026-12-03T01:00:01Z",
                },
            },
            {
                "tableId": {
                    "databaseName": "mysql_ndjson_demo",
                    "schemaName": "app",
                    "tableName": "sample_orders",
                    "displayName": "mysql_ndjson_demo.app.sample_orders",
                },
                "operationType": "DELETE",
                "captureOrigin": "LOG",
                "primaryKey": {"id": 2},
                "beforeRow": {
                    "id": 2,
                    "customer_name": "alice-demo",
                    "status": "SHIPPED",
                    "updated_at": "2026-12-03T01:00:01Z",
                },
                "afterRow": None,
            },
        ]
        self._run_mysql_to_ndjson_with_events(
            "\n".join(json.dumps(e) for e in valid_events) + "\n"
        )

        # Case 1: garbage non-JSON lines must fail
        with self.assertRaises((ValueError, RuntimeError, json.JSONDecodeError)):
            self._run_mysql_to_ndjson_with_events("not-json-1\nnot-json-2\nnot-json-3\n")

        # Case 2: seed row id=1 emitted must fail
        seed_event = {
            "tableId": {"tableName": "sample_orders"},
            "operationType": "INSERT",
            "primaryKey": {"id": 1},
            "beforeRow": None,
            "afterRow": {
                "id": 1,
                "customer_name": "seed-ndjson",
                "status": "PENDING",
            },
        }
        with self.assertRaises((ValueError, RuntimeError)):
            self._run_mysql_to_ndjson_with_events(
                "\n".join(json.dumps(e) for e in [seed_event, *valid_events]) + "\n"
            )

        # Case 3: wrong status on UPDATE must fail
        wrong_update = [dict(valid_events[0]), dict(valid_events[1]), dict(valid_events[2])]
        wrong_update[1] = {
            **valid_events[1],
            "afterRow": {
                "id": 2,
                "customer_name": "alice-demo",
                "status": "NEW",
            },
        }
        with self.assertRaises((ValueError, RuntimeError)):
            self._run_mysql_to_ndjson_with_events(
                "\n".join(json.dumps(e) for e in wrong_update) + "\n"
            )

    def test_mysql_to_ndjson_requires_table_id_log_origin_and_update_before_row(self) -> None:
        base_events = [
            {
                "tableId": {
                    "databaseName": "mysql_ndjson_demo",
                    "schemaName": "app",
                    "tableName": "sample_orders",
                    "displayName": "mysql_ndjson_demo.app.sample_orders",
                },
                "operationType": "INSERT",
                "captureOrigin": "LOG",
                "primaryKey": {"id": 2},
                "beforeRow": None,
                "afterRow": {
                    "id": 2,
                    "customer_name": "alice-demo",
                    "status": "NEW",
                    "updated_at": "2026-12-03T01:00:00Z",
                },
            },
            {
                "tableId": {
                    "databaseName": "mysql_ndjson_demo",
                    "schemaName": "app",
                    "tableName": "sample_orders",
                    "displayName": "mysql_ndjson_demo.app.sample_orders",
                },
                "operationType": "UPDATE",
                "captureOrigin": "LOG",
                "primaryKey": {"id": 2},
                "beforeRow": {
                    "id": 2,
                    "customer_name": "alice-demo",
                    "status": "NEW",
                    "updated_at": "2026-12-03T01:00:00Z",
                },
                "afterRow": {
                    "id": 2,
                    "customer_name": "alice-demo",
                    "status": "SHIPPED",
                    "updated_at": "2026-12-03T01:00:01Z",
                },
            },
            {
                "tableId": {
                    "databaseName": "mysql_ndjson_demo",
                    "schemaName": "app",
                    "tableName": "sample_orders",
                    "displayName": "mysql_ndjson_demo.app.sample_orders",
                },
                "operationType": "DELETE",
                "captureOrigin": "LOG",
                "primaryKey": {"id": 2},
                "beforeRow": {
                    "id": 2,
                    "customer_name": "alice-demo",
                    "status": "SHIPPED",
                    "updated_at": "2026-12-03T01:00:01Z",
                },
                "afterRow": None,
            },
        ]

        invalid_mutations = [
            ("missing_table_id", 0, lambda ev: {k: v for k, v in ev.items() if k != "tableId"}),
            (
                "wrong_database_name_table_id",
                0,
                lambda ev: {
                    **ev,
                    "tableId": {
                        "databaseName": "app",
                        "schemaName": "app",
                        "tableName": "sample_orders",
                    },
                },
            ),
            (
                "wrong_schema_table_id",
                0,
                lambda ev: {
                    **ev,
                    "tableId": {
                        "databaseName": "mysql_ndjson_demo",
                        "schemaName": "other",
                        "tableName": "sample_orders",
                    },
                },
            ),
            ("missing_capture_origin", 0, lambda ev: {k: v for k, v in ev.items() if k != "captureOrigin"}),
            ("select_capture_origin", 1, lambda ev: {**ev, "captureOrigin": "SELECT"}),
            ("null_update_before_row", 1, lambda ev: {**ev, "beforeRow": None}),
        ]

        with tempfile.TemporaryDirectory() as tmp:
            for label, target_idx, mutate in invalid_mutations:
                with self.subTest(case=label):
                    mutated = [dict(ev) for ev in base_events]
                    mutated[target_idx] = mutate(mutated[target_idx])
                    event_file = pathlib.Path(tmp) / f"{label}.ndjson"
                    event_file.write_text(
                        "\n".join(json.dumps(ev) for ev in mutated) + "\n",
                        encoding="utf-8",
                    )
                    with self.assertRaises(ValueError):
                        mysql_to_ndjson.verify_ndjson_events(event_file)

    def test_validate_sample_orders_rows_compares_normalized_utc_timestamps(self) -> None:
        expected = [
            (1, "seed-one", "PENDING"),
            (2, "seed-two", "READY"),
        ]
        mysql_source = (
            "1\tseed-one\tPENDING\t2026-12-03 01:00:00\n"
            "2\tseed-two\tREADY\t2026-12-03 01:00:05\n"
        )
        pg_target_equivalent_offset = (
            "1|seed-one|PENDING|2026-12-03 09:00:00+08\n"
            "2|seed-two|READY|2026-12-03 01:00:05+00\n"
        )
        verified = lib.validate_sample_orders_rows(
            pg_target_equivalent_offset,
            expected,
            delimiter="|",
            source_raw=mysql_source,
            source_delimiter="\t",
        )
        self.assertEqual(len(verified), 2)

        pg_target_shifted = (
            "1|seed-one|PENDING|2026-12-03 09:00:00+00\n"
            "2|seed-two|READY|2026-12-03 01:00:05+00\n"
        )
        with self.assertRaises(ValueError):
            lib.validate_sample_orders_rows(
                pg_target_shifted,
                expected,
                delimiter="|",
                source_raw=mysql_source,
                source_delimiter="\t",
            )

        garbage_ts = (
            "1|seed-one|PENDING|not-a-timestamp\n"
            "2|seed-two|READY|2026-12-03 01:00:05+00\n"
        )
        with self.assertRaises(ValueError):
            lib.validate_sample_orders_rows(garbage_ts, expected, delimiter="|")

        pg_source_subsec = (
            "1|seed-one|PENDING|2026-12-03 01:00:00.654321+00\n"
            "2|seed-two|READY|2026-12-03 01:00:05.000000+00\n"
        )
        mysql_target_rounded = (
            "1\tseed-one\tPENDING\t2026-12-03 01:00:01\n"
            "2\tseed-two\tREADY\t2026-12-03 01:00:05\n"
        )
        verified_rounded = lib.validate_sample_orders_rows(
            mysql_target_rounded,
            expected,
            delimiter="\t",
            source_raw=pg_source_subsec,
            source_delimiter="|",
            allow_second_rounding=True,
        )
        self.assertEqual(len(verified_rounded), 2)

        mysql_target_drifted = (
            "1\tseed-one\tPENDING\t2026-12-03 01:00:02\n"
            "2\tseed-two\tREADY\t2026-12-03 01:00:05\n"
        )
        with self.assertRaises(ValueError):
            lib.validate_sample_orders_rows(
                mysql_target_drifted,
                expected,
                delimiter="\t",
                source_raw=pg_source_subsec,
                source_delimiter="|",
                allow_second_rounding=True,
            )

    def test_relational_demos_fail_on_target_timestamp_drift(self) -> None:
        ticks = {"t": 0.0}

        def ticking_monotonic() -> float:
            ticks["t"] += 20.0
            return ticks["t"]

        with mock.patch.object(lib.time, "monotonic", side_effect=ticking_monotonic):
            with self.assertRaises(TimeoutError):
                self._run_mysql_to_postgres_scenario(
                    request_state="COMPLETED",
                    initial_pg_rows=(
                        "1|seed-one|PENDING|2026-12-03 09:00:00+00\n"
                        "2|seed-two|READY|2026-12-03 01:00:00+00\n"
                    ),
                    live_pg_rows=(
                        "1|seed-one|SYNCED|2026-12-03 01:00:01+00\n"
                        "3|live-three|NEW|2026-12-03 01:00:02+00\n"
                    ),
                )

        ticks["t"] = 0.0
        with mock.patch.object(lib.time, "monotonic", side_effect=ticking_monotonic):
            with self.assertRaises(TimeoutError):
                self._run_postgres_to_mysql_scenario(
                    request_state="COMPLETED",
                    initial_mysql_rows=(
                        "1\tseed-pg-one\tPENDING\t2026-12-03 01:00:00\n"
                        "2\tseed-pg-two\tREADY\t2026-12-03 01:00:00\n"
                    ),
                    live_mysql_rows=(
                        "1\tseed-pg-one\tSYNCED\t2026-12-03 09:00:01\n"
                        "3\tlive-pg-three\tNEW\t2026-12-03 01:00:02\n"
                    ),
                )


@unittest.skipIf(os.name == "nt", "POSIX bash script test")
class BuildHeroGifScriptTests(unittest.TestCase):
    def test_build_hero_gif_does_not_leak_temp_files_on_success_or_failure(self) -> None:
        script_src = REPO_ROOT / "ops" / "tap-tui" / "docs" / "img" / "build_hero_gif.sh"
        self.assertTrue(script_src.exists())
        real_mktemp = shutil.which("mktemp")
        self.assertIsNotNone(real_mktemp)
        assert real_mktemp is not None

        with tempfile.TemporaryDirectory() as tmp:
            work_dir = pathlib.Path(tmp) / "work"
            bin_dir = pathlib.Path(tmp) / "bin"
            tmpdir_ok = pathlib.Path(tmp) / "tmpdir_ok"
            tmpdir_fail = pathlib.Path(tmp) / "tmpdir_fail"
            mktemp_log_ok = pathlib.Path(tmp) / "mktemp_ok.log"
            mktemp_log_fail = pathlib.Path(tmp) / "mktemp_fail.log"
            for d in (work_dir, bin_dir, tmpdir_ok, tmpdir_fail):
                d.mkdir()

            script_copy = work_dir / "build_hero_gif.sh"
            shutil.copy2(script_src, script_copy)
            (work_dir / "hero.webm").write_bytes(b"fake-webm")

            mktemp_spy = bin_dir / "mktemp"
            mktemp_spy.write_text(
                "#!/usr/bin/env bash\n"
                "set -euo pipefail\n"
                f'created="$({shlex.quote(real_mktemp)} "$@")"\n'
                'printf "%s\\n" "$created" >> "$MKTEMP_SPY_LOG"\n'
                'printf "%s\\n" "$created"\n',
                encoding="utf-8",
            )
            mktemp_spy.chmod(mktemp_spy.stat().st_mode | stat.S_IXUSR)

            fake_ffmpeg = bin_dir / "ffmpeg"
            fake_ffmpeg.write_text(
                "#!/usr/bin/env bash\n"
                "set -euo pipefail\n"
                'if [[ "${FAKE_FFMPEG_FAIL:-0}" == "1" ]]; then exit 1; fi\n'
                'out="${@: -1}"\n'
                'printf "fake" > "$out"\n',
                encoding="utf-8",
            )
            fake_ffmpeg.chmod(fake_ffmpeg.stat().st_mode | stat.S_IXUSR)

            fake_gifsicle = bin_dir / "gifsicle"
            fake_gifsicle.write_text(
                "#!/usr/bin/env bash\n"
                "set -euo pipefail\n"
                'out="${@: -1}"\n'
                'printf "gif" > "$out"\n',
                encoding="utf-8",
            )
            fake_gifsicle.chmod(fake_gifsicle.stat().st_mode | stat.S_IXUSR)

            def cleanup_recorded_paths(log_path: pathlib.Path) -> None:
                if not log_path.exists():
                    return
                for raw in log_path.read_text(encoding="utf-8").splitlines():
                    p = pathlib.Path(raw.strip())
                    if p.is_dir():
                        shutil.rmtree(p, ignore_errors=True)
                    elif p.exists():
                        p.unlink(missing_ok=True)

            base_env = os.environ.copy()
            base_env["PATH"] = f"{bin_dir}:{base_env.get('PATH', '')}"

            env_ok = {
                **base_env,
                "TMPDIR": str(tmpdir_ok),
                "MKTEMP_SPY_LOG": str(mktemp_log_ok),
            }
            res_ok = subprocess.run(
                ["bash", str(script_copy)],
                env=env_ok,
                capture_output=True,
                text=True,
            )
            try:
                self.assertEqual(res_ok.returncode, 0, res_ok.stderr)
                self.assertTrue((work_dir / "hero.gif").exists())
                created_ok = [
                    pathlib.Path(line.strip())
                    for line in mktemp_log_ok.read_text(encoding="utf-8").splitlines()
                    if line.strip()
                ]
                self.assertTrue(created_ok, "expected script to invoke mktemp")
                leaked_ok = [p for p in created_ok if p.exists()]
                self.assertEqual(leaked_ok, [], f"Leaked mktemp paths on success: {leaked_ok}")
                self.assertEqual(
                    list(tmpdir_ok.iterdir()),
                    [],
                    f"Leaked temp entries on success: {list(tmpdir_ok.iterdir())}",
                )
            finally:
                cleanup_recorded_paths(mktemp_log_ok)

            env_fail = {
                **base_env,
                "TMPDIR": str(tmpdir_fail),
                "MKTEMP_SPY_LOG": str(mktemp_log_fail),
                "FAKE_FFMPEG_FAIL": "1",
            }
            res_fail = subprocess.run(
                ["bash", str(script_copy)],
                env=env_fail,
                capture_output=True,
                text=True,
            )
            try:
                self.assertNotEqual(res_fail.returncode, 0)
                created_fail = [
                    pathlib.Path(line.strip())
                    for line in mktemp_log_fail.read_text(encoding="utf-8").splitlines()
                    if line.strip()
                ]
                self.assertTrue(created_fail, "expected script to invoke mktemp")
                leaked_fail = [p for p in created_fail if p.exists()]
                self.assertEqual(leaked_fail, [], f"Leaked mktemp paths on failure: {leaked_fail}")
                self.assertEqual(
                    list(tmpdir_fail.iterdir()),
                    [],
                    f"Leaked temp entries on failure: {list(tmpdir_fail.iterdir())}",
                )
            finally:
                cleanup_recorded_paths(mktemp_log_fail)


if __name__ == "__main__":
    unittest.main()
