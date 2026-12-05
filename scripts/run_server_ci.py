#!/home/nonebot-shared-venv/bin/python
"""Run committed code in an owned, disposable server checkout (Linux only)."""
from __future__ import annotations

import argparse
import ast
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import signal
import stat
import subprocess
import sys
import time
import traceback
from uuid import uuid4
import zipfile


ROOT = Path("/home/test")
PYTHON = "/home/nonebot-shared-venv/bin/python"
CGROUP = None
OWNER = "xiuxian-server-ci-v1"
RESOURCE_MODULE = "nonebot_plugin_xiuxian_2/infrastructure/filesystem/game_resources.py"
FONT = "font/SarasaMonoSC-Bold.ttf"
QUICK_TESTS = ("tests/test_server_ci.py",)
PYTEST_BATCH_MODULES = 12
RESOURCE_SMOKE = """
import os
from pathlib import Path
from PIL import ImageFont
data = Path(os.environ['XIUXIAN_DATA_DIR'])
font = ImageFont.truetype(str(data / 'font/SarasaMonoSC-Bold.ttf'), 24)
assert font.getbbox('修仙 CI')[2] > 0
print('resource font loaded:', font.getname())
"""


class Interrupted(Exception):
    def __init__(self, signum):
        self.signum = signum
        super().__init__(f"interrupted by signal {signum}")


def atomic_json(path, value):
    temporary = path.with_suffix(".new")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


@contextmanager
def lock(path, seconds=600):
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise RuntimeError(f"lock is not a regular file: {path}")
        deadline = time.monotonic() + seconds
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"lock is busy: {path}")
                time.sleep(0.2)
        yield
    finally:
        os.close(descriptor)


def resource_snapshot():
    available = next(int(line.split()[1]) * 1024 for line in Path("/proc/meminfo").read_text().splitlines()
                     if line.startswith("MemAvailable:"))
    result = {"MemAvailable": available}
    for name in ("memory.current", "memory.events", "memory.swap.current", "cpu.stat"):
        result[name] = (CGROUP / name).read_text().strip()
    return result


def validate_validation_cgroup(environ=None, proc_cgroup_text=None, cgroup_root=Path("/sys/fs/cgroup")):
    environ = os.environ if environ is None else environ
    if environ.get("XIUXIAN_VALIDATION_SUPERVISED") != "1":
        raise RuntimeError("server CI must run under the bounded validation entry")
    configured = Path(environ.get("XIUXIAN_VALIDATION_CGROUP", ""))
    proc_cgroup_text = Path("/proc/self/cgroup").read_text() if proc_cgroup_text is None else proc_cgroup_text
    relative = next((line[3:] for line in proc_cgroup_text.splitlines() if line.startswith("0::")), "")
    if not relative.startswith("/system.slice/xiuxian-validation-") or not relative.endswith(".service"):
        raise RuntimeError("server CI requires its own transient validation service cgroup")
    expected = cgroup_root / relative.lstrip("/")
    if configured.resolve() != expected.resolve():
        raise RuntimeError("configured validation cgroup does not contain this process")

    controls = {name: (expected / name).read_text().strip() for name in
                ("cpu.max", "memory.high", "memory.max", "memory.swap.max", "pids.max")}
    quota, period = (int(value) for value in controls["cpu.max"].split())
    high, maximum, swap, pids = (int(controls[name]) for name in
                                 ("memory.high", "memory.max", "memory.swap.max", "pids.max"))
    if (period <= 0 or quota > period or high > 768 * 1024**2 or maximum > 1024**3
            or swap != 0 or pids > 128):
        raise RuntimeError(f"validation cgroup exceeds the approved limits: {controls}")
    for name in ("memory.current", "memory.stat", "memory.events", "memory.reclaim", "memory.swap.current"):
        if not (expected / name).is_file():
            raise RuntimeError(f"validation cgroup is missing {name}")
    return expected


def resource_url(source):
    function = next(node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef)
                    and node.name == "download_xiuxian_data")
    assignment = next(node for node in function.body if isinstance(node, ast.Assign)
                      and any(isinstance(target, ast.Name) and target.id == "XIUXIAN_ZIP_URL"
                              for target in node.targets))
    url = ast.literal_eval(assignment.value)
    if not isinstance(url, str) or not url.startswith("https://github.com/") or not url.endswith(".zip"):
        raise ValueError("invalid authoritative resource URL")
    return url


def resource_proxy(source):
    method = next(node for node in ast.walk(ast.parse(source)) if isinstance(node, ast.FunctionDef)
                  and node.name == "get_proxy_list")
    assignment = next(node for node in method.body if isinstance(node, ast.Assign)
                      and any(isinstance(target, ast.Name) and target.id == "proxies" for target in node.targets))
    proxy = ast.literal_eval(assignment.value)[0]["url"]
    if not isinstance(proxy, str) or not proxy.startswith("https://") or not proxy.endswith("/"):
        raise ValueError("invalid repository download proxy")
    return proxy


def validate_archive(path):
    if path.is_symlink() or not path.is_file():
        raise ValueError("resource cache must be a regular file")
    with zipfile.ZipFile(path) as archive:
        members = archive.infolist()
        if len(members) > 20000 or sum(info.file_size for info in members) > 1024**3:
            raise ValueError("resource archive exceeds limits")
        names = set()
        for info in members:
            name = PurePosixPath(info.filename)
            mode = info.external_attr >> 16
            if (name.is_absolute() or ".." in name.parts or "\\" in info.filename
                    or not name.parts or ":" in name.parts[0]
                    or stat.S_IFMT(mode) not in (0, stat.S_IFREG, stat.S_IFDIR)):
                raise ValueError(f"unsafe resource member: {info.filename}")
            if info.filename in names:
                raise ValueError("duplicate resource member")
            names.add(info.filename)
        if FONT not in names or archive.getinfo(FONT).file_size < 1024:
            raise ValueError("resource archive is missing the required font")
        if archive.testzip() is not None:
            raise ValueError("resource archive CRC mismatch")
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return {"sha256": digest.hexdigest(), "size": path.stat().st_size, "members": len(members)}


def process_identity(pid):
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return {"pid": pid, "start": fields[19], "cgroup": Path(f"/proc/{pid}/cgroup").read_text()}
    except FileNotFoundError:
        return None


def group_members(pid):
    members = []
    for path in Path("/proc").glob("[0-9]*/stat"):
        try:
            fields = path.read_text().rsplit(")", 1)[1].split()
            if int(fields[2]) == pid and fields[0] != "Z":
                members.append((int(path.parent.name), int(fields[3])))
        except (FileNotFoundError, ProcessLookupError):
            pass
    return members


def terminate_group(pid):
    members = group_members(pid)
    for member, session in members:
        identity = process_identity(member)
        if identity and (session != pid or identity["cgroup"] != Path("/proc/self/cgroup").read_text()):
            raise RuntimeError("owned process group changed session/cgroup; refusing termination")
    try:
        os.killpg(pid, signal.SIGTERM)
        time.sleep(0.2)
    except ProcessLookupError:
        return
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        return
    deadline = time.monotonic() + 5
    while group_members(pid):
        if time.monotonic() >= deadline:
            raise RuntimeError("owned process group did not exit; preserving workspace")
        time.sleep(0.02)


def release_file_cache(path):
    """Drop reproducible copies from this cgroup's page cache, without deleting them."""
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
        os.posix_fadvise(descriptor, 0, 0, os.POSIX_FADV_DONTNEED)
    finally:
        os.close(descriptor)


class ServerCI:
    def __init__(self, root=ROOT):
        self.root = root
        self.work = root / "xiuxian"
        self.ticket = root / ".xiuxian-ci-owner.json"
        self.cache = root / "data.zip"
        self.run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ-") + uuid4().hex[:8]
        self.logs = root / "results" / self.run_id
        self.report = {"run_id": self.run_id, "status": "preparing", "steps": []}
        self.ownership = None
        self.collect_frameworks = ("pytest", "unittest")

    def initialize(self):
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.root.is_symlink() or self.root.resolve() != self.root:
            raise RuntimeError("CI root must not contain symlinks")
        if (self.root / "results").is_symlink():
            raise RuntimeError("CI results must not be a symlink")
        self.logs.mkdir(mode=0o700, parents=True)

    def cleanup(self):
        if not self.ticket.exists():
            if self.work.exists() or self.work.is_symlink():
                raise RuntimeError("refusing unowned workspace")
            return
        if self.ticket.is_symlink():
            raise RuntimeError("ownership ticket must not be a symlink")
        owner = json.loads(self.ticket.read_text())
        if owner.get("owner") != OWNER or owner.get("path") != str(self.work):
            raise RuntimeError("workspace ownership mismatch")
        child = owner.get("child")
        if child and (process_identity(child["pid"]) == child or group_members(child["pid"])):
            if (child["cgroup"] != Path("/proc/self/cgroup").read_text()
                    or process_identity(child["pid"]) not in (None, child)):
                raise RuntimeError("orphan child changed cgroup; refusing cleanup")
            terminate_group(child["pid"])
        if self.work.is_symlink():
            raise RuntimeError("refusing symlink workspace")
        if self.work.exists():
            current = self.work.stat()
            if [current.st_dev, current.st_ino] != owner.get("identity") or self.work.is_mount():
                raise RuntimeError("workspace inode changed; refusing cleanup")
            shutil.rmtree(self.work)
        self.ticket.unlink()
        if owner.get("run_id") != self.run_id:
            self.report["recovered_workspace"] = owner.get("run_id")

    def create_workspace(self):
        self.work.mkdir(mode=0o700)
        current = self.work.stat()
        self.ownership = {"owner": OWNER, "run_id": self.run_id, "path": str(self.work),
                          "identity": [current.st_dev, current.st_ino]}
        atomic_json(self.ticket, self.ownership)

    def preflight(self):
        # Checkout/compile copies are disposable. Release their file pages before
        # measuring the next phase; never reclaim another tree or raise limits.
        if CGROUP is not None and self.ownership and int((CGROUP / "memory.current").read_text()) > 650 * 1024**2:
            for directory, _, files in os.walk(self.work):
                for name in files:
                    path = Path(directory) / name
                    if not path.is_symlink() and path.is_file():
                        release_file_cache(path)
        self.report.setdefault("resources", []).append(resource_snapshot())

    def run(self, name, command, *, cwd=None, env=None, timeout=1800):
        self.preflight()
        entry = {"name": name, "command": command, "status": "running"}
        self.report["steps"].append(entry)
        atomic_json(self.logs / "result.json", self.report)
        print(f"{name}: running; log={self.logs / (name + '.log')}", flush=True)
        process = None
        try:
            with (self.logs / (name + ".log")).open("w") as output:
                process = subprocess.Popen(command, cwd=cwd, env=env, stdout=output,
                                           stderr=subprocess.STDOUT, start_new_session=True)
                if self.ownership:
                    self.ownership["child"] = process_identity(process.pid)
                    atomic_json(self.ticket, self.ownership)
                code = process.wait(timeout=timeout)
                entry.update(returncode=code, status="success" if code == 0 else "failure")
                if code:
                    raise subprocess.CalledProcessError(code, command)
        except BaseException as exc:
            entry["status"] = "interrupted" if isinstance(exc, Interrupted) else "failure"
            raise
        finally:
            if process:
                terminate_group(process.pid)
                process.wait()
            if name in {"clone", "fetch"}:
                for path in (self.work / ".git" / "objects" / "pack").glob("*"):
                    if path.is_file() and not path.is_symlink():
                        release_file_cache(path)
            if self.ownership:
                self.ownership.pop("child", None)
                atomic_json(self.ticket, self.ownership)

    def ensure_cache(self, url, proxy=None):
        self.preflight()
        metadata_path = self.root / "data.zip.json"
        if self.cache.is_symlink() or metadata_path.is_symlink():
            raise RuntimeError("refusing symlink cache")
        if self.cache.exists():
            evidence = validate_archive(self.cache)
            release_file_cache(self.cache)
            metadata = {}
            if metadata_path.exists():
                metadata = json.loads(metadata_path.read_text())
                if metadata.get("url") != url or metadata.get("sha256") != evidence["sha256"]:
                    raise ValueError("resource cache provenance/digest mismatch; inspect cache before replacing")
            provenance = {"url": url, "transport_url": metadata.get("transport_url"), **evidence}
            atomic_json(metadata_path, provenance)
            return {**provenance, "cached": True}
        partial = self.work / "data.zip.part"
        if partial.is_symlink():
            raise RuntimeError("refusing symlink partial cache")
        partial.unlink(missing_ok=True)
        try:
            transport = url
            options = ["curl", "--fail", "--location", "--connect-timeout", "15",
                       "--speed-limit", "65536", "--speed-time", "20",
                       "--max-time", "180", "--output", str(partial)]
            try:
                self.run("download", [*options, url], timeout=200)
            except subprocess.CalledProcessError:
                if proxy is None:
                    raise
                partial.unlink(missing_ok=True)
                transport = proxy + url
                self.run("download-proxy", [*options, transport], timeout=200)
            evidence = validate_archive(partial)
            release_file_cache(partial)
            os.replace(partial, self.cache)
            atomic_json(metadata_path, {"url": url, "transport_url": transport, **evidence})
            return {"url": url, "transport_url": transport, "cached": False, **evidence}
        finally:
            partial.unlink(missing_ok=True)

    def extract_resources(self):
        self.preflight()
        # Keep large downloaded assets out of bootstrap.copy_static_data's source.
        target = self.work / ".server-ci" / "resources" / "data"
        shutil.copytree(self.work / "data" / "xiuxian", target)
        with zipfile.ZipFile(self.cache) as archive:
            for info in archive.infolist():
                output = target / info.filename
                if not output.resolve().is_relative_to(target.resolve()):
                    raise ValueError("resource extraction escaped data directory")
                if info.is_dir():
                    continue
                # Repository defaults win; runtime databases and code are never seed data.
                if output.exists() or output.suffix.lower() in {".py", ".db", ".sqlite", ".sqlite3"}:
                    continue
                output.parent.mkdir(parents=True, exist_ok=True)
                with archive.open(info) as source, output.open("xb") as destination:
                    shutil.copyfileobj(source, destination, 1024 * 1024)
                if info.file_size > 1024 * 1024:
                    release_file_cache(output)
        release_file_cache(self.cache)
        self.report["resource_data"] = {"path": str(target),
            "bytes": sum(path.stat().st_size for path in target.rglob("*") if path.is_file())}
        return target

    def checks(self, mode, selectors):
        if mode == "collect":
            source = Path(__file__).with_name("collect_test_inventory.py").read_text()
            return [("collect-" + framework, [PYTHON, "-c", source, framework,
                     str(self.logs / (framework + "-collection.json")),
                     *(["--against-pytest", str(self.logs / "pytest-collection.json")]
                       if framework == "unittest" and "pytest" in self.collect_frameworks else [])])
                    for framework in self.collect_frameworks]
        result = [("resource-smoke", [PYTHON, "-c", RESOURCE_SMOKE]),
                  ("compile", [PYTHON, "-m", "compileall", "-q", "nonebot_plugin_xiuxian_2", "tests", "scripts"])]
        if mode == "full":
            result.append(("collect-pytest", [PYTHON, "scripts/collect_test_inventory.py", "pytest",
                                             str(self.logs / "pytest-collection.json"), "tests"]))
        modules = (sorted(str(path.relative_to(self.work)) for path in (self.work / "tests").rglob("test_*.py"))
                   if mode == "full" else list(selectors or QUICK_TESTS))
        if not modules or len(set(modules)) != len(modules):
            raise RuntimeError("test plan must contain unique, nonempty selectors")
        isolated = lambda module: ("parameter_dispatch" in module or module.split("::", 1)[0].endswith(
            ("test_server_ci.py", "test_installer_scripts.py")))
        if mode == "full" or len(modules) > PYTEST_BATCH_MODULES or any(map(isolated, modules)):
            groups, pending = [], []
            for module in modules:
                if isolated(module):
                    if pending:
                        groups.append(pending)
                        pending = []
                    if (groups and "::" in module and
                            all(item.split("::", 1)[0] == module.split("::", 1)[0] for item in groups[-1])):
                        groups[-1].append(module)
                    else:
                        groups.append([module])
                else:
                    pending.append(module)
                    if len(pending) == PYTEST_BATCH_MODULES:
                        groups.append(pending)
                        pending = []
            if pending:
                groups.append(pending)
            for index, group in enumerate(groups, 1):
                name = f"pytest-{index:03d}"
                result.append((name, [PYTHON, "scripts/collect_test_inventory.py", "pytest",
                                     str(self.logs / (name + ".json")), "--execute", *group]))
        else:
            result.append(("pytest", [PYTHON, "scripts/collect_test_inventory.py", "pytest",
                                     str(self.logs / "pytest-execution.json"), "--execute", *modules]))
        # Architecture already checks inventory; avoid a second plugin import for the same assertion.
        result.append(("architecture-inventory", [PYTHON, "-c",
            "import tests; from scripts.check_architecture import main; raise SystemExit(main())"]))
        result.append(("whitespace", ["git", "show", "--check", "--oneline", "HEAD"]))
        if mode == "full":
            result.append(("collect-unittest", [PYTHON, "scripts/collect_test_inventory.py", "unittest",
                                                str(self.logs / "unittest-collection.json"), "--against-pytest",
                                                str(self.logs / "pytest-collection.json")]))
        return result

    def execute(self, source, ref, mode, selectors):
        if source == self.work or source.is_relative_to(self.work):
            raise ValueError("source repository must be outside the disposable workspace")
        environment = {key: value for key, value in os.environ.items()
                       if not key.startswith(("XIUXIAN_", "GIT_", "PYTHON"))}
        environment.update(PYTHONNOUSERSITE="1", PYTHONDONTWRITEBYTECODE="1",
                           OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1")
        sha = subprocess.check_output(["git", "-C", str(source), "rev-parse", "--verify", ref + "^{commit}"],
                                      text=True, env=environment).strip()
        if subprocess.check_output(["git", "-C", str(source), "rev-parse", "--is-shallow-repository"],
                                   text=True, env=environment).strip() != "false":
            raise ValueError("source must contain full Git history and real tags")
        self.report.update(sha=sha, mode=mode, python=PYTHON)
        self.create_workspace()
        environment.update(TMPDIR=str(self.work), TMP=str(self.work), TEMP=str(self.work))
        self.run("clone", ["git", "clone", "--no-local", "--no-hardlinks", "--no-checkout", str(source), str(self.work)], env=environment)
        self.run("fetch", ["git", "fetch", "--tags", str(source), sha], cwd=self.work, env=environment)
        self.run("checkout", ["git", "checkout", "--detach", sha], cwd=self.work, env=environment)
        if subprocess.check_output(["git", "status", "--porcelain"], cwd=self.work, env=environment):
            raise RuntimeError("source checkout is not clean")
        source_tags = subprocess.check_output(["git", "-C", str(source), "show-ref", "--tags"], env=environment)
        target_tags = subprocess.check_output(["git", "show-ref", "--tags"], cwd=self.work, env=environment)
        if not source_tags or source_tags != target_tags:
            raise RuntimeError("checkout tags do not match the source repository")
        self.report["tags"] = source_tags.decode().splitlines()
        resource_source = (self.work / RESOURCE_MODULE).read_text()
        self.report["resources_archive"] = self.ensure_cache(resource_url(resource_source), resource_proxy(resource_source))
        resource_data = self.extract_resources()
        self.report["fixture_source_bytes"] = sum(path.stat().st_size for path in
            (self.work / "data" / "xiuxian").rglob("*") if path.is_file())
        for selector in selectors:
            path = (self.work / selector.split("::", 1)[0]).resolve()
            if (not path.is_relative_to(self.work) or not path.is_file()
                    or (not selector.endswith(".py") and "::" not in selector) or selector.startswith("-")):
                raise ValueError(f"invalid pytest selector: {selector}")
        collection_failed = False
        checks = self.checks(mode, selectors)
        self.report["planned_checks"] = [name for name, _ in checks]
        atomic_json(self.logs / "check-plan.json", checks)
        for name, command in checks:
            phase = self.work / ".server-ci" / name
            temporary = phase / "tmp"
            temporary.mkdir(parents=True)
            env = environment | {"TMPDIR": str(temporary), "TMP": str(temporary), "TEMP": str(temporary),
                "XIUXIAN_DATA_DIR": str(phase / "runtime"), "XDG_CACHE_HOME": str(phase / "cache"),
                "PYTHONPYCACHEPREFIX": str(phase / "pycache")}
            if name == "resource-smoke":
                env["XIUXIAN_DATA_DIR"] = str(resource_data)
            if name == "pytest" or name.startswith("pytest-"):
                command = command + ["--basetemp", str(temporary / "pytest")]
            try:
                self.run(name, ["timeout", "--foreground", "--kill-after=5", "1800", *command],
                         cwd=self.work, env=env, timeout=2410)
            except subprocess.CalledProcessError:
                if mode != "collect":
                    raise
                collection_failed = True
        if collection_failed:
            raise RuntimeError("test collection failed; see both framework logs and inventories")

    def lifecycle(self, source, ref, mode, selectors):
        self.initialize()
        try:
            with lock(self.root / ".xiuxian-ci.lock"):
                return self.locked_lifecycle(source, ref, mode, selectors)
        except BaseException as exc:
            self.report.update(status="interrupted" if isinstance(exc, Interrupted) else "failure", error=str(exc))
            (self.logs / "error.log").write_text(traceback.format_exc())
            atomic_json(self.logs / "result.json", self.report)
            print(f"{self.report['status']}: {self.logs / 'result.json'}", flush=True)
            return 128 + exc.signum if isinstance(exc, Interrupted) else 1

    def locked_lifecycle(self, source, ref, mode, selectors):
        owned = False
        try:
            self.cleanup()
            owned = True
            self.execute(source, ref, mode, selectors)
            self.report["status"] = "success"
            return 0
        except BaseException as exc:
            self.report.update(status="interrupted" if isinstance(exc, Interrupted) else "failure", error=str(exc))
            (self.logs / "error.log").write_text(traceback.format_exc())
            return 128 + exc.signum if isinstance(exc, Interrupted) else 1
        finally:
            try:
                if owned:
                    self.cleanup()
                self.report["workspace_cleaned"] = not self.work.exists() and not self.work.is_symlink()
            except Exception:
                self.report.update(status="cleanup_failed", cleanup_error=traceback.format_exc())
                raise
            finally:
                atomic_json(self.logs / "result.json", self.report)
                print(f"{self.report['status']}: {self.logs / 'result.json'}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--ref", default="HEAD", help="committed Git ref, never the dirty working tree")
    parser.add_argument("--mode", choices=("full", "quick", "collect"), default="quick")
    parser.add_argument("--test", action="append", default=[], help="quick-mode pytest path or node id")
    parser.add_argument("--framework", action="append", choices=("pytest", "unittest"),
                        help="collect-mode frameworks (default: both)")
    args = parser.parse_args()
    if args.mode != "quick" and args.test:
        parser.error("--test is only available in quick mode")
    if args.framework and args.mode != "collect":
        parser.error("--framework is only available in collect mode")
    if Path(sys.executable).absolute() != Path(PYTHON):
        parser.error(f"run with {PYTHON}")
    try:
        global CGROUP
        CGROUP = validate_validation_cgroup()
    except (OSError, ValueError, RuntimeError) as exc:
        parser.error(str(exc))
    os.umask(0o077)

    def interrupt(signum, frame):
        raise Interrupted(signum)

    for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(signum, interrupt)
    runner = ServerCI()
    if args.framework:
        runner.collect_frameworks = tuple(name for name in ("pytest", "unittest") if name in args.framework)
    return runner.lifecycle(args.source.resolve(), args.ref, args.mode, args.test)


if __name__ == "__main__":
    raise SystemExit(main())
