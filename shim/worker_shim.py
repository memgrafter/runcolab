#!/usr/bin/env python3
"""Colab-side worker and checkpoint transport. Uses Python's standard library."""
import argparse
import base64
import contextlib
import hashlib
import json
import re
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

COMPLETE = "COMPLETE.json"
BUNDLE = "bundle.tar"
EXIT_PAUSED = 75
EXIT_TIMEOUT = 124


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_json(path, value):
    fd, name = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, sort_keys=True, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        sync_dir(path.parent)
    finally:
        Path(name).unlink(missing_ok=True)


def read_json(path):
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def digest(path, include_md5=False):
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"not a regular checkpoint file: {path.name}")
    sha = hashlib.sha256()
    md5 = hashlib.md5(usedforsecurity=False) if include_md5 else None
    size = 0
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(block)
            if md5 is not None:
                md5.update(block)
            size += len(block)
    result = {"size": size, "sha256": sha.hexdigest()}
    if md5 is not None:
        result["md5"] = base64.b64encode(md5.digest()).decode("ascii")
    return result


def safe_path(root, name):
    relative = Path(name)
    if relative.is_absolute() or not relative.parts or ".." in relative.parts:
        raise ValueError("unsafe relative path")
    path = root / relative
    if not path.resolve().is_relative_to(root.resolve()):
        raise ValueError("path escapes workspace")
    return path


def verify(directory, manifest):
    if not isinstance(manifest, dict):
        raise ValueError("invalid checkpoint manifest")
    step = manifest.get("step")
    files = manifest.get("files")
    if type(step) is not int or not 0 <= step < 2**64 - 1 or not isinstance(files, dict) or not files:
        raise ValueError("invalid checkpoint manifest")
    for name, expected in files.items():
        if (not isinstance(name, str) or not isinstance(expected, dict)
                or set(expected) not in ({"size", "sha256"}, {"size", "sha256", "md5"}) or type(expected["size"]) is not int
                or expected["size"] < 0 or not isinstance(expected["sha256"], str)
                or not re.fullmatch("[0-9a-f]{64}", expected["sha256"])):
            raise ValueError("invalid checkpoint file digest")
        path = safe_path(directory, name)
        if digest(path, include_md5="md5" in expected) != expected:
            raise ValueError(f"checkpoint digest mismatch: {name}")
    return step


def extract(archive, target):
    # Reject links, device nodes, and paths that leave the staging directory.
    with tarfile.open(archive, "r:*") as tar:
        for member in tar:
            if member.name in (".", "./") and member.isdir():
                continue
            path = safe_path(target, member.name)
            if member.isdir():
                path.mkdir(parents=True, exist_ok=True)
            elif member.isfile():
                path.parent.mkdir(parents=True, exist_ok=True)
                with tar.extractfile(member) as source, path.open("xb") as dest:
                    shutil.copyfileobj(source, dest)
                path.chmod(member.mode & 0o755)
            else:
                raise ValueError(f"unsupported archive member: {member.name}")


def checkpoints(source):
    if not source.is_dir():
        return []
    found = []
    for path in source.iterdir():
        number = path.name.removeprefix("step-")
        if path.name != number and number.isascii() and number.isdigit() and path.is_dir() and not path.is_symlink():
            if (path / COMPLETE).is_file() or (path / "STEP.json").is_file():
                found.append((int(number), path))
    return sorted(found)


def source_manifest(source):
    marker = source / COMPLETE
    if marker.exists():
        native = read_json(marker)
        verify(source, native)
        return native
    # Generic trainers may atomically publish a step directory with STEP.json.
    step = read_json(source / "STEP.json")["step"]
    files = {item.relative_to(source).as_posix(): digest(item) for item in source.rglob("*") if not item.is_dir() or item.is_symlink()}
    manifest = {"step": step, "files": files}
    verify(source, manifest)
    return manifest


def snapshot(source, target, step):
    """Stage a single tar blob with a compatible COMPLETE.json and rename as one unit."""
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".snapshot-", dir=target.parent) as tmp:
        stage = Path(tmp)
        native = source_manifest(source)
        if native["step"] != step:
            raise ValueError("checkpoint step does not match its directory")
        # Preserve native RSI manifests (including the trainer's metadata).
        with tarfile.open(stage / BUNDLE, "w") as tar:
            for name in sorted(set(native["files"]) | ({COMPLETE} if (source / COMPLETE).exists() else set())):
                path = safe_path(source, name)
                if path.is_symlink() or not path.is_file():
                    raise ValueError("checkpoint contains a non-regular file")
                with path.open("rb") as data:
                    info = tarfile.TarInfo(f"{source.name}/{name}")
                    info.size = os.fstat(data.fileno()).st_size
                    info.mode = 0o600
                    tar.addfile(info, data)
        # A producer can rotate a checkpoint during the copy. Verify the exact tar bytes
        # before publishing without unpacking a second copy of a large optimizer.
        with tarfile.open(stage / BUNDLE, "r") as tar:
            for name, expected in native["files"].items():
                with tar.extractfile(f"{source.name}/{name}") as stream:
                    sha = hashlib.sha256()
                    size = 0
                    for block in iter(lambda: stream.read(1024 * 1024), b""):
                        sha.update(block)
                        size += len(block)
                    if size != expected["size"] or sha.hexdigest() != expected["sha256"]:
                        raise ValueError(f"source checkpoint changed during snapshot: {name}")
        with (stage / BUNDLE).open("rb") as stream:
            os.fsync(stream.fileno())
        write_json(stage / COMPLETE, {"step": step, "files": {BUNDLE: digest(stage / BUNDLE, include_md5=True)}})
        os.rename(stage, target)
        sync_dir(target.parent)


def bootstrap(root):
    workspace = root / "workspace"
    workspace.mkdir(exist_ok=True)
    archive = root / "workspace.tar"
    if archive.exists():
        extract(archive, workspace)
        archive.unlink()
    settings = read_json(root / "job.json")
    for key in ("checkpoint_dir", "milestone_dir"):
        if settings[key] is not None:
            safe_path(workspace, settings[key])


def restore(root, step, incoming=None):
    incoming = incoming or root / "incoming" / f"step-{step}"
    manifest = read_json(incoming / COMPLETE)
    if set(manifest["files"]) != {BUNDLE} or verify(incoming, manifest) != step:
        raise ValueError("incorrect resume checkpoint")
    destination = safe_path(root / "workspace", read_json(root / "job.json")["checkpoint_dir"])
    destination.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".restore-", dir=destination) as tmp:
        stage = Path(tmp)
        extract(incoming / BUNDLE, stage)
        [checkpoint] = list(stage.iterdir())
        if (int(checkpoint.name.removeprefix("step-")) != step
                or not checkpoint.name.startswith("step-")
                or source_manifest(checkpoint)["step"] != step):
            raise ValueError("incorrect checkpoint inside bundle")
        target = destination / checkpoint.name
        if target.exists():
            if source_manifest(target) != source_manifest(checkpoint):
                raise ValueError("workspace already contains a different checkpoint at this step")
        else:
            os.rename(checkpoint, target)
    sync_dir(destination)
    write_json(root / "resume.json", {"step": step, "path": str(destination / checkpoint.name)})
    shutil.rmtree(incoming)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def transfer(root, plan):
    method, tier, step = plan["method"], plan["tier"], plan["step"]
    files = plan["files"]
    if method not in ("GET", "PUT") or tier not in ("hot", "drain") or type(step) is not int or step < 0:
        raise ValueError("invalid transfer plan")
    if [file["name"] for file in files] != [BUNDLE, COMPLETE]:
        raise ValueError("invalid checkpoint transfer files")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    def request(entry, data=None, checksums=None):
        url = urllib.parse.urlsplit(entry["url"])
        if url.scheme != "https" or url.netloc != "storage.googleapis.com":
            raise ValueError("invalid GCS transfer destination")
        headers = {"Content-Length": str(entry["size"]), "x-goog-if-generation-match": "0"} if data is not None else {}
        if checksums:
            headers.update(checksums)
        req = urllib.request.Request(entry["url"], data=data, headers=headers, method=method)
        try:
            return opener.open(req, timeout=30)
        except urllib.error.URLError as exc:
            # Signed URLs are credentials. Never transmit an exception containing one.
            raise RuntimeError(f"GCS {method} failed (HTTP {exc.code})" if isinstance(exc, urllib.error.HTTPError)
                               else f"GCS {method} connection failed") from None

    if method == "PUT":
        source = root / "outbox" / tier / f"step-{step}"
        if verify(source, read_json(source / COMPLETE)) != step:
            raise ValueError("incorrect upload checkpoint")
        for entry in files:
            path = source / entry["name"]
            if path.stat().st_size != entry["size"]:
                raise ValueError("incorrect signed upload size")
            with path.open("rb") as stream:
                md5 = hashlib.md5(usedforsecurity=False)
                sha = hashlib.sha256()
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    md5.update(block)
                    sha.update(block)
                stream.seek(0)
                headers = {"Content-Type": "application/octet-stream", "Content-MD5": base64.b64encode(md5.digest()).decode("ascii"),
                           "x-goog-meta-runcolab-sha256": sha.hexdigest()}
                with request(entry, stream, headers) as response:
                    response.read(1024)
    else:
        if tier != "hot":
            raise ValueError("only a hot checkpoint can be resumed")
        with tempfile.TemporaryDirectory(prefix=".gcs-resume-", dir=root) as tmp:
            stage = Path(tmp)
            for entry in files:
                remaining = entry["size"]
                with request(entry) as response, (stage / entry["name"]).open("wb") as stream:
                    while remaining:
                        block = response.read(min(remaining, 1024 * 1024))
                        if not block:
                            raise ValueError("truncated GCS checkpoint")
                        stream.write(block)
                        remaining -= len(block)
                    if response.read(1):
                        raise ValueError("oversized GCS checkpoint")
            restore(root, step, stage)


class Publisher:
    """Copy immutable snapshots to the transfer outbox while training keeps running."""

    def __init__(self, root, settings, resumed_step):
        self.root = root
        self.sources = {"hot": safe_path(root / "workspace", settings["checkpoint_dir"])}
        if settings["milestone_dir"]:
            self.sources["drain"] = safe_path(root / "workspace", settings["milestone_dir"])
        self.seen = {"hot": resumed_step if resumed_step is not None else -1}
        self.milestones = set()
        self.done = threading.Event()
        self.failed = False
        self.final_hot = None
        self.final_source_time = 0
        self.thread = threading.Thread(target=self.run, name="checkpoint-uploader", daemon=True)

    def scan(self):
        errors = []
        for tier, source in self.sources.items():
            try:
                self.scan_tier(tier, source)
            except Exception as exc:
                errors.append(f"{tier}: {exc}")
        if errors:
            raise ValueError("; ".join(errors))

    def scan_tier(self, tier, source):
        candidates = checkpoints(source)
        if tier == "hot":
            candidates = candidates[-1:]
        for step, path in candidates:
            seen = step <= self.seen["hot"] if tier == "hot" else step in self.milestones
            if seen:
                continue
            target = self.root / "outbox" / tier / f"step-{step}"
            published_at = path.stat().st_ctime_ns
            snapshot(path, target, step)
            if tier == "hot":
                self.final_hot = read_json(target / COMPLETE)
                self.final_source_time = published_at
                self.seen["hot"] = step
            else:
                self.milestones.add(step)

    def run(self):
        while True:
            final = self.done.is_set()
            try:
                self.scan()
            except Exception as exc:
                print(f"checkpoint snapshot failed: {exc}", file=sys.stderr, flush=True)
                self.failed = final
            if final:
                return
            self.done.wait(2)


def run_child(argv, workspace, env, deadline, pause_seconds, stop_requested, pause_file):
    if stop_requested():
        return 130
    if time.time() >= deadline:
        return EXIT_TIMEOUT
    child = subprocess.Popen(argv, cwd=workspace, env=env, start_new_session=True)
    pause_deadline = None
    try:
        while child.poll() is None:
            now = time.time()
            if now >= deadline or (pause_deadline is not None and now >= pause_deadline):
                return EXIT_TIMEOUT
            if pause_deadline is None and (stop_requested() or now >= deadline - pause_seconds):
                pause_deadline = min(deadline, now + pause_seconds)
                try:
                    pause_file.touch(exist_ok=False)
                except FileExistsError:
                    pass
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(child.pid, signal.SIGTERM)
            time.sleep(0.1)
        return child.returncode if child.returncode >= 0 else 128 - child.returncode
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(child.pid, signal.SIGKILL)
        if child.poll() is None:
            child.wait()


def run_worker(root):
    settings = read_json(root / "job.json")
    workspace = root / "workspace"
    requested = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: requested.set())
    pause_file = root / "PAUSE"

    def stop_requested():
        return requested.is_set() or pause_file.exists()

    resume = read_json(root / "resume.json") if (root / "resume.json").exists() else None
    env = dict(os.environ, RUNCOLAB_PAUSE_FILE=str(pause_file), RSI_PAUSE_FILE=str(pause_file))
    env.pop("RUNCOLAB_RESUME_STEP", None)
    env.pop("RUNCOLAB_CHECKPOINT", None)
    if resume:
        env.update(RUNCOLAB_RESUME_STEP=str(resume["step"] + 1), RUNCOLAB_CHECKPOINT=resume["path"])
    deadline, pause_seconds = settings["deadline"], settings["pause_seconds"]
    training_deadline = settings.get("training_deadline", deadline)
    publisher = Publisher(root, settings, resume["step"] if resume else None)
    publisher.thread.start()
    code = 1
    training_started = False
    try:
        code = 0
        if settings["setup"]:
            code = run_child(["bash", "-lc", settings["setup"]], workspace, env,
                             training_deadline, pause_seconds, stop_requested, pause_file)
        if code == 0:
            training_started = not stop_requested()
            code = run_child(settings["command"], workspace, env,
                             training_deadline, pause_seconds, stop_requested, pause_file)
    except OSError as exc:
        print(f"could not launch workload: {exc}", file=sys.stderr, flush=True)
        code = 1
    finally:
        publisher.done.set()
        publisher.thread.join(timeout=max(0, deadline - time.time()))
        if publisher.thread.is_alive():
            code = EXIT_TIMEOUT
        elif publisher.failed and code in (0, EXIT_PAUSED):
            code = 1
        result = {"code": code}
        if code == EXIT_PAUSED:
            if not training_started:
                result = {"code": 130, "cancelled_before_training": True}
            elif publisher.final_hot is None:
                print("pause failed: workload produced no final checkpoint", file=sys.stderr)
                result = {"code": 1}
            elif pause_file.exists() and publisher.final_source_time < pause_file.stat().st_mtime_ns:
                print("pause failed: final checkpoint predates pause request", file=sys.stderr)
                result = {"code": 1}
            else:
                result["pause_checkpoint"] = publisher.final_hot
        code = result["code"]
        write_json(root / "done.json", result)
    return code


def inspect(root):
    completion = root / "done.json"
    done = read_json(completion) if completion.exists() else None
    if done is None:
        pid = read_json(root / "pid.json")["pid"]
        try:
            os.kill(pid, 0)
            proc_status = Path(f"/proc/{pid}/stat")
            if proc_status.exists() and proc_status.read_text().rpartition(") ")[2].startswith("Z "):
                raise ProcessLookupError()
        except (ProcessLookupError, FileNotFoundError):
            if not completion.exists():
                raise RuntimeError("worker exited without publishing a result") from None
            done = read_json(completion)
    # Read completion first. It is published only after all final snapshots are
    # visible, so a done response always includes their completion manifests.
    checkpoints = []
    for tier in ("hot", "drain"):
        directory = root / "outbox" / tier
        if directory.is_dir():
            for path in directory.glob("step-*/COMPLETE.json"):
                checkpoints.append({"tier": tier, "manifest": read_json(path)})
    print(json.dumps({"done": done, "checkpoints": checkpoints}))


def ack(root, tier, step):
    directory = root / "outbox" / tier
    for number, path in checkpoints(directory):
        if (tier == "hot" and number < step) or (tier == "drain" and number == step):
            shutil.rmtree(path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("action", choices=("bootstrap", "restore", "launch", "run", "pause", "inspect", "ack", "transfer"))
    parser.add_argument("args", nargs="*")
    args = parser.parse_args()
    root, action = args.root, args.action
    if action == "bootstrap":
        bootstrap(root)
    elif action == "restore":
        restore(root, int(args.args[0]))
    elif action == "launch":
        with (root / "worker.log").open("ab") as log:
            worker = subprocess.Popen([sys.executable, __file__, "--root", str(root), "run"],
                                      stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
        write_json(root / "pid.json", {"pid": worker.pid})
    elif action == "run":
        return run_worker(root)
    elif action == "pause":
        with contextlib.suppress(FileExistsError):
            (root / "PAUSE").touch(exist_ok=False)
    elif action == "inspect":
        inspect(root)
    elif action == "ack":
        ack(root, args.args[0], int(args.args[1]))
    else:
        # SSH invokes this in a separate process while the workload and its outbox
        # producer run. Wait for the uploader thread's result before acknowledging.
        plan = json.load(sys.stdin)
        failure = []

        def upload():
            try:
                transfer(root, plan)
            except Exception as exc:
                failure.append(exc)

        uploader = threading.Thread(target=upload, name="gcs-uploader")
        uploader.start()
        uploader.join()
        if failure:
            raise failure[0]
    return 0


if __name__ == "__main__":
    sys.exit(main())
