import base64
import hashlib
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from unittest.mock import patch

from shim import worker_shim as worker


TRAINER = """
import json, os, pathlib, signal, sys, time
path = pathlib.Path
step = int(os.environ.get("RUNCOLAB_RESUME_STEP", "1"))
assert step == int(sys.argv[1]), (step, sys.argv)
if step > 1:
    assert (path(os.environ["RUNCOLAB_CHECKPOINT"]) / "weights").read_text() == "weights 1"
    path("resumed").write_text(str(step))
    sys.exit(0)

stop = False
def pause(*_):
    global stop
    stop = True

signal.signal(signal.SIGTERM, pause)
path("running").touch()
while not stop:
    time.sleep(0.02)
directory = path("checkpoints")
directory.mkdir(exist_ok=True)
staging = directory / ".partial"
staging.mkdir()
(staging / "weights").write_text("weights 1")
(staging / "STEP.json").write_text(json.dumps({"step": step}))
staging.rename(directory / f"step-{step:010d}")
sys.exit(75)
"""


class WorkerTest(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.root = Path(self.scratch.name)

    def setup_job(self, name, command, seconds=12, pause=2):
        root = self.root / name
        root.mkdir()
        worker.write_json(root / "job.json", {
            "command": command, "setup": None, "checkpoint_dir": "checkpoints",
            "milestone_dir": None, "deadline": time.time() + seconds, "pause_seconds": pause,
        })
        worker.bootstrap(root)
        return root

    def spawn(self, root):
        process = subprocess.Popen([
            sys.executable, worker.__file__, "--root", str(root), "run",
        ], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        self.addCleanup(process.stderr.close)
        self.addCleanup(self.stop_process, process)
        return process

    @staticmethod
    def stop_process(process):
        if process.poll() is None:
            process.kill()
            process.wait()

    def assert_exit(self, process, code):
        _, errors = process.communicate(timeout=8)
        self.assertEqual(process.returncode, code, errors.decode())

    def test_cooperative_pause_atomic_publish_and_resume_next_step(self):
        for method in ("sentinel", "signal"):
            with self.subTest(method=method):
                root = self.setup_job(method, [sys.executable, "-c", TRAINER, "1"])
                process = self.spawn(root)
                end = time.monotonic() + 5
                while not (root / "workspace" / "running").exists():
                    if process.poll() is not None or time.monotonic() > end:
                        self.fail("trainer did not start")
                    time.sleep(0.02)
                if method == "sentinel":
                    (root / "PAUSE").touch()
                else:
                    process.send_signal(signal.SIGTERM)
                self.assert_exit(process, 75)
                bundle = root / "outbox" / "hot" / "step-1"
                manifest = worker.read_json(bundle / "COMPLETE.json")
                self.assertEqual(worker.verify(bundle, manifest), 1)
                self.assertEqual(set(manifest["files"]), {"bundle.tar"})
                self.assertEqual(list(bundle.parent.iterdir()), [bundle])
                self.assertEqual(worker.read_json(root / "done.json"), {"code": 75, "pause_checkpoint": manifest})

                fresh = self.setup_job(f"{method}-fresh", [sys.executable, "-c", TRAINER, "2"])
                worker.restore(fresh, 1, bundle)
                self.assert_exit(self.spawn(fresh), 0)
                self.assertEqual((fresh / "workspace" / "resumed").read_text(), "2")
                self.assertEqual(worker.read_json(fresh / "resume.json")["step"], 1)

    def test_training_pause_needs_a_fresh_checkpoint(self):
        root = self.setup_job("no-checkpoint", [sys.executable, "-c", "raise SystemExit(75)"])
        self.assert_exit(self.spawn(root), 1)
        self.assertEqual(worker.read_json(root / "done.json"), {"code": 1})
        (root / "PAUSE").touch()
        self.assert_exit(self.spawn(root), 130)

        root = self.setup_job("stale", [sys.executable, "-c",
            "import signal,sys,time; signal.signal(signal.SIGTERM,lambda *_:sys.exit(75)); time.sleep(30)"],
            seconds=2, pause=1)
        old = root / "workspace/checkpoints/step-1"
        old.mkdir(parents=True)
        worker.write_json(old / "STEP.json", {"step": 1})
        self.assert_exit(self.spawn(root), 1)

    def test_bad_hot_manifest_fails_flush_and_preserves_valid_milestone(self):
        root = self.setup_job("tiers", ["true"])
        cfg = worker.read_json(root / "job.json")
        cfg["milestone_dir"] = "milestones"
        worker.write_json(root / "job.json", cfg)
        hot = root / "workspace/checkpoints/step-7"
        hot.mkdir(parents=True)
        worker.write_json(hot / worker.COMPLETE, {"step": 7, "files": ["weight"]})
        drain = root / "workspace/milestones/step-7"
        drain.mkdir(parents=True)
        worker.write_json(drain / "STEP.json", {"step": 7})
        self.assert_exit(self.spawn(root), 1)
        self.assertTrue((root / "outbox/drain/step-7/COMPLETE.json").is_file())
        self.assertFalse((root / "outbox/hot/step-7").exists())

    def test_hard_linked_weights_round_trip_to_a_fresh_workspace(self):
        sender = self.setup_job("source", ["true"])
        receiver = self.setup_job("fresh", ["true"])
        src = sender / "workspace/checkpoints/step-9"
        src.mkdir(parents=True)
        (src / "a").write_bytes(b"weights")
        os.link(src / "a", src / "b")
        worker.write_json(src / "STEP.json", {"step": 9})
        bundle = sender / "outbox/hot/step-9"
        worker.snapshot(src, bundle, 9)
        with tarfile.open(bundle / worker.BUNDLE) as tar:
            self.assertTrue(all(member.type == tarfile.REGTYPE for member in tar))
        worker.restore(receiver, 9, bundle)
        for file in ("a", "b"):
            self.assertEqual((receiver / "workspace/checkpoints/step-9" / file).read_bytes(), b"weights")

    def test_wall_clock_kills_a_job_that_ignores_term(self):
        root = self.setup_job("timeout", [
            sys.executable, "-c",
            "import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(60)",
        ], seconds=1.5, pause=0.5)
        self.assert_exit(self.spawn(root), 124)
        self.assertEqual(worker.read_json(root / "done.json")["code"], 124)

    def test_bad_hash_and_unsafe_tar_are_rejected(self):
        root = self.setup_job("fresh", ["true"])
        archive = self.root / "input.tar"
        with tarfile.open(archive, "w") as tar:
            item = tarfile.TarInfo("../escape")
            item.size = 3
            tar.addfile(item, io.BytesIO(b"bad"))
        with self.assertRaisesRegex(ValueError, "unsafe relative path"):
            worker.extract(archive, root / "workspace")

        source = root / "workspace" / "edits" / "step-4"
        source.mkdir(parents=True)
        (source / "weights").write_text("old")
        worker.write_json(source / "STEP.json", {"step": 4})
        bundle = root / "incoming" / "step-4"
        worker.snapshot(source, bundle, 4)
        with (bundle / "bundle.tar").open("r+b") as stream:
            stream.write(b"wrong bytes")
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            worker.restore(root, 4)
        self.assertFalse((root / "resume.json").exists())

    def test_publisher_preserves_native_rsi_manifest_and_milestone_blobs(self):
        root = self.setup_job("job", ["true"])
        cfg = worker.read_json(root / "job.json")
        cfg["milestone_dir"] = "milestones"
        tier = root / "workspace" / "milestones" / "step-0000000010"
        tier.mkdir(parents=True)
        (tier / "weights.safetensors").write_bytes(b"bf16")
        (tier / "metrics.jsonl").write_text('{"loss":0.1}\n')
        manifest = {
            "step": 10, "meta": {"trainers": 1}, "created_unix": 1000.0,
            "files": {name: worker.digest(tier / name) for name in ("weights.safetensors", "metrics.jsonl")},
        }
        worker.write_json(tier / "COMPLETE.json", manifest)
        publisher = worker.Publisher(root, cfg, None)
        publisher.done.set()
        publisher.thread.start()
        publisher.thread.join(timeout=4)
        self.assertFalse(publisher.thread.is_alive())
        self.assertFalse(publisher.failed)
        bundle = root / "outbox" / "drain" / "step-10"
        self.assertEqual(worker.verify(bundle, worker.read_json(bundle / "COMPLETE.json")), 10)
        with tarfile.open(bundle / "bundle.tar") as tar:
            self.assertEqual(json.load(tar.extractfile(f"{tier.name}/COMPLETE.json")), manifest)
            self.assertIn(f"{tier.name}/metrics.jsonl", tar.getnames())

    def test_transfer_rejects_non_gcs_destination_without_network(self):
        root = self.setup_job("job", ["true"])
        plan = {
            "method": "GET", "tier": "hot", "step": 1,
            "files": [
                {"name": name, "size": 1, "url": "http://169.254.169.254/key"}
                for name in ("bundle.tar", "COMPLETE.json")
            ],
        }
        with patch.object(worker.urllib.request.OpenerDirector, "open") as request:
            with self.assertRaisesRegex(ValueError, "invalid GCS transfer destination"):
                worker.transfer(root, plan)
            request.assert_not_called()

    def test_signed_object_transfer_publishes_manifest_last_and_restores(self):
        sender = self.setup_job("sender", ["true"])
        source = sender / "workspace" / "checkpoints" / "step-12"
        source.mkdir(parents=True)
        (source / "weights").write_bytes(b"model")
        worker.write_json(source / "STEP.json", {"step": 12})
        bundle = sender / "outbox" / "hot" / "step-12"
        worker.snapshot(source, bundle, 12)
        files = [{
            "name": name, "size": (bundle / name).stat().st_size,
            "url": f"https://storage.googleapis.com/bucket/hot/test/step-12/{name}?signed",
        } for name in ("bundle.tar", "COMPLETE.json")]
        objects = {}
        calls = []

        def request(req, timeout):
            name = req.selector.rsplit("/", 1)[1].split("?")[0]
            calls.append((req.get_method(), name))
            if req.get_method() == "PUT":
                self.assertEqual(req.get_header("X-goog-if-generation-match"), "0")
                content = req.data.read()
                self.assertEqual(int(req.get_header("Content-length")), len(content))
                self.assertEqual(req.get_header("Content-md5"), base64.b64encode(hashlib.md5(content).digest()).decode())
                self.assertEqual(req.get_header("X-goog-meta-runcolab-sha256"), hashlib.sha256(content).hexdigest())
                objects[name] = content
                return io.BytesIO()
            return io.BytesIO(objects[name])

        receiver = self.setup_job("receiver", ["true"])
        with patch.object(worker.urllib.request.OpenerDirector, "open", side_effect=request):
            worker.transfer(sender, {"method": "PUT", "tier": "hot", "step": 12, "files": files})
            worker.transfer(receiver, {"method": "GET", "tier": "hot", "step": 12, "files": files})
        self.assertEqual(calls[:2], [("PUT", "bundle.tar"), ("PUT", "COMPLETE.json")])
        self.assertEqual((receiver / "workspace" / "checkpoints" / "step-12" / "weights").read_bytes(), b"model")


if __name__ == "__main__":
    unittest.main()
