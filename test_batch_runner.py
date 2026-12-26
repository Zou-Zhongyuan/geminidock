#!/usr/bin/env python3
"""Unit tests for batch_runner.py (DAG validation, serial_group, placeholders, truncation, wait, stats)."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

import batch_runner


class BatchRunnerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="test-gd-batch-")
        self.root = Path(self.tmp.name)
        self.work = self.root / "work"
        self.work.mkdir()
        self.state = self.root / "state"
        self.state.mkdir()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_validate_and_cycle_detection(self) -> None:
        norm = batch_runner.validate_and_normalize_spec(
            {
                "tasks": [
                    {"id": "a", "dir": str(self.work), "brief_text": "do a"},
                    {"id": "b", "dir": str(self.work), "brief_text": "do b"},
                    {
                        "id": "c",
                        "dir": str(self.work),
                        "depends_on": ["a", "b"],
                        "brief_text": "merge {{task.a.result_path}} {{task.b.result_path}}",
                    },
                ]
            }
        )
        self.assertEqual(norm["max_parallel"], 3)
        self.assertEqual(len(norm["tasks"]), 3)

        with self.assertRaises(ValueError):
            batch_runner.validate_and_normalize_spec(
                {
                    "tasks": [
                        {"id": "a", "dir": str(self.work), "depends_on": ["b"], "brief_text": "x"},
                        {"id": "b", "dir": str(self.work), "depends_on": ["a"], "brief_text": "y"},
                    ]
                }
            )

        with self.assertRaises(ValueError):
            batch_runner.validate_and_normalize_spec(
                {
                    "tasks": [
                        {"id": "dup", "dir": str(self.work), "brief_text": "x"},
                        {"id": "dup", "dir": str(self.work), "brief_text": "y"},
                    ]
                }
            )

        with self.assertRaises(ValueError):
            batch_runner.validate_and_normalize_spec(
                {"tasks": [{"id": "root", "dir": "/", "brief_text": "nope"}]}
            )

    def test_custom_forbidden_dir_env(self) -> None:
        secret_dir = self.root / "private_vault"
        secret_dir.mkdir()
        old = os.environ.get("GEMINI_APP_FORBIDDEN_DIR_NAMES")
        os.environ["GEMINI_APP_FORBIDDEN_DIR_NAMES"] = "private_vault"
        try:
            with self.assertRaises(ValueError):
                batch_runner.validate_and_normalize_spec(
                    {"tasks": [{"id": "x", "dir": str(secret_dir), "brief_text": "nope"}]}
                )
        finally:
            if old is None:
                os.environ.pop("GEMINI_APP_FORBIDDEN_DIR_NAMES", None)
            else:
                os.environ["GEMINI_APP_FORBIDDEN_DIR_NAMES"] = old

    def test_placeholder_and_truncation(self) -> None:
        out = batch_runner.expand_placeholders(
            "read {{task.a.result_path}} conv={{task.a.conv_id}} id={{task.a.task_id}} miss={{task.z.result_path}}",
            {"a": {"result_path": "/tmp/a.md", "conv_id": "c_1", "task_id": "t_1"}},
        )
        self.assertEqual(out, "read /tmp/a.md conv=c_1 id=t_1 miss={{task.z.result_path}}")

        prev, trunc = batch_runner._truncate_text("A" * 400 + "B" * 400, 300)
        self.assertTrue(trunc)
        self.assertIn("已截断", prev)
        self.assertTrue(prev.startswith("AAA"))
        self.assertTrue(prev.endswith("BBB"))

    def test_dag_parallel_serial_group_and_wait(self) -> None:
        fake_cli = self.root / "fake_cli.py"
        events_log = self.root / "events.jsonl"
        fake_cli.write_text(
            f"#!{sys.executable}\n"
            f"""import json, os, sys, time
from pathlib import Path

args = sys.argv[1:]
if args and args[0] == "resolve-mount":
    print(json.dumps({{"ok": True, "folder_mode": "exact", "mount_dir": "{self.work}"}}))
    sys.exit(0)
if args and args[0] == "pool-free":
    print(json.dumps({{"ok": True, "free_count": 5, "busy_count": 0}}))
    sys.exit(0)

d = Path(args[args.index("--dir") + 1])
b = Path(args[args.index("--brief") + 1]).read_text(encoding="utf-8")
state_dir = Path(os.environ["GEMINI_APP_RUN_STATE_DIR"])
tdir = state_dir / "tasks"
tdir.mkdir(parents=True, exist_ok=True)
tid = f"fake-{{os.getpid()}}-{{int(time.time()*1000)}}"
rp = d / f"res-{{tid}}.md"
t0 = time.time()
with open("{events_log}", "a") as f:
    f.write(json.dumps({{"event": "start", "brief": b.strip()[:80], "ts": t0, "pid": os.getpid()}}) + "\\n")
(tdir / f"{{tid}}-{{os.getpid()}}.json").write_text(json.dumps({{
    "task_id": tid, "pid": os.getpid(), "status": "running", "conv_id": f"c_{{os.getpid()}}", "result_path": str(rp)
}}))
time.sleep(0.35)
rp.write_text(f"OUT for {{b.strip()}}\\nDONE\\n", encoding="utf-8")
t1 = time.time()
(tdir / f"{{tid}}-{{os.getpid()}}.json").write_text(json.dumps({{
    "task_id": tid, "pid": os.getpid(), "status": "done", "conv_id": f"c_{{os.getpid()}}",
    "result_path": str(rp), "elapsed_sec": round(t1 - t0, 2)
}}))
with open("{events_log}", "a") as f:
    f.write(json.dumps({{"event": "end", "brief": b.strip()[:80], "ts": t1, "pid": os.getpid()}}) + "\\n")
print(str(rp))
""",
            encoding="utf-8",
        )
        fake_cli.chmod(0o755)

        rc = batch_runner.run_batch(
            {
                "batch_id": "test-dag-ci",
                "max_parallel": 3,
                "auto_prepare_pool": False,
                "tasks": [
                    {"id": "w1", "dir": str(self.work), "brief_text": "TASK_W1"},
                    {"id": "w2", "dir": str(self.work), "brief_text": "TASK_W2"},
                    {"id": "s1", "dir": str(self.work), "brief_text": "TASK_S1", "serial_group": "sg"},
                    {"id": "s2", "dir": str(self.work), "brief_text": "TASK_S2", "serial_group": "sg"},
                    {
                        "id": "merge",
                        "dir": str(self.work),
                        "depends_on": ["w1", "w2"],
                        "brief_text": "MERGE {{task.w1.result_path}} AND {{task.w2.result_path}}",
                    },
                ],
            },
            cli_bin=fake_cli,
            state_dir=self.state,
            as_json=True,
        )
        self.assertEqual(rc, 0)
        bdata = json.loads((self.state / "batches" / "test-dag-ci.json").read_text(encoding="utf-8"))
        self.assertEqual(bdata["status"], "done")
        self.assertEqual(bdata["done_count"], 5)
        merge_t = next(t for t in bdata["tasks"] if t["id"] == "merge")
        merge_text = Path(merge_t["result_path"]).read_text(encoding="utf-8")
        self.assertNotIn("{{task.", merge_text)
        self.assertIn("res-fake-", merge_text)

        evs = [json.loads(l) for l in events_log.read_text().splitlines() if l.strip()]
        spans = {}
        for e in evs:
            key = e["brief"].split()[0]
            spans.setdefault(key, {})[e["event"]] = e["ts"]
        self.assertLessEqual(spans["TASK_S1"]["end"], spans["TASK_S2"]["start"] + 0.05)

        w_rc = batch_runner.wait_tasks(
            batch_id="test-dag-ci",
            state_dir=self.state,
            as_json=True,
            timeout_min=1,
            poll_sec=0.1,
        )
        self.assertEqual(w_rc, 0)

        s_rc = batch_runner.cmd_stats(days=7, with_antigravity=False, as_json=True, state_dir=self.state)
        self.assertEqual(s_rc, 0)


if __name__ == "__main__":
    unittest.main()
