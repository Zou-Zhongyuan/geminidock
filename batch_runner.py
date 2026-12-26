#!/usr/bin/env python3
"""Zero-poll parallel/DAG batch orchestrator, waiter, and telemetry stats for GeminiDock."""

from __future__ import annotations

import datetime
import json
import os
import re
import signal
import statistics
import subprocess
import sys
import time
import uuid
from collections import Counter
from pathlib import Path
from typing import Any

DEFAULT_STATE_DIR = Path(
    os.environ.get("GEMINI_APP_RUN_STATE_DIR", "/tmp/gemini-app-run-state")
)
MAX_PARALLEL_HARD_CAP = 15
DEFAULT_MAX_PARALLEL = 10
DEFAULT_TIMEOUT_MIN = 15.0
DEFAULT_WAIT_TIMEOUT_MIN = 30.0
DEFAULT_MAX_CHARS = 6000
TERMINAL_TASK_STATUSES = {"done", "failed", "timeout", "cancelled", "exited", "skipped_dep_failed"}
TERMINAL_BATCH_STATUSES = {"done", "partial", "failed", "cancelled"}

PLACEHOLDER_RE = re.compile(r"\{\{\s*task\.([A-Za-z0-9_.-]+)\.(result_path|conv_id|task_id)\s*\}\}")


def _extra_forbidden_dir_names() -> tuple[str, ...]:
    raw = os.environ.get("GEMINI_APP_FORBIDDEN_DIR_NAMES", "").strip()
    if not raw:
        return ()
    return tuple(seg.strip() for seg in raw.split(",") if seg.strip())


def _now_iso() -> str:
    return datetime.datetime.now().isoformat(timespec="seconds")


def _read_json(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _write_json_atomic(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _read_text(path_str: str) -> str:
    if not path_str:
        return ""
    p = Path(path_str)
    if p.is_file():
        return p.read_text(encoding="utf-8", errors="replace")
    return ""


def _pid_alive(pid: Any) -> bool:
    try:
        p = int(pid or 0)
    except (TypeError, ValueError):
        return False
    if p <= 0:
        return False
    try:
        os.kill(p, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _truncate_text(text: str, max_chars: int) -> tuple[str, bool]:
    if not text or max_chars <= 0 or len(text) <= max_chars:
        return text, False
    head_len = max(1, int(max_chars * 0.65))
    tail_len = max(1, max_chars - head_len)
    omitted = len(text) - head_len - tail_len
    return (
        f"{text[:head_len]}\n\n... [已截断 {omitted} 字符，完整内容见 result_path] ...\n\n{text[-tail_len:]}",
        True,
    )


def _is_forbidden_dir(path: Path) -> str:
    raw = str(path)
    resolved = path.expanduser().resolve()
    home = Path.home().resolve()
    docs = (home / "Documents").resolve()
    if resolved == Path("/"):
        return "禁止传入根目录 /"
    if resolved == home:
        return "禁止传入主目录 ~"
    if resolved == docs:
        return "禁止直接传入整个 ~/Documents 根目录，请指定具体子目录"
    for seg in (".ssh", ".gnupg", ".aws"):
        if seg in resolved.parts:
            return f"禁止传入敏感凭据目录 ({seg})"
    for name in _extra_forbidden_dir_names():
        if name in resolved.parts or name in raw:
            return f"禁止传入受保护目录 ({name})"
    return ""


def _find_task_meta_by_id(state_dir: Path, tid: str) -> dict[str, Any]:
    tasks_dir = state_dir / "tasks"
    if not tasks_dir.is_dir() or not tid:
        return {}
    exact = tasks_dir / f"{tid}.json"
    if exact.is_file():
        return _read_json(exact)
    for path in sorted(tasks_dir.glob(f"{tid}*.json"), key=lambda p: p.stat().st_mtime, reverse=True):
        data = _read_json(path)
        if str(data.get("task_id") or "") == tid or str(data.get("pid") or "") == tid:
            return data
    for path in sorted(tasks_dir.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True):
        data = _read_json(path)
        if str(data.get("task_id") or "") == tid or str(data.get("pid") or "") == tid:
            return data
    return {}


def _find_task_meta_by_pid(state_dir: Path, pid: int) -> dict[str, Any]:
    tasks_dir = state_dir / "tasks"
    if not tasks_dir.is_dir() or pid <= 0:
        return {}
    for path in sorted(tasks_dir.glob(f"*-{pid}.json"), key=lambda p: p.stat().st_mtime, reverse=True):
        data = _read_json(path)
        if int(data.get("pid") or 0) == pid:
            return data
    for path in sorted(tasks_dir.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True):
        data = _read_json(path)
        if int(data.get("pid") or 0) == pid:
            return data
    return {}


def list_active_tasks(state_dir: Path = DEFAULT_STATE_DIR) -> list[dict[str, Any]]:
    tasks_dir = state_dir / "tasks"
    if not tasks_dir.is_dir():
        return []
    active: list[dict[str, Any]] = []
    for path in sorted(tasks_dir.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True):
        data = _read_json(path)
        st = str(data.get("status") or data.get("app_state") or "")
        if st in ("queued", "dispatching", "running") and _pid_alive(data.get("pid")):
            active.append(data)
    return active


def list_active_batches(state_dir: Path = DEFAULT_STATE_DIR) -> list[dict[str, Any]]:
    bdir = state_dir / "batches"
    if not bdir.is_dir():
        return []
    active: list[dict[str, Any]] = []
    for path in sorted(bdir.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True):
        if path.name.endswith(".spec.json"):
            continue
        data = _read_json(path)
        if not data.get("batch_id"):
            continue
        st = str(data.get("status") or "")
        if st not in TERMINAL_BATCH_STATUSES and _pid_alive(data.get("controller_pid")):
            active.append(data)
    return active


def _refresh_task_snapshot(state_dir: Path, tid: str) -> dict[str, Any]:
    meta = _find_task_meta_by_id(state_dir, tid)
    if not meta:
        return {"task_id": tid, "status": "not_found", "error": f"未找到任务记录：{tid}"}
    st = str(meta.get("status") or meta.get("app_state") or "unknown")
    err = str(meta.get("error") or "")
    pid_val = meta.get("pid")
    if st in ("queued", "dispatching", "running") and not _pid_alive(pid_val):
        refreshed = _find_task_meta_by_id(state_dir, tid)
        if refreshed:
            meta = refreshed
            st = str(meta.get("status") or meta.get("app_state") or "unknown")
            err = str(meta.get("error") or "")
        if st in ("queued", "dispatching", "running"):
            st = "exited"
            err = err or "轮询进程已异常退出"
    return {
        "task_id": str(meta.get("task_id") or tid),
        "status": st,
        "conv_id": str(meta.get("conv_id") or ""),
        "dir": str(meta.get("dir") or ""),
        "pid": pid_val,
        "elapsed_sec": meta.get("elapsed_sec"),
        "dispatch_seconds": meta.get("dispatch_seconds"),
        "queue_seconds": meta.get("queue_seconds"),
        "model_tier": str(meta.get("model_tier") or ""),
        "exit_code": meta.get("exit_code"),
        "error": err,
        "result_path": str(meta.get("result_path") or ""),
    }


def format_summary_markdown(
    items: list[dict[str, Any]],
    *,
    title: str = "GeminiDock 执行汇总",
    wall_sec: float | None = None,
    max_chars: int = DEFAULT_MAX_CHARS,
) -> str:
    lines = [f"### {title}", ""]
    total_task_sec = 0.0
    for it in items:
        el = it.get("elapsed_sec")
        if isinstance(el, (int, float)):
            total_task_sec += float(el)
    done_cnt = sum(1 for it in items if it.get("status") == "done")
    lines.append(f"- 完成：{done_cnt}/{len(items)}")
    if wall_sec is not None and wall_sec > 0:
        speedup = total_task_sec / wall_sec if total_task_sec > 0 else 1.0
        lines.append(f"- 耗时：墙钟 {wall_sec:.1f}s｜累计任务 {total_task_sec:.1f}s｜并行加速 **{speedup:.2f}x**")
    lines.append("")
    lines.append("| ID | 状态 | 耗时 | conv_id | result_path |")
    lines.append("| :--- | :--- | ---: | :--- | :--- |")
    for it in items:
        label = str(it.get("id") or it.get("task_id") or "-")
        st = str(it.get("status") or "-")
        el = f"{float(it['elapsed_sec']):.1f}s" if isinstance(it.get("elapsed_sec"), (int, float)) else "-"
        cid = str(it.get("conv_id") or "-")
        cid_short = cid[-10:] if len(cid) > 10 else cid
        rp = str(it.get("result_path") or "-")
        lines.append(f"| `{label}` | `{st}` | {el} | `{cid_short}` | `{rp}` |")
    for it in items:
        label = str(it.get("id") or it.get("task_id") or "-")
        lines.append("")
        lines.append(f"#### [{label}] 状态：`{it.get('status')}`")
        if it.get("error"):
            lines.append(f"- 错误：{it['error']}")
        rp = str(it.get("result_path") or "")
        preview = it.get("result_preview")
        if preview is None and rp:
            preview, trunc = _truncate_text(_read_text(rp), max_chars)
            it["truncated"] = trunc
        if preview:
            lines.append(preview.rstrip())
            if it.get("truncated"):
                lines.append(f"\n> 完整结果：`{rp}`")
        elif it.get("status") == "done":
            lines.append("（未读取到 result.md 内容）")
    return "\n".join(lines).rstrip() + "\n"


def _attach_previews(items: list[dict[str, Any]], max_chars: int) -> list[dict[str, Any]]:
    out = []
    for raw in items:
        it = dict(raw)
        rp = str(it.get("result_path") or "")
        text = _read_text(rp)
        preview, trunc = _truncate_text(text, max_chars)
        it["result_preview"] = preview
        it["truncated"] = trunc
        out.append(it)
    return out


def validate_and_normalize_spec(spec: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(spec, dict):
        raise ValueError("batch spec 必须是 JSON 对象")
    raw_tasks = spec.get("tasks")
    if not isinstance(raw_tasks, list) or not raw_tasks:
        raise ValueError("batch spec 缺少非空 tasks 数组")

    batch_id = str(spec.get("batch_id") or "").strip()
    if not batch_id:
        ts = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
        batch_id = f"batch-{ts}-{uuid.uuid4().hex[:4]}"
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", batch_id):
        raise ValueError(f"非法 batch_id：{batch_id}")

    default_model = str(spec.get("default_model") or "strongest").strip() or "strongest"
    default_timeout = float(spec.get("default_timeout_min", DEFAULT_TIMEOUT_MIN))
    if default_timeout <= 0:
        raise ValueError("default_timeout_min 必须大于 0")

    raw_mp = spec.get("max_parallel")
    if raw_mp is None:
        max_parallel = min(len(raw_tasks), DEFAULT_MAX_PARALLEL)
    else:
        max_parallel = int(raw_mp)
    max_parallel = max(1, min(max_parallel, MAX_PARALLEL_HARD_CAP))

    auto_prepare_pool = bool(spec.get("auto_prepare_pool", True))
    retries = max(0, int(spec.get("retries", 1)))

    tasks: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for idx, item in enumerate(raw_tasks, 1):
        if not isinstance(item, dict):
            raise ValueError(f"tasks[{idx - 1}] 必须是对象")
        tid = str(item.get("id") or f"t{idx}").strip()
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", tid):
            raise ValueError(f"非法任务 id：{tid}")
        if tid in seen_ids:
            raise ValueError(f"重复任务 id：{tid}")
        seen_ids.add(tid)

        dir_raw = str(item.get("dir") or "").strip()
        if not dir_raw:
            raise ValueError(f"任务 {tid} 缺少 dir")
        dir_path = Path(dir_raw).expanduser().resolve()
        bad = _is_forbidden_dir(dir_path)
        if bad:
            raise ValueError(f"任务 {tid} 目录被拦截：{bad}")
        if not dir_path.exists() or not dir_path.is_dir():
            raise ValueError(f"任务 {tid} 目录不存在或不是文件夹：{dir_path}")

        brief_text = item.get("brief_text")
        brief_file = item.get("brief_file")
        if isinstance(brief_text, str) and brief_text.strip():
            final_brief = brief_text
        elif isinstance(brief_file, str) and brief_file.strip():
            bf = Path(brief_file).expanduser().resolve()
            if not bf.is_file():
                raise ValueError(f"任务 {tid} brief_file 不存在：{bf}")
            final_brief = bf.read_text(encoding="utf-8")
        else:
            raise ValueError(f"任务 {tid} 必须提供非空 brief_text 或 brief_file")

        deps_raw = item.get("depends_on") or []
        if not isinstance(deps_raw, list):
            raise ValueError(f"任务 {tid} depends_on 必须是字符串数组")
        deps = [str(d).strip() for d in deps_raw if str(d).strip()]

        t_timeout = float(item.get("timeout_min") if item.get("timeout_min") is not None else default_timeout)
        if t_timeout <= 0:
            raise ValueError(f"任务 {tid} timeout_min 必须大于 0")

        tasks.append(
            {
                "id": tid,
                "dir": str(dir_path),
                "brief_text": final_brief,
                "conv_id": str(item.get("conv_id") or "").strip(),
                "model": str(item.get("model") or default_model).strip() or default_model,
                "timeout_min": t_timeout,
                "depends_on": deps,
                "serial_group": str(item.get("serial_group") or "").strip(),
            }
        )

    # Validate depends_on existence & DAG acyclicity (Kahn's algorithm)
    indegree: dict[str, int] = {t["id"]: 0 for t in tasks}
    adj: dict[str, list[str]] = {t["id"]: [] for t in tasks}
    for t in tasks:
        for d in t["depends_on"]:
            if d not in seen_ids:
                raise ValueError(f"任务 {t['id']} 的 depends_on 引用了不存在的任务 id：{d}")
            if d == t["id"]:
                raise ValueError(f"任务 {t['id']} 不能依赖自己")
            adj[d].append(t["id"])
            indegree[t["id"]] += 1

    queue = [tid for tid, deg in indegree.items() if deg == 0]
    visited = 0
    while queue:
        cur = queue.pop(0)
        visited += 1
        for nxt in adj[cur]:
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                queue.append(nxt)
    if visited != len(tasks):
        raise ValueError("batch DAG 存在循环依赖（cycle detected）")

    return {
        "batch_id": batch_id,
        "max_parallel": max_parallel,
        "default_model": default_model,
        "default_timeout_min": default_timeout,
        "auto_prepare_pool": auto_prepare_pool,
        "retries": retries,
        "tasks": tasks,
    }


def expand_placeholders(text: str, completed_tasks: dict[str, dict[str, Any]]) -> str:
    def _repl(match: re.Match[str]) -> str:
        dep_id, field = match.group(1), match.group(2)
        info = completed_tasks.get(dep_id)
        if not info:
            return match.group(0)
        return str(info.get(field) or "")

    return PLACEHOLDER_RE.sub(_repl, text)


def _auto_expand_pool(
    norm_spec: dict[str, Any],
    cli_bin: Path,
    state_dir: Path,
) -> list[str]:
    notes: list[str] = []
    if not norm_spec["auto_prepare_pool"]:
        return notes
    env = os.environ.copy()
    env["GEMINI_APP_RUN_STATE_DIR"] = str(state_dir)

    mount_counts: Counter[str] = Counter()
    for t in norm_spec["tasks"]:
        if t.get("conv_id"):
            continue
        try:
            res = subprocess.run(
                [str(cli_bin), "resolve-mount", "--dir", t["dir"], "--json"],
                capture_output=True,
                text=True,
                timeout=15,
                env=env,
            )
            if res.returncode == 0 and res.stdout.strip():
                data = json.loads(res.stdout.strip().splitlines()[-1])
                md = str(data.get("mount_dir") or "")
                if data.get("folder_mode") in ("exact", "parent") and md:
                    mount_counts[md] += 1
        except Exception:
            continue

    max_par = norm_spec["max_parallel"]
    for mount_dir, cnt in mount_counts.items():
        needed = min(cnt, max_par, MAX_PARALLEL_HARD_CAP)
        if needed <= 0:
            continue
        try:
            pf = subprocess.run(
                [str(cli_bin), "pool-free", "--dir", mount_dir, "--json"],
                capture_output=True,
                text=True,
                timeout=15,
                env=env,
            )
            pf_data = json.loads(pf.stdout.strip().splitlines()[-1]) if pf.stdout.strip() else {}
            free_cnt = int(pf_data.get("free_count") or 0)
            busy_cnt = int(pf_data.get("busy_count") or 0)
        except Exception as exc:
            notes.append(f"检查槽位失败({mount_dir}): {exc}")
            continue
        gap = max(0, min(needed - free_cnt, MAX_PARALLEL_HARD_CAP - free_cnt - busy_cnt))
        if gap > 0:
            notes.append(f"自动扩池 {mount_dir}: 空闲={free_cnt} 需并发={needed} 补建={gap}")
            print(f"[batch] {notes[-1]}", file=sys.stderr, flush=True)
            try:
                pp = subprocess.run(
                    [str(cli_bin), "prepare-pool", "--dir", mount_dir, "--count", str(gap)],
                    capture_output=True,
                    text=True,
                    timeout=max(60, 45 * gap),
                    env=env,
                )
                if pp.returncode != 0:
                    notes.append(f"扩池部分失败(exit {pp.returncode}): {(pp.stderr or pp.stdout).strip()[:200]}")
                    print(f"[batch] {notes[-1]}", file=sys.stderr, flush=True)
            except Exception as exc:
                notes.append(f"扩池异常({mount_dir}): {exc}")
                print(f"[batch] {notes[-1]}", file=sys.stderr, flush=True)
    return notes


def _build_batch_state_payload(
    norm_spec: dict[str, Any],
    task_records: dict[str, dict[str, Any]],
    *,
    status: str,
    started_ts: float,
    finished_ts: float | None = None,
    controller_pid: int,
    pool_notes: list[str] | None = None,
) -> dict[str, Any]:
    wall_sec = round((finished_ts or time.time()) - started_ts, 2)
    ordered = [task_records[t["id"]] for t in norm_spec["tasks"]]
    total_task_sec = round(sum(float(r.get("elapsed_sec") or 0.0) for r in ordered), 2)
    speedup = round(total_task_sec / wall_sec, 2) if wall_sec > 0 and total_task_sec > 0 else 1.0
    return {
        "batch_id": norm_spec["batch_id"],
        "status": status,
        "controller_pid": controller_pid,
        "max_parallel": norm_spec["max_parallel"],
        "task_count": len(ordered),
        "done_count": sum(1 for r in ordered if r.get("status") == "done"),
        "failed_count": sum(1 for r in ordered if r.get("status") in ("failed", "timeout", "exited", "skipped_dep_failed", "cancelled")),
        "running_count": sum(1 for r in ordered if r.get("status") == "running"),
        "pending_count": sum(1 for r in ordered if r.get("status") == "pending"),
        "started_at": datetime.datetime.fromtimestamp(started_ts).isoformat(timespec="seconds"),
        "started_ts": started_ts,
        "finished_at": datetime.datetime.fromtimestamp(finished_ts).isoformat(timespec="seconds") if finished_ts else "",
        "wall_sec": wall_sec,
        "total_task_sec": total_task_sec,
        "speedup": speedup,
        "pool_notes": pool_notes or [],
        "tasks": ordered,
    }


def _reap_and_update_record(
    rec: dict[str, Any],
    proc: subprocess.Popen[str],
    out_path: Path,
    err_path: Path,
    state_dir: Path,
    now_ts: float,
) -> tuple[int, str, str]:
    rc = proc.wait()
    stdout_text = _read_text(str(out_path)).strip()
    stderr_text = _read_text(str(err_path)).strip()
    meta = _find_task_meta_by_pid(state_dir, proc.pid)
    if meta:
        rec["task_id"] = str(meta.get("task_id") or rec.get("task_id") or "")
        rec["conv_id"] = str(meta.get("conv_id") or rec.get("conv_id") or "")
        rec["result_path"] = str(meta.get("result_path") or rec.get("result_path") or "")
        rec["model_tier"] = str(meta.get("model_tier") or rec.get("model_tier") or "")
        if isinstance(meta.get("dispatch_seconds"), (int, float)):
            rec["dispatch_seconds"] = meta["dispatch_seconds"]
    if stdout_text and not rec.get("result_path"):
        cand = stdout_text.splitlines()[-1].strip()
        if cand:
            rec["result_path"] = cand
    rec["exit_code"] = rc
    rec["elapsed_sec"] = round(now_ts - float(rec.get("_attempt_started_ts") or now_ts), 2)
    return rc, stdout_text, stderr_text


def run_batch(
    spec: dict[str, Any],
    *,
    cli_bin: Path,
    state_dir: Path = DEFAULT_STATE_DIR,
    detach: bool = False,
    max_chars: int = DEFAULT_MAX_CHARS,
    as_json: bool = False,
) -> int:
    norm = validate_and_normalize_spec(spec)
    batch_id = norm["batch_id"]
    batches_dir = state_dir / "batches"
    batch_work_dir = batches_dir / batch_id
    batch_work_dir.mkdir(parents=True, exist_ok=True)
    spec_file = batches_dir / f"{batch_id}.spec.json"
    state_file = batches_dir / f"{batch_id}.json"
    log_file = batches_dir / f"{batch_id}.log"

    if detach:
        _write_json_atomic(spec_file, norm)
        init_records = {
            t["id"]: {
                "id": t["id"],
                "dir": t["dir"],
                "depends_on": t["depends_on"],
                "serial_group": t["serial_group"],
                "status": "pending",
                "task_id": "",
                "conv_id": t["conv_id"],
                "result_path": "",
                "elapsed_sec": None,
                "retries": 0,
                "error": "",
            }
            for t in norm["tasks"]
        }
        cmd = [
            str(cli_bin),
            "batch",
            "--spec",
            str(spec_file),
            "--batch-id",
            batch_id,
            "--max-chars",
            str(max_chars),
            "--json",
        ]
        env = os.environ.copy()
        env["GEMINI_APP_RUN_STATE_DIR"] = str(state_dir)
        lf = log_file.open("w", encoding="utf-8")
        try:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=lf,
                stderr=subprocess.STDOUT,
                env=env,
                start_new_session=True,
                text=True,
            )
        finally:
            lf.close()
        started_ts = time.time()
        payload = _build_batch_state_payload(
            norm,
            init_records,
            status="running",
            started_ts=started_ts,
            controller_pid=proc.pid,
        )
        _write_json_atomic(state_file, payload)
        out = {
            "status": "running",
            "batch_id": batch_id,
            "controller_pid": proc.pid,
            "task_count": len(norm["tasks"]),
            "max_parallel": norm["max_parallel"],
            "state_file": str(state_file),
            "log_path": str(log_file),
            "wait_cmd": f"gemini-app-run wait --batch {batch_id}",
            "message": (
                "批次已转入后台并发/DAG 执行。严禁使用定时器轮询！"
                f"请立即调用后台命令执行 `gemini-app-run wait --batch {batch_id}`，完成将零 Token 自动唤醒。"
            ),
        }
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0

    started_ts = time.time()
    task_map = {t["id"]: t for t in norm["tasks"]}
    task_records: dict[str, dict[str, Any]] = {
        t["id"]: {
            "id": t["id"],
            "dir": t["dir"],
            "depends_on": t["depends_on"],
            "serial_group": t["serial_group"],
            "status": "pending",
            "task_id": "",
            "conv_id": t["conv_id"],
            "result_path": "",
            "elapsed_sec": None,
            "retries": 0,
            "error": "",
        }
        for t in norm["tasks"]
    }

    pool_notes = _auto_expand_pool(norm, cli_bin, state_dir)

    _write_json_atomic(
        state_file,
        _build_batch_state_payload(
            norm,
            task_records,
            status="running",
            started_ts=started_ts,
            controller_pid=os.getpid(),
            pool_notes=pool_notes,
        ),
    )

    active: dict[str, tuple[subprocess.Popen[str], Path, Path]] = {}
    retry_not_before: dict[str, float] = {}
    cancelled = False

    def _on_signal(signum: int, _frame: Any) -> None:
        nonlocal cancelled
        cancelled = True
        for proc, _op, _ep in list(active.values()):
            try:
                proc.terminate()
            except OSError:
                pass

    old_int = signal.signal(signal.SIGINT, _on_signal)
    old_term = signal.signal(signal.SIGTERM, _on_signal)

    env_base = os.environ.copy()
    env_base["GEMINI_APP_RUN_STATE_DIR"] = str(state_dir)
    env_base.setdefault("GEMINI_APP_SKIP_PRECHECK", "1")
    env_base.setdefault("GEMINI_APP_AUTO_PREPARE_POOL", "1")

    try:
        while True:
            now = time.time()
            dirty = False
            for tid, (proc, out_path, err_path) in list(active.items()):
                if proc.poll() is None:
                    meta = _find_task_meta_by_pid(state_dir, proc.pid)
                    if meta:
                        rec = task_records[tid]
                        new_tid = str(meta.get("task_id") or "")
                        new_cid = str(meta.get("conv_id") or "")
                        new_rp = str(meta.get("result_path") or "")
                        if new_tid != rec.get("task_id") or new_cid != rec.get("conv_id") or new_rp != rec.get("result_path"):
                            rec["task_id"] = new_tid
                            rec["conv_id"] = new_cid
                            rec["result_path"] = new_rp
                            dirty = True
                    continue

                del active[tid]
                rec = task_records[tid]
                rc, _out_txt, err_txt = _reap_and_update_record(rec, proc, out_path, err_path, state_dir, now)
                dirty = True
                if rc == 0:
                    rec["status"] = "done"
                    rec["error"] = ""
                    rec["finished_at"] = _now_iso()
                elif cancelled:
                    rec["status"] = "cancelled"
                    rec["error"] = "批次被中断"
                    rec["finished_at"] = _now_iso()
                elif (
                    rc in (13, 14)
                    and "MAYBE_SENT" not in err_txt
                    and int(rec.get("retries") or 0) < norm["retries"]
                ):
                    rec["retries"] = int(rec.get("retries") or 0) + 1
                    rec["status"] = "pending"
                    rec["error"] = f"第 {rec['retries']} 次重试（上次 exit {rc}）"
                    retry_not_before[tid] = time.time() + 3.0
                    if rc == 13 and norm["auto_prepare_pool"]:
                        try:
                            subprocess.run(
                                [str(cli_bin), "prepare-pool", "--dir", task_map[tid]["dir"], "--count", "1"],
                                capture_output=True,
                                text=True,
                                timeout=60,
                                env=env_base,
                            )
                        except Exception:
                            pass
                else:
                    rec["status"] = "timeout" if rc == 124 else "failed"
                    rec["error"] = (err_txt.splitlines()[-1] if err_txt else f"exit {rc}")[:400]
                    rec["finished_at"] = _now_iso()

            if cancelled:
                if not active:
                    for rec in task_records.values():
                        if rec["status"] == "pending":
                            rec["status"] = "cancelled"
                    break
                time.sleep(0.3)
                continue

            for t in norm["tasks"]:
                tid = t["id"]
                rec = task_records[tid]
                if rec["status"] != "pending":
                    continue
                bad_deps = [
                    d for d in t["depends_on"]
                    if task_records[d]["status"] in ("failed", "timeout", "exited", "skipped_dep_failed", "cancelled")
                ]
                if bad_deps:
                    rec["status"] = "skipped_dep_failed"
                    rec["error"] = f"前置任务失败：{', '.join(bad_deps)}"
                    dirty = True

            busy_groups = {
                task_map[tid]["serial_group"]
                for tid in active
                if task_map[tid]["serial_group"]
            }
            launched_any = False
            for t in norm["tasks"]:
                if len(active) >= norm["max_parallel"]:
                    break
                tid = t["id"]
                rec = task_records[tid]
                if rec["status"] != "pending":
                    continue
                if retry_not_before.get(tid, 0.0) > time.time():
                    continue
                if not all(task_records[d]["status"] == "done" for d in t["depends_on"]):
                    continue
                sg = t["serial_group"]
                if sg and sg in busy_groups:
                    continue

                completed_ctx = {
                    d: task_records[d]
                    for d in t["depends_on"]
                    if task_records[d]["status"] == "done"
                }
                expanded_brief = expand_placeholders(t["brief_text"], completed_ctx)
                brief_path = batch_work_dir / f"brief-{tid}.md"
                brief_path.write_text(expanded_brief, encoding="utf-8")
                attempt = int(rec.get("retries") or 0) + 1
                out_path = batch_work_dir / f"out-{tid}-a{attempt}.log"
                err_path = batch_work_dir / f"err-{tid}-a{attempt}.log"

                cmd = [
                    str(cli_bin),
                    "--dir",
                    t["dir"],
                    "--brief",
                    str(brief_path),
                    "--timeout",
                    str(t["timeout_min"]),
                    "--model",
                    t["model"],
                ]
                if t.get("conv_id"):
                    cmd.extend(["--conv-id", t["conv_id"]])

                of = out_path.open("w", encoding="utf-8")
                ef = err_path.open("w", encoding="utf-8")
                try:
                    proc = subprocess.Popen(
                        cmd,
                        stdin=subprocess.DEVNULL,
                        stdout=of,
                        stderr=ef,
                        env=env_base,
                        text=True,
                        start_new_session=True,
                    )
                finally:
                    of.close()
                    ef.close()

                active[tid] = (proc, out_path, err_path)
                if sg:
                    busy_groups.add(sg)
                rec["status"] = "running"
                rec["pid"] = proc.pid
                rec["started_at"] = _now_iso()
                rec["_attempt_started_ts"] = time.time()
                dirty = True
                launched_any = True
                time.sleep(0.25)

            if dirty:
                _write_json_atomic(
                    state_file,
                    _build_batch_state_payload(
                        norm,
                        task_records,
                        status="running",
                        started_ts=started_ts,
                        controller_pid=os.getpid(),
                        pool_notes=pool_notes,
                    ),
                )

            if not active and not launched_any:
                still_pending = [
                    tid for tid, rec in task_records.items() if rec["status"] == "pending"
                ]
                if not still_pending:
                    break

            time.sleep(0.8)
    finally:
        signal.signal(signal.SIGINT, old_int)
        signal.signal(signal.SIGTERM, old_term)

    finished_ts = time.time()
    for rec in task_records.values():
        rec.pop("_attempt_started_ts", None)

    done_cnt = sum(1 for r in task_records.values() if r["status"] == "done")
    if cancelled:
        final_status = "cancelled"
    elif done_cnt == len(task_records):
        final_status = "done"
    elif done_cnt > 0:
        final_status = "partial"
    else:
        final_status = "failed"

    payload = _build_batch_state_payload(
        norm,
        task_records,
        status=final_status,
        started_ts=started_ts,
        finished_ts=finished_ts,
        controller_pid=os.getpid(),
        pool_notes=pool_notes,
    )
    payload["tasks"] = _attach_previews(payload["tasks"], max_chars)
    _write_json_atomic(state_file, payload)

    if as_json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(
            format_summary_markdown(
                payload["tasks"],
                title=f"GeminiDock 批次 {batch_id}（{final_status}）",
                wall_sec=payload["wall_sec"],
                max_chars=max_chars,
            )
        )
    return 0 if final_status == "done" else 1


def wait_tasks(
    task_ids: list[str] | None = None,
    *,
    batch_id: str = "",
    all_running: bool = False,
    mode: str = "all",
    timeout_min: float = DEFAULT_WAIT_TIMEOUT_MIN,
    max_chars: int = DEFAULT_MAX_CHARS,
    as_json: bool = False,
    state_dir: Path = DEFAULT_STATE_DIR,
    poll_sec: float = 1.0,
) -> int:
    start_ts = time.time()
    deadline = start_ts + max(0.05, float(timeout_min)) * 60.0
    tids = [t.strip() for t in (task_ids or []) if t.strip()]

    if batch_id:
        bfile = state_dir / "batches" / f"{batch_id}.json"
        if not bfile.is_file():
            err = {"status": "not_found", "batch_id": batch_id, "error": f"未找到批次记录：{batch_id}"}
            print(json.dumps(err, ensure_ascii=False, indent=2) if as_json else err["error"])
            return 2
        while True:
            bdata = _read_json(bfile)
            st = str(bdata.get("status") or "")
            tasks = bdata.get("tasks") or []
            any_done = any(str(t.get("status") or "") in TERMINAL_TASK_STATUSES for t in tasks)
            ctrl_alive = _pid_alive(bdata.get("controller_pid"))
            if st in TERMINAL_BATCH_STATUSES or (mode == "any" and any_done):
                bdata["tasks"] = _attach_previews(tasks, max_chars)
                if as_json:
                    print(json.dumps(bdata, ensure_ascii=False, indent=2))
                else:
                    print(
                        format_summary_markdown(
                            bdata["tasks"],
                            title=f"GeminiDock 批次 {batch_id}（{st}）",
                            wall_sec=bdata.get("wall_sec"),
                            max_chars=max_chars,
                        )
                    )
                return 0 if st == "done" or (mode == "any" and any_done) else 1
            if not ctrl_alive:
                time.sleep(0.2)
                bdata = _read_json(bfile)
                st = str(bdata.get("status") or "")
                tasks = bdata.get("tasks") or []
                if st not in TERMINAL_BATCH_STATUSES:
                    st = "failed"
                    bdata["status"] = st
                    bdata["error"] = "批次控制进程已退出"
                bdata["tasks"] = _attach_previews(tasks, max_chars)
                if as_json:
                    print(json.dumps(bdata, ensure_ascii=False, indent=2))
                else:
                    print(
                        format_summary_markdown(
                            bdata["tasks"],
                            title=f"GeminiDock 批次 {batch_id}（{st}）",
                            wall_sec=bdata.get("wall_sec"),
                            max_chars=max_chars,
                        )
                    )
                return 0 if st == "done" else 1
            if time.time() >= deadline:
                bdata["status"] = "wait_timeout"
                if as_json:
                    print(json.dumps(bdata, ensure_ascii=False, indent=2))
                else:
                    print(f"等待批次 {batch_id} 超时（>{timeout_min} 分钟）")
                return 124
            time.sleep(poll_sec)

    if all_running and not tids:
        tids = [str(t.get("task_id") or "") for t in list_active_tasks(state_dir) if t.get("task_id")]
        if not tids:
            msg = {"status": "idle", "tasks": [], "message": "当前无运行中的 GeminiDock 任务"}
            print(json.dumps(msg, ensure_ascii=False, indent=2) if as_json else msg["message"])
            return 0

    if not tids:
        err = {"status": "error", "error": "请指定 task_id 列表、--batch <batch_id> 或 --all-running"}
        print(json.dumps(err, ensure_ascii=False, indent=2) if as_json else err["error"])
        return 2

    while True:
        snaps = [_refresh_task_snapshot(state_dir, tid) for tid in tids]
        finished = [s for s in snaps if s["status"] in TERMINAL_TASK_STATUSES or s["status"] == "not_found"]
        if (mode == "any" and finished) or len(finished) == len(snaps):
            snaps = _attach_previews(snaps, max_chars)
            wall_sec = round(time.time() - start_ts, 2)
            all_done = all(s["status"] == "done" for s in snaps)
            if as_json:
                print(
                    json.dumps(
                        {
                            "status": "done" if all_done else "partial_or_failed",
                            "wait_wall_sec": wall_sec,
                            "tasks": snaps,
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
            else:
                print(
                    format_summary_markdown(
                        snaps,
                        title=f"GeminiDock 等待完成（{len(finished)}/{len(snaps)}）",
                        wall_sec=wall_sec,
                        max_chars=max_chars,
                    )
                )
            return 0 if (all_done or (mode == "any" and any(s["status"] == "done" for s in finished))) else 1
        if time.time() >= deadline:
            if as_json:
                print(json.dumps({"status": "wait_timeout", "tasks": snaps}, ensure_ascii=False, indent=2))
            else:
                print(f"等待任务超时（>{timeout_min} 分钟）：{', '.join(tids)}")
            return 124
        time.sleep(poll_sec)


def _unquote(v: Any) -> str:
    if isinstance(v, str) and len(v) >= 2 and v[0] == '"' and v[-1] == '"':
        try:
            res = json.loads(v)
            return res if isinstance(res, str) else v.strip('"')
        except Exception:
            return v.strip('"')
    return str(v) if v is not None else ""


def _scan_antigravity_metrics(days: int) -> dict[str, Any]:
    brain_dir = Path.home() / ".gemini" / "antigravity" / "brain"
    if not brain_dir.is_dir():
        return {"available": False}
    cutoff = time.time() - max(1, days) * 86400
    convs = 0
    total_tok = 0
    poll_tok = 0
    local_tok = 0
    poll_turns = 0
    gd_dispatch = 0
    gd_followup = 0
    gd_status = 0
    gd_batch = 0
    sched_calls = 0
    dispatch_turns = 0
    parallel_turns = 0
    for p in brain_dir.glob("*/.system_generated/logs/transcript.jsonl"):
        try:
            if p.stat().st_mtime < cutoff:
                continue
        except OSError:
            continue
        convs += 1
        try:
            lines = p.read_text(encoding="utf-8", errors="ignore").splitlines()
        except OSError:
            continue
        for line in lines:
            if not line.strip():
                continue
            try:
                o = json.loads(line)
            except Exception:
                continue
            if o.get("type") != "PLANNER_RESPONSE":
                continue
            it = int(o.get("input_tokens") or 0)
            cr = int(o.get("cache_read_tokens") or 0)
            ot = int(o.get("output_tokens") or 0)
            tok = it + cr + ot
            total_tok += tok
            tcs = o.get("tool_calls") or []
            names: list[str] = []
            d_cnt = 0
            for tc in tcs:
                n = str(tc.get("name") or "")
                a = tc.get("args") or {}
                if n == "schedule":
                    sched_calls += 1
                if n == "call_mcp_tool":
                    srv = _unquote(a.get("ServerName"))
                    mtn = _unquote(a.get("ToolName"))
                    if srv == "geminidock_gemini-app":
                        if mtn == "dispatch":
                            gd_dispatch += 1
                            d_cnt += 1
                        elif mtn == "followup":
                            gd_followup += 1
                        elif mtn == "status":
                            gd_status += 1
                        elif mtn == "dispatch_batch":
                            gd_batch += 1
                            d_cnt += 2
                        names.append(f"gd.{mtn}")
                    else:
                        names.append(f"mcp:{srv}.{mtn}")
                else:
                    names.append(n)
            if d_cnt > 0:
                dispatch_turns += 1
                if d_cnt > 1:
                    parallel_turns += 1
            s = set(names) - {"update_focus", "update_steps"}
            if s and s <= {"schedule", "gd.status", "manage_task"}:
                poll_turns += 1
                poll_tok += tok
            elif s & {"write_file", "edit_file", "run_command", "read_file"}:
                local_tok += tok
    return {
        "available": True,
        "days": days,
        "conversations": convs,
        "total_tokens": total_tok,
        "poll_waste_tokens": poll_tok,
        "poll_waste_pct": round(100.0 * poll_tok / total_tok, 2) if total_tok else 0.0,
        "poll_turns": poll_turns,
        "schedule_calls": sched_calls,
        "local_work_tokens": local_tok,
        "local_work_pct": round(100.0 * local_tok / total_tok, 2) if total_tok else 0.0,
        "gd_dispatch": gd_dispatch,
        "gd_dispatch_batch": gd_batch,
        "gd_followup": gd_followup,
        "gd_status": gd_status,
        "parallel_dispatch_pct": round(100.0 * parallel_turns / dispatch_turns, 1) if dispatch_turns else 0.0,
    }


def cmd_stats(
    *,
    days: int = 7,
    with_antigravity: bool = False,
    as_json: bool = False,
    state_dir: Path = DEFAULT_STATE_DIR,
) -> int:
    cutoff = time.time() - max(1, days) * 86400
    tasks_dir = state_dir / "tasks"
    tasks: list[dict[str, Any]] = []
    if tasks_dir.is_dir():
        for p in tasks_dir.glob("*.json"):
            try:
                if p.stat().st_mtime < cutoff:
                    continue
            except OSError:
                continue
            d = _read_json(p)
            if d:
                tasks.append(d)

    done_tasks = [t for t in tasks if t.get("status") == "done"]
    durs = [float(t["elapsed_sec"]) for t in done_tasks if isinstance(t.get("elapsed_sec"), (int, float))]
    disp_durs = [float(t["dispatch_seconds"]) for t in done_tasks if isinstance(t.get("dispatch_seconds"), (int, float))]

    batches_dir = state_dir / "batches"
    batches: list[dict[str, Any]] = []
    if batches_dir.is_dir():
        for p in batches_dir.glob("*.json"):
            if p.name.endswith(".spec.json"):
                continue
            try:
                if p.stat().st_mtime < cutoff:
                    continue
            except OSError:
                continue
            b = _read_json(p)
            if b.get("batch_id"):
                batches.append(b)

    lock_path = state_dir / "lock_hold.jsonl"
    lock_by_action: dict[str, list[float]] = {}
    if lock_path.is_file():
        for line in lock_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            if not line.strip():
                continue
            try:
                r = json.loads(line)
            except Exception:
                continue
            if float(r.get("ts") or 0) < cutoff:
                continue
            act = str(r.get("action") or "unknown")
            hs = r.get("hold_sec")
            if isinstance(hs, (int, float)):
                lock_by_action.setdefault(act, []).append(float(hs))

    pool = _read_json(state_dir / "conv_pool.json").get("conversations") or {}
    pool_idle_ok = 0
    pool_busy = 0
    pool_bad = 0
    for entry in pool.values():
        if not isinstance(entry, dict):
            continue
        if entry.get("status") == "busy" and _pid_alive(entry.get("busy_pid")):
            pool_busy += 1
        elif entry.get("last_done") is False or (entry.get("last_outcome") and entry.get("last_outcome") != "done"):
            pool_bad += 1
        else:
            pool_idle_ok += 1

    def _p90(vals: list[float]) -> float:
        if not vals:
            return 0.0
        sv = sorted(vals)
        return round(sv[min(len(sv) - 1, int(len(sv) * 0.9))], 2)

    lock_summary = {
        k: {
            "count": len(v),
            "hold_med_s": round(statistics.median(v), 3),
            "hold_p90_s": _p90(v),
        }
        for k, v in sorted(lock_by_action.items())
    }

    report: dict[str, Any] = {
        "days": days,
        "tasks_total": len(tasks),
        "tasks_done": len(done_tasks),
        "success_rate_pct": round(100.0 * len(done_tasks) / len(tasks), 1) if tasks else 0.0,
        "task_elapsed_med_s": round(statistics.median(durs), 2) if durs else 0.0,
        "task_elapsed_p90_s": _p90(durs),
        "dispatch_med_s": round(statistics.median(disp_durs), 2) if disp_durs else 0.0,
        "dispatch_p90_s": _p90(disp_durs),
        "batches_count": len(batches),
        "batch_speedup_med": round(statistics.median([float(b.get("speedup") or 1.0) for b in batches]), 2) if batches else 0.0,
        "pool": {"healthy_idle": pool_idle_ok, "busy": pool_busy, "excluded_bad": pool_bad, "total": len(pool)},
        "locks": lock_summary,
    }
    if with_antigravity:
        report["antigravity"] = _scan_antigravity_metrics(days)

    if as_json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0

    lines = [
        f"=== GeminiDock 运行看板（近 {days} 天） ===",
        f"任务：{report['tasks_done']}/{report['tasks_total']} 成功（{report['success_rate_pct']}%）｜单任务中位数 {report['task_elapsed_med_s']}s（p90 {report['task_elapsed_p90_s']}s）",
        f"派发：中位数 {report['dispatch_med_s']}s（p90 {report['dispatch_p90_s']}s）",
        f"批次：{report['batches_count']} 个｜中位加速比 {report['batch_speedup_med']}x",
        f"会话池：健康空闲 {pool_idle_ok}｜忙碌 {pool_busy}｜坏槽 {pool_bad}（共 {len(pool)}）",
    ]
    if lock_summary:
        lines.append("锁耗时 Top 动作：")
        for k in ("dispatch", "followup-dispatch", "dismiss-backup", "conv-status", "precheck-conv-status", "prepare-pool"):
            if k in lock_summary:
                info = lock_summary[k]
                lines.append(f"  - {k}: {info['count']} 次 | med={info['hold_med_s']}s | p90={info['hold_p90_s']}s")
    if with_antigravity and report.get("antigravity", {}).get("available"):
        ag = report["antigravity"]
        lines.extend(
            [
                "",
                f"=== Antigravity 额度结构（近 {days} 天 / {ag['conversations']} 个会话） ===",
                f"总 Token：{ag['total_tokens'] / 1e6:.2f}M",
                f"纯轮询空转：{ag['poll_waste_tokens'] / 1e6:.2f}M（{ag['poll_waste_pct']}%，{ag['poll_turns']} 轮 / {ag['schedule_calls']} 次 schedule）",
                f"本机读写执行：{ag['local_work_tokens'] / 1e6:.2f}M（{ag['local_work_pct']}%）",
                f"GeminiDock 调用：dispatch={ag['gd_dispatch']} batch={ag['gd_dispatch_batch']} followup={ag['gd_followup']} status={ag['gd_status']}｜并行派发率={ag['parallel_dispatch_pct']}%",
            ]
        )
    print("\n".join(lines))
    return 0
