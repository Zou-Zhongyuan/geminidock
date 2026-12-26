#!/usr/bin/env python3
"""Stdio MCP server for gemini-app-run with concurrent non-blocking dispatch, model selection, and timeout safety."""

from __future__ import annotations

import concurrent.futures
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
import batch_runner  # noqa: E402

_DEFAULT_BIN = SCRIPT_DIR / "gemini-app-run"
CLI_BIN = Path(
    os.environ.get("GEMINI_APP_RUN_BIN")
    or (str(_DEFAULT_BIN) if _DEFAULT_BIN.exists() else (shutil.which("gemini-app-run") or str(_DEFAULT_BIN)))
)
STATE_DIR = Path(os.environ.get("GEMINI_APP_RUN_STATE_DIR", "/tmp/gemini-app-run-state"))

_STANDARD_PATHS = [
    "/opt/homebrew/bin",
    "/opt/homebrew/sbin",
    "/usr/local/bin",
    str(Path.home() / ".local" / "bin"),
    "/usr/bin",
    "/bin",
    "/usr/sbin",
    "/sbin",
]

DEFAULT_WAIT_SECONDS = 145.0
BACKGROUND_PROBE_SECONDS = 2.5
MAX_SYNC_WAIT_SECONDS = 165.0
BRIEF_TTL_SECONDS = 86400.0

_SEQ_LOCK = threading.Lock()
_SEQ_COUNTER = 0
_STDOUT_LOCK = threading.Lock()


def _next_stamp() -> str:
    global _SEQ_COUNTER
    with _SEQ_LOCK:
        _SEQ_COUNTER += 1
        seq = _SEQ_COUNTER
    return f"{int(time.time())}-{os.getpid()}-{seq}-{uuid.uuid4().hex[:8]}"


def _reap_detached_proc(proc: subprocess.Popen, out_path: Path | None = None) -> None:
    """Wait on detached background child in a daemon thread so no zombie (<defunct>) accumulates."""
    try:
        proc.wait()
    except Exception:
        pass
    finally:
        if out_path is not None:
            try:
                out_path.unlink(missing_ok=True)
            except OSError:
                pass


def _subprocess_env() -> dict[str, str]:
    env = os.environ.copy()
    cur = [p for p in env.get("PATH", "").split(":") if p]
    for p in _STANDARD_PATHS:
        if p not in cur:
            cur.append(p)
    env["PATH"] = ":".join(cur)
    return env


SERVER_INFO = {"name": "gemini-app", "version": "1.5.0"}
PROTOCOL_VERSION = "2024-11-05"
DEFAULT_MAX_RESULT_CHARS = 12000

TOOLS = [
    {
        "name": "dispatch",
        "description": (
            "向本机 Gemini App 任务模式派发新任务（v1.5.0）。传 background=true 会立即返回 task_id 与 wait_cmd；"
            "严禁使用定时器轮询！请紧跟调用后台命令执行 wait_cmd，完成将零 Token 自动唤醒。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "dir": {"type": "string", "description": "目标项目文件夹绝对路径"},
                "brief_text": {"type": "string", "description": "任务书正文内容"},
                "timeout": {"type": "number", "description": "后台任务自身总超时（分钟），默认 15", "default": 15},
                "timeout_min": {
                    "type": "number",
                    "description": "可选：显式指定分钟单位的后台总超时（优先于 timeout，规避部分客户端将 timeout 按毫秒解释）",
                },
                "model": {
                    "type": "string",
                    "description": "可选：模型策略，默认 strongest（每次自动枚举当前客户端可用模型并切至最新、最强旗舰档，主动排除 Hydrogen/氦/Flash/Lite 等小参数模型；未来 Google 更新模型自动升级）",
                },
                "background": {
                    "type": "boolean",
                    "description": "是否异步后台派发（仅短检不阻塞），默认 false",
                    "default": False,
                },
                "wait_seconds": {
                    "type": "number",
                    "description": "同步模式下 MCP 最多等待秒数（默认 145，上限 165；超时不杀任务，转为返回 running）",
                    "default": 145,
                },
            },
            "required": ["dir", "brief_text"],
        },
    },
    {
        "name": "dispatch_batch",
        "description": (
            "一次性并发/DAG 派发多个独立或分阶段任务到本机 Gemini App（自动扩池、支持 depends_on、serial_group 与 {{task.<id>.result_path}} 占位符）。"
            "返回 batch_id 与 wait_cmd；严禁使用定时器轮询，请直接调用后台命令执行 wait_cmd。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "tasks": {
                    "type": "array",
                    "description": "任务列表，每项含 dir、brief_text，可选 id、conv_id、model、timeout_min、depends_on、serial_group",
                    "items": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "string"},
                            "dir": {"type": "string"},
                            "brief_text": {"type": "string"},
                            "conv_id": {"type": "string"},
                            "model": {"type": "string"},
                            "timeout_min": {"type": "number"},
                            "depends_on": {"type": "array", "items": {"type": "string"}},
                            "serial_group": {"type": "string"},
                        },
                        "required": ["dir", "brief_text"],
                    },
                },
                "max_parallel": {"type": "integer", "description": "最大并发数（默认 8，上限 15）", "default": 8},
                "auto_prepare_pool": {"type": "boolean", "description": "是否按并发宽度自动补建空闲槽位（默认 true）", "default": True},
                "retries": {"type": "integer", "description": "瞬态 exit 13/14 自动重试次数（默认 1）", "default": 1},
                "background": {"type": "boolean", "description": "是否异步返回 batch_id 与 wait_cmd（默认 true）", "default": True},
                "wait_seconds": {"type": "number", "description": "同步模式下最多等待秒数（默认 145，上限 165）", "default": 145},
                "max_result_chars": {"type": "integer", "description": "单任务 result.md 返回截断上限（默认 6000）", "default": 6000},
            },
            "required": ["tasks"],
        },
    },
    {
        "name": "followup",
        "description": (
            "在已有 Gemini App 对话（conv_id）中继续追问。默认最多等待 145 秒，超时不杀进程转为返回 running；"
            "传 background=true 可异步后台执行。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "conv_id": {"type": "string", "description": "要追问的会话 ID"},
                "dir": {"type": "string", "description": "目标项目文件夹绝对路径"},
                "text": {"type": "string", "description": "追问内容"},
                "timeout": {"type": "number", "description": "后台任务自身总超时（分钟），默认 15", "default": 15},
                "timeout_min": {
                    "type": "number",
                    "description": "可选：显式指定分钟单位的后台总超时（优先于 timeout）",
                },
                "model": {
                    "type": "string",
                    "description": "可选：模型策略，默认 strongest（每次自动枚举当前客户端可用模型并切至最新、最强旗舰档，主动排除 Hydrogen/氦/Flash/Lite 等小参数模型；未来 Google 更新模型自动升级）",
                },
                "background": {
                    "type": "boolean",
                    "description": "是否异步后台派发（仅短检不阻塞），默认 false",
                    "default": False,
                },
                "wait_seconds": {
                    "type": "number",
                    "description": "同步模式下 MCP 最多等待秒数（默认 145，上限 165；超时不杀任务，转为返回 running）",
                    "default": 145,
                },
            },
            "required": ["conv_id", "dir", "text"],
        },
    },
    {
        "name": "status",
        "description": "查看 GeminiDock 单任务、多任务或批次状态（仅在需要即时检查或验收时调用，禁止配合定时器循环轮询）。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "all": {"type": "boolean", "description": "是否包含全部历史任务（未传 task_id/task_ids/batch_id 时生效）", "default": False},
                "task_id": {"type": "string", "description": "可选，指定任务 ID 或 PID 查询单任务详情与 result.md"},
                "task_ids": {"type": "array", "items": {"type": "string"}, "description": "可选，一次查询多个任务状态"},
                "batch_id": {"type": "string", "description": "可选，查询指定批次全部子任务状态与摘要"},
                "max_result_chars": {"type": "integer", "description": "单个 result.md 文本截断上限（默认 12000）", "default": 12000},
            },
        },
    },
]


def _cleanup_old_files(folder: Path, max_age_sec: float = BRIEF_TTL_SECONDS) -> None:
    if not folder.is_dir():
        return
    cutoff = time.time() - max_age_sec
    for item in folder.iterdir():
        try:
            if item.is_file() and item.stat().st_mtime < cutoff:
                item.unlink()
        except OSError:
            continue


def _read_json_safe(path: Path) -> dict:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _find_task_by_pid(pid: int) -> dict:
    tasks_dir = STATE_DIR / "tasks"
    if not tasks_dir.is_dir():
        return {}
    for path in sorted(tasks_dir.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True):
        data = _read_json_safe(path)
        if data.get("pid") == pid:
            return data
    return {}


def _find_conv_id_for_result(result_path: str) -> str:
    tasks_dir = STATE_DIR / "tasks"
    if not tasks_dir.is_dir() or not result_path:
        return ""
    for path in sorted(tasks_dir.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True):
        data = _read_json_safe(path)
        if data.get("result_path") == result_path and data.get("conv_id"):
            return str(data["conv_id"])
    return ""


def _read_text_safe(path_str: str) -> str:
    if not path_str:
        return ""
    p = Path(path_str)
    if p.is_file():
        return p.read_text(encoding="utf-8", errors="replace")
    return ""


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _resolve_timeout_minutes(args: dict) -> float:
    raw = args.get("timeout_min")
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        raw = args.get("timeout")
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return 15.0
    val = float(raw)
    if val <= 0:
        raise ValueError("timeout/timeout_min 必须大于 0")
    return val


def _resolve_wait_seconds(args: dict) -> float:
    raw = args.get("wait_seconds")
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return DEFAULT_WAIT_SECONDS
    return float(raw)


def _require_str_arg(args: dict, key: str) -> str:
    val = args.get(key)
    if not isinstance(val, str) or not val.strip():
        raise ValueError(f"缺少必填字符串参数: {key}")
    return val


def _build_running_payload(pid: int, task_meta: dict, conv_id: str, log_path: Path, reason: str) -> dict:
    found_cid = conv_id or str(task_meta.get("conv_id") or "")
    result_path = str(task_meta.get("result_path") or "")
    tid = str(task_meta.get("task_id") or "")
    wait_target = tid or str(pid)
    wait_cmd = f"gemini-app-run wait {wait_target}"
    return {
        "status": "running",
        "pid": pid,
        "task_id": tid,
        "conv_id": found_cid,
        "result_path": result_path,
        "log_path": str(log_path),
        "wait_cmd": wait_cmd,
        "message": f"{reason} 禁止使用定时器轮询！请直接调用后台命令执行 `{wait_cmd}`，完成将零 Token 自动唤醒。",
    }


def _run_dispatch(
    project_dir: str,
    brief_text: str,
    timeout: float,
    conv_id: str = "",
    background: bool = False,
    wait_seconds: float = DEFAULT_WAIT_SECONDS,
    model: str = "",
) -> dict:
    briefs_dir = STATE_DIR / "mcp-briefs"
    logs_dir = STATE_DIR / "mcp-logs"
    briefs_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)
    _cleanup_old_files(briefs_dir)
    _cleanup_old_files(logs_dir)

    stamp = _next_stamp()
    brief_path = briefs_dir / f"brief-{stamp}.md"
    brief_path.write_text(brief_text, encoding="utf-8")
    out_path = logs_dir / f"out-{stamp}.log"
    log_path = logs_dir / f"run-{stamp}.log"

    cmd = [str(CLI_BIN), "--dir", project_dir, "--brief", str(brief_path), "--timeout", str(timeout)]
    if conv_id:
        cmd.extend(["--conv-id", conv_id])
    if (model or "").strip():
        cmd.extend(["--model", model.strip()])

    out_file = out_path.open("w", encoding="utf-8")
    log_file = log_path.open("w", encoding="utf-8")
    try:
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=out_file,
            stderr=log_file,
            text=True,
            env=_subprocess_env(),
            start_new_session=True,
        )
    finally:
        out_file.close()
        log_file.close()

    effective_wait = BACKGROUND_PROBE_SECONDS if background else min(max(0.1, float(wait_seconds)), MAX_SYNC_WAIT_SECONDS)
    deadline = time.monotonic() + effective_wait
    rc: int | None = None
    while True:
        rc = proc.poll()
        if rc is not None:
            break
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(0.25, remaining))

    task_meta = _find_task_by_pid(proc.pid)
    if rc is None:
        # 仍在后台运行：短暂探测一次已落盘的 task_id/conv_id，若探测期间已退出则直接转入完成/报错分支
        if not task_meta:
            probe_end = time.monotonic() + 1.5
            while time.monotonic() < probe_end:
                rc = proc.poll()
                if rc is not None:
                    break
                task_meta = _find_task_by_pid(proc.pid)
                if task_meta:
                    break
                time.sleep(0.05)
        else:
            rc = proc.poll()

    if rc is None:
        threading.Thread(target=_reap_detached_proc, args=(proc, out_path), daemon=True).start()
        reason = (
            "任务已转入后台执行，请勿重派；稍后调用 status(task_id=...) 或读取 result_path 验收。"
            if background
            else f"已等待 {effective_wait:.0f}s 任务仍在后台运行（已避免触发 3 分钟 MCP 超时），请勿重派；稍后调用 status(task_id=...) 查看进度。"
        )
        payload = _build_running_payload(proc.pid, task_meta, conv_id, log_path, reason)
        return {"content": [{"type": "text", "text": json.dumps(payload, ensure_ascii=False, indent=2)}]}

    # 进程已结束：清理临时 brief 与 stdout 暂存并读取结果
    stdout_text = _read_text_safe(str(out_path)).strip()
    stderr_text = _read_text_safe(str(log_path)).strip()
    try:
        brief_path.unlink(missing_ok=True)
        out_path.unlink(missing_ok=True)
    except OSError:
        pass

    if rc != 0:
        err = stderr_text or stdout_text or f"exit {rc}"
        return {"isError": True, "content": [{"type": "text", "text": f"执行失败 (exit {rc}): {err}"}]}

    # stdout 与 stderr 已分离，优先取 stdout 最后一行，再回退 task_meta.result_path，彻底不受 stderr 提示日志干扰
    result_path = ""
    if stdout_text:
        cand = stdout_text.splitlines()[-1].strip()
        if cand and (Path(cand).is_file() or not task_meta.get("result_path")):
            result_path = cand
    if not result_path:
        result_path = str(task_meta.get("result_path") or "")

    result_text = _read_text_safe(result_path)
    found_cid = conv_id or str(task_meta.get("conv_id") or "") or _find_conv_id_for_result(result_path)
    payload = {
        "status": "done",
        "task_id": str(task_meta.get("task_id") or ""),
        "result_path": result_path,
        "conv_id": found_cid,
        "result": result_text,
    }
    if task_meta.get("model_tier"):
        payload["model_tier"] = str(task_meta["model_tier"])
    return {"content": [{"type": "text", "text": json.dumps(payload, ensure_ascii=False, indent=2)}]}


def _find_task_by_id(tid: str) -> dict:
    tasks_dir = STATE_DIR / "tasks"
    if not tasks_dir.is_dir() or not tid:
        return {}
    exact = tasks_dir / f"{tid}.json"
    if exact.is_file():
        return _read_json_safe(exact)
    for path in sorted(tasks_dir.glob(f"{tid}*.json"), key=lambda p: p.stat().st_mtime, reverse=True):
        data = _read_json_safe(path)
        if str(data.get("task_id") or "") == tid:
            return data
    for path in sorted(tasks_dir.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True):
        data = _read_json_safe(path)
        if str(data.get("task_id") or "") == tid or str(data.get("pid") or "") == tid:
            return data
    return {}


def _truncate_result(text: str, max_chars: int) -> tuple[str, bool]:
    if not text or max_chars <= 0 or len(text) <= max_chars:
        return text, False
    head_len = max(1, int(max_chars * 0.65))
    tail_len = max(1, max_chars - head_len)
    omitted = len(text) - head_len - tail_len
    return f"{text[:head_len]}\n\n... [已截断 {omitted} 字符，完整内容见 result_path] ...\n\n{text[-tail_len:]}", True


def _single_task_status_payload(tid: str, max_chars: int) -> dict | None:
    meta = _find_task_by_id(tid)
    if not meta:
        return None
    status_val = str(meta.get("status") or meta.get("app_state") or "unknown")
    error_val = str(meta.get("error") or "")
    pid_raw = meta.get("pid")
    try:
        pid_int = int(pid_raw) if pid_raw is not None else 0
    except (TypeError, ValueError):
        pid_int = 0
    if status_val in ("queued", "dispatching", "running") and pid_int > 0 and not _pid_alive(pid_int):
        refreshed = _find_task_by_id(tid)
        if refreshed:
            meta = refreshed
            status_val = str(meta.get("status") or meta.get("app_state") or "unknown")
            error_val = str(meta.get("error") or "")
        if status_val in ("queued", "dispatching", "running"):
            status_val = "exited"
            error_val = error_val or "轮询进程已异常退出"
    result_path = str(meta.get("result_path") or "")
    result_text, truncated = _truncate_result(_read_text_safe(result_path), max_chars)
    payload = {
        "task_id": str(meta.get("task_id") or tid),
        "status": status_val,
        "conv_id": meta.get("conv_id") or "",
        "dir": meta.get("dir") or "",
        "pid": meta.get("pid"),
        "elapsed_sec": meta.get("elapsed_sec"),
        "error": error_val,
        "exit_code": meta.get("exit_code"),
        "result_path": result_path,
        "result": result_text,
    }
    if truncated:
        payload["result_truncated"] = True
    if meta.get("model_tier"):
        payload["model_tier"] = str(meta["model_tier"])
    return payload


def _run_dispatch_batch(args: dict) -> dict:
    raw_tasks = args.get("tasks")
    if not isinstance(raw_tasks, list) or not raw_tasks:
        raise ValueError("tasks 必须是非空数组")
    max_parallel = int(args.get("max_parallel", 8)) if args.get("max_parallel") is not None else 8
    auto_prepare = bool(args.get("auto_prepare_pool", True))
    retries = int(args.get("retries", 1)) if args.get("retries") is not None else 1
    background = bool(args.get("background", True))
    max_chars = int(args.get("max_result_chars", 6000)) if args.get("max_result_chars") is not None else 6000
    spec = {
        "tasks": raw_tasks,
        "max_parallel": max_parallel,
        "auto_prepare_pool": auto_prepare,
        "retries": retries,
    }
    norm = batch_runner.validate_and_normalize_spec(spec)
    batch_id = norm["batch_id"]
    batches_dir = STATE_DIR / "batches"
    batches_dir.mkdir(parents=True, exist_ok=True)
    spec_path = batches_dir / f"{batch_id}.spec.json"
    spec_path.write_text(json.dumps(norm, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    cmd = [
        str(CLI_BIN),
        "batch",
        "--spec", str(spec_path),
        "--batch-id", batch_id,
        "--max-chars", str(max(200, max_chars)),
        "--json",
    ]
    if background:
        cmd.append("--detach")
        proc = subprocess.run(cmd, capture_output=True, text=True, env=_subprocess_env(), timeout=20)
        text = (proc.stdout or proc.stderr or "").strip()
        return {"isError": proc.returncode != 0, "content": [{"type": "text", "text": text or f"exit {proc.returncode}"}]}

    effective_wait = min(max(0.5, float(_resolve_wait_seconds(args))), MAX_SYNC_WAIT_SECONDS)
    cmd_detach = cmd + ["--detach"]
    p_det = subprocess.run(cmd_detach, capture_output=True, text=True, env=_subprocess_env(), timeout=20)
    if p_det.returncode != 0:
        return {"isError": True, "content": [{"type": "text", "text": (p_det.stderr or p_det.stdout or "batch 启动失败").strip()}]}
    state_file = batches_dir / f"{batch_id}.json"
    deadline = time.monotonic() + effective_wait
    while time.monotonic() < deadline:
        bdata = _read_json_safe(state_file)
        if bdata.get("status") in batch_runner.TERMINAL_BATCH_STATUSES:
            return {"content": [{"type": "text", "text": json.dumps(bdata, ensure_ascii=False, indent=2)}]}
        time.sleep(0.8)
    bdata = _read_json_safe(state_file)
    bdata["wait_cmd"] = f"gemini-app-run wait --batch {batch_id}"
    bdata["message"] = (
        f"批次仍在后台运行（已等待 {effective_wait:.0f}s），禁止使用定时器轮询！"
        f"请调用后台命令执行 `{bdata['wait_cmd']}`。"
    )
    return {"content": [{"type": "text", "text": json.dumps(bdata, ensure_ascii=False, indent=2)}]}


def _run_status(
    show_all: bool = False,
    task_id: str = "",
    task_ids: list[str] | None = None,
    batch_id: str = "",
    max_result_chars: int = DEFAULT_MAX_RESULT_CHARS,
) -> dict:
    bid = (batch_id or "").strip()
    if bid:
        bfile = STATE_DIR / "batches" / f"{bid}.json"
        if not bfile.is_file():
            return {"isError": True, "content": [{"type": "text", "text": f"未找到批次记录：{bid}"}]}
        bdata = _read_json_safe(bfile)
        tasks = bdata.get("tasks") or []
        bdata["tasks"] = batch_runner._attach_previews(tasks, max(200, int(max_result_chars)))
        return {"content": [{"type": "text", "text": json.dumps(bdata, ensure_ascii=False, indent=2)}]}

    if task_ids and isinstance(task_ids, list):
        items = []
        for t in task_ids:
            t_str = str(t or "").strip()
            if not t_str:
                continue
            p = _single_task_status_payload(t_str, max(200, int(max_result_chars)))
            items.append(p if p is not None else {"task_id": t_str, "status": "not_found"})
        return {"content": [{"type": "text", "text": json.dumps({"tasks": items}, ensure_ascii=False, indent=2)}]}

    tid = (task_id or "").strip()
    if tid:
        payload = _single_task_status_payload(tid, max(200, int(max_result_chars)))
        if payload is None:
            return {"isError": True, "content": [{"type": "text", "text": f"未找到任务记录：{tid}"}]}
        return {"content": [{"type": "text", "text": json.dumps(payload, ensure_ascii=False, indent=2)}]}

    cmd = [str(CLI_BIN), "status"]
    if show_all:
        cmd.append("--all")
    proc = subprocess.run(cmd, capture_output=True, text=True, env=_subprocess_env())
    text = (proc.stdout or proc.stderr or "").strip()
    return {
        "isError": proc.returncode != 0,
        "content": [{"type": "text", "text": text or f"exit {proc.returncode}"}],
    }


def handle_request(req: dict) -> dict | None:
    method = req.get("method")
    req_id = req.get("id")
    params = req.get("params") or {}

    if method == "notifications/initialized" or req_id is None:
        return None

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": SERVER_INFO,
            },
        }
    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}
    if method == "tools/call":
        name = params.get("name")
        raw_args = params.get("arguments")
        if raw_args is None:
            args = {}
        elif isinstance(raw_args, dict):
            args = raw_args
        else:
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": "Invalid params: arguments must be an object"}}
        try:
            if name == "dispatch":
                res = _run_dispatch(
                    _require_str_arg(args, "dir"),
                    _require_str_arg(args, "brief_text"),
                    _resolve_timeout_minutes(args),
                    background=bool(args.get("background", False)),
                    wait_seconds=_resolve_wait_seconds(args),
                    model=str(args.get("model") or ""),
                )
            elif name == "dispatch_batch":
                res = _run_dispatch_batch(args)
            elif name == "followup":
                res = _run_dispatch(
                    _require_str_arg(args, "dir"),
                    _require_str_arg(args, "text"),
                    _resolve_timeout_minutes(args),
                    conv_id=_require_str_arg(args, "conv_id"),
                    background=bool(args.get("background", False)),
                    wait_seconds=_resolve_wait_seconds(args),
                    model=str(args.get("model") or ""),
                )
            elif name == "status":
                raw_tids = args.get("task_ids")
                if raw_tids is not None and not isinstance(raw_tids, list):
                    raise ValueError("task_ids 必须是字符串数组")
                raw_max = args.get("max_result_chars")
                max_chars = int(raw_max) if raw_max is not None else DEFAULT_MAX_RESULT_CHARS
                res = _run_status(
                    bool(args.get("all", False)),
                    task_id=str(args.get("task_id") or ""),
                    task_ids=raw_tids,
                    batch_id=str(args.get("batch_id") or ""),
                    max_result_chars=max_chars,
                )
            else:
                return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Unknown tool: {name}"}}
        except (TypeError, ValueError) as exc:
            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32602, "message": f"Invalid params: {exc}"}}
        return {"jsonrpc": "2.0", "id": req_id, "result": res}

    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}


def _emit_json(payload: dict) -> None:
    line = json.dumps(payload, ensure_ascii=False) + "\n"
    with _STDOUT_LOCK:
        sys.stdout.write(line)
        sys.stdout.flush()


def _dispatch_worker(req: dict) -> None:
    try:
        resp = handle_request(req)
    except Exception as exc:
        req_id = req.get("id")
        if req_id is None:
            return
        resp = {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32603, "message": f"Internal error: {exc}"}}
    if resp is not None:
        _emit_json(resp)


def main() -> int:
    # 轻量并发处理 tools/call，确保长时 dispatch/followup 等待期间同一 stdio 连接上的 status/ping 立即响应
    with concurrent.futures.ThreadPoolExecutor(max_workers=16, thread_name_prefix="mcp-worker") as pool:
        for raw in sys.stdin:
            line = raw.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
            except json.JSONDecodeError as exc:
                _emit_json({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": f"Parse error: {exc}"}})
                continue
            method = req.get("method")
            if method == "tools/call":
                pool.submit(_dispatch_worker, req)
            else:
                _dispatch_worker(req)
    return 0


if __name__ == "__main__":
    sys.exit(main())
