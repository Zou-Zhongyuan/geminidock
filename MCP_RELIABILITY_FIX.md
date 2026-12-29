# GeminiDock MCP 派发可靠性修复（隔离验证版）

基线：e0f7c71e9387062ebeb22c651f088eb21c1ef572。

## 修复范围

1. 任务号使用 `YYYYMMDD-HHMMSS-<UUID hex>`，跨目录、跨进程不再共享仅秒级的 ID。目录仍原子创建；旧 ID 继续可查询，但多记录匹配时返回明确的错误和候选 PID/目录，不再按修改时间猜测。若重用的 PID 也存在多记录，同样拒绝猜测。
2. `pool-status` 区分 idle、busy、reserved、unusable；`pool-free --json` 增加 reserved_count、unusable_count，total_for_mount 统计全部登记槽位。此指标是本地租约状态，而非实时 AX 校验结果。修复短锁窗口中已释放租约仍被旧排除快照挡住的问题；真实本地忙租约、AX 短暂 busy 都可触发既有有界退避，保留槽位不会被强制回收。
3. 保持既有 2 小时续聊保留策略及纯后台默认不弹窗。需要自动补槽的 MCP dispatch 调用可显式传 `allow_folder_menu: true`，对应 CLI 的 `--allow-folder-menu`。如果只有保留槽位且没有授权创建新会话，默认 exit 13 是预期保护行为，不再误导为全部空闲。
4. 对已 DONE 且已释放租约的续聊，遇到 AX 仍显示进行中时，在派发锁外短暂重查，默认 30 秒（GEMINI_APP_FOLLOWUP_READY_WAIT_SEC 可设置 0–60 秒）。真正活跃租约、需人工确认、找不到会话、等待期间被其他任务使用、或已发送后无法确认的情形不自动重发。每次查询和发送仍在原有锁及总派发时限约束内。

## 示例

普通后台派发仍然默认不弹菜单：

```json
{"dir":"/path/to/project","brief_text":"任务说明","background":true}
```

愿意接受短暂菜单、希望在无可用槽位时补建新会话：

```json
{"dir":"/path/to/project","brief_text":"任务说明","background":true,"allow_folder_menu":true}
```

只读本地池状态：

```sh
gemini-app-run pool-free --dir /path/to/project --json
gemini-app-run pool-status
```

不建议为了提升吞吐直接取消保留期；若明确不需要续聊，原有 GEMINI_APP_RUN_RESERVE_SEC=0 仍可配置。不同状态目录不能彼此共享 AX 派发锁；实际部署仍应让同一 Gemini.app 的派发者共用同一个正式状态目录。

## 实机验证（2026-12-30，macOS 27.3.1）

- 27 项针对性回归全部通过（25.057s）；未运行整个仓库的全部测试。
- MCP stdio 两个不同目录同秒派发：两条独立 UUID task_id、独立 PID 与 conv_id、准确的随机 fixture 标识，均写入 DONE。
- 紧接 A 完成后续聊：15 次 followup-dispatch 锁获取（短查后放锁等待），在原 conv_id 上完成并通过随机标识、FOLLOWUP_OK 和 DONE 校验。
- 2 个保留槽位时：pool-free 显示 free=0、busy=0、reserved=2、unusable=0。MCP 显式 allow_folder_menu=true 后创建第 3 个新会话，dispatch_mode=new_menu、结果正确。
- 全程使用独立 repo、live-state 和 fixtures，live-smoke 的 helper 包装器排除了所有已知原会话，未安装补丁、未改变正式 Codex 配置、未重启共享 Daemon。保留测试会话与文件供审阅。
