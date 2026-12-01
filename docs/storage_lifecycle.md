# Top100 本地存储生命周期（2026-11-30）

## 保留与清理边界

| 类型 | 长期规则 |
| --- | --- |
| 正式生产输入、ST 原始公告及审批证据、当前三版最终 CSV、正式清单、现行源码 | 不按时间自动删除；保留现有血缘和全部正式验收证据。市场缓存不因容量大而清空。 |
| 恢复节点 | 保留最近两个已验证可恢复的完整节点，以及每一仍在使用或尚未被新审批替代的血缘节点；恢复身份、精确哈希、审批、源码和清单永久保留。相同未变状态不重复备份。旧且必要的节点可转成一个经逐文件 SHA-256 验证的冷归档；未证实可替代的节点不能自动删除。 |
| 运行临时输出 | 新的可重建临时文件放 `outputs/disposable/<run>/`，写入已审核清理计划；成功验收并满 14 天后可清理。失败/在跑任务的检查点不清理。正式 `outputs/` 根文件和正式工作目录不在自动清理范围。 |
| 新研究 | 保留 `record.md`、参数/源码、输入身份及必要冻结输入、五窗口指标、选定主线/邻近确认线/观察线及正式对照的日序列、审计摘要和复现命令。其余可精确重建的中间流由研究完成者明确列名，满 30 天且通过复现和引用检查后清理。不要仅因文件名含 `daily` 就删除。 |
| Git | 禁止提交新的行情副本、生成目录、测试工作树、压缩包和日志。单个新增或修改 blob 超 5 MiB、一次合计超 25 MiB 须另行审查，不得用跳过 hook 作为常规操作。旧 Git 历史保留；历史重写、删除正式对象、修改远端 SHA 不属于例行清理。 |

## 例行执行

在正式交付通过且无其他写入流程后，至少每周检查一次空间。清理脚本默认仅预览；不存在计划不等于可以全目录删除。

```powershell
& scripts/storage_lifecycle.ps1 -Mode Plan
& scripts/storage_lifecycle.ps1 -Mode Apply
```

`Apply` 仅处理已审核的、已过保留期、Git 未跟踪且已忽略、逐文件 SHA-256 一致、无 reparse point 的单个文件；无法证明则停止。不会扫描并删除未登记的文件或递归目录。计划保存在 `docs/storage_retention_plans/*.json`（用于可审阅的精确清理）或 `.runtime_state/storage_retention/*.json`（本地归档队列）。计划文件 `schema=1`、`entries` 数组，每项包含 `kind`、相对 `path`、`sha256`、带时区的 `not_before`、`reason` 和 `proofs`。

- `archive-copy`：唯一 proof 包含保留的 ZIP 相对路径、ZIP SHA-256、精确 `archive_entry`；脚本读取 ZIP 内成员并验证其与被删除文件字节一致。保留的 archive 本身不列入删除计划。需恢复时，从 ZIP 读取同名成员并核对计划中的原 SHA-256。
- `regenerable`：仅限明确的 disposable 路径或已审查研究的 `daily_outputs` 中间文件；提供 `reconstruction` 命令/依赖说明，以及至少两份独立保留证据（实际源码/冻结输入/研究结论及其 SHA-256）。必须先确认未再被运行、研究或审批引用；选定主线日序列不登记。
- 恢复节点的清理只能在复核了恢复能力后批准。为了旧备份不继续以大量松散文件占空间，可以先执行 `& scripts/archive_storage_backup.ps1 -SnapshotName <exact-directory-name>`，仅支持 60 天以上的一份历史备份，自动逐文件核验压缩档案且只登记已验证的字节相同副本。需要时先看 `Plan`，再 `Apply`；生成归档失败或不节省逻辑容量时不删除原文件。不得将仍在用的恢复点仅凭日期认定可替代。

保存每次实际清理的脚本 JSON 回执及盘符可用空间，定期复核登记队列。未匹配的新大文件先分类，不自动删除。每次测试、迁移和发布结束都应明确本次保留哪些工件、哪些进入到期队列，根目录及历史主数据不能被通用清理工具删除。

Windows 存储维护入口为 `scripts/run_storage_lifecycle_weekly.ps1`。本地资料发布已核实后，由执行者运行该入口的 `-AfterMaintenance -SourceState <生产者状态目录>` 模式。它读取项目盘和生产者盘的可用空间，低于 10 GiB 时标记，结果保存到该次任务已有回执。适用正式交付通过后，现有的 `microcap_validation_closeout.py` 根据来源 ZIP、SHA-256、写入锁和原生证据收尾已确认重复的验证副本。回执分别记录保留工件、原收尾回执和实际可用空间。

独立周日任务 `Microcap-Storage-Lifecycle-Weekly` 保持停用。空闲时可手动运行原入口，使用 `-PreviewOnly` 预览已登记计划。手动模式沿用 Python/Git/SSH 及 Git 锁的占用保护，保存最新 `storage_retention_weekly_last.json`，统计逻辑占用及增长，单组增长超过 512 MiB 时标记。清理使用已明确登记的计划。

## Git 防膨胀门槛

```powershell
python -B scripts/storage_git_guard.py
```

在提交前检查 index 中新增/修改的 blob，而不是只看工作树文件大小。版本化 `.githooks/pre-commit` 可通过 `git config --local core.hooksPath .githooks` 激活（配置前检查已有 hooksPath，不能覆盖已有不同 hooks）。其他克隆及云端开发亦应在提交前执行上述门槛。必要的大型测试夹具或依赖更新应单独审核，不应混在普通维护提交。

截至 2026-11-30，Git 已存历史需要后续单独治理：HEAD 中存在多个历史 60–68 MiB 状态包、数千万字节的详细研究表，以及合法 wheelhouse/测试输入；不得直接修改历史。Git `tmp_*` / `.tmp-*-pack-*` 的清理应按实际组时间和进程/锁状态精确检查，禁止在活动 Git 操作或对象身份不清时删除。正常 pack 和可达对象不由本脚本处理。
