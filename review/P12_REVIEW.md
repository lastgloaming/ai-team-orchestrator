# P8–P12 独立离线复核 · 2026-12-28

**结论：暂缓发布。** 现有测试与安装验证通过。四个新增边界场景暴露了回滚失败、重发和回执误判。当前停机约束与跨系统支持也有明确边界。本次没有修改产品逻辑或启用外部服务。

## 复核基线

确认单一父提交链从 main 22f5972213cf2bbbd8727c9e30f08205a1e752f6 依次经过 P8 30a8fc9、P9 996b75d、P10 95c3a06、P11 a599134，到 P12 84568ae6fc0fba4de147635ce4b0a7a1871ce1d2。按 Git 对象逐个核对 77 个文件和模式，本地 git write-tree 得到 56a8becce68e8d81e02b6c1691ef4c0da9566bd5，与远端一致。测试的是合并五阶段后的候选树。

Linux，Python 3.12.16，合成数据，临时目录，模拟传输。独立运行 227 项测试通过，含 50 轮、200 次投递、600 分片、150 次端点同步、350 条消息。安装脚本检查了 CLI、wheel、全新环境中的 23 个模块和关闭状态下的离线自检。上述数量不代表真实设备或线上消息。

```bash
python3.12 -B -W error -m py_compile orchestrator/*.py tests/*.py
python3.12 -B -W error -m unittest discover -s tests -v
bash scripts/check_v1_install.sh
bash scripts/check_p12_package.sh
python3.12 -B review/probe_p12.py
python3.12 -B review/probe_receipts.py
```

最后两项是独立观察脚本，输出实际状态，不能将其退出码作为产品通过依据。

## 必须处理的四个复现结果

1. **回滚无法恢复原文件**。upgrade_rollback.py 的 StateManager._restore（166 行起）。迁移把普通文件 queue 改为同名目录并写入子项，然后抛出异常。回滚删除子项后仍留下目录，写回旧文件发生 IsADirectoryError，原内容未自动恢复。应先在独立目录重建并校验完整快照，再切换状态。补测文件和目录互换、恢复中断与重启，要求原清单逐字节一致。
2. **对账标识冲突仍准许重发**。delivery.py 的 reconcile（604、638 行）。模拟发送超时后，接收方返回 NOT_FOUND 并明确携带另一任务的 key 和投递 ID。引擎转为 STAGED，retry 触发第二次发送。对矛盾或无法确认的回执应维持未确认状态并记录异常。仅允许确实对应本次请求的否定结果授权重试。补测错 ID、错 key 和迟到回执。
3. **外层成功掩盖内层拒绝**。delivery.py 的 _apply_send_response（569 行）接受外层 ACKED、内部 ACK 状态 REJECTED 的组合，返回 ACKED。应统一同步返回、异步 record_ack 和对账路径的状态校验。冲突不得记成功，合法拒绝必须一致落账。
4. **模拟端重复请求产生假成功**。adapters.py 的 SimulatedHub.send（107 行）。对不存在的资源提交期望版本 4，首次 REJECTED，原样重复得到 ACKED，实际应用次数为零。应持久保留原冲突结论并稳定重放。修正模拟端后重跑跨端重试和冲突隔离测试。本项只证明模拟端行为。

## 另外两项上线边界

- control_panel.py 的 guarded_send 在停机后拦截了调用，模拟传输次数为 0。直接调用 DeliveryEngine.send 仍触发 1 次。这符合现有包装方法的局部语义。全局停机验收前，必须证明所有实际发送、重试和端点同步入口均受约束。
- delivery.py、control_ingest.py、intake_view.py 直接导入 fcntl。模拟缺少该模块时导入 adapters 失败。尚未做原生 Windows 验收。需明确服务与客户端运行边界，若要在原生 Windows 使用这些模块，需提供适配并进行双端实测。

## 复测通过条件

将四个用例转为带断言的回归，验证恢复内容一致、错误对账零重发、冲突回执零假成功。另行验证停机覆盖、平台兼容性和真实传输。当前未连接真实外部服务、未触发收费、未合并或上线。
