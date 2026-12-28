# AI Team Orchestrator

基于 GitHub 事件模型的云端协调器离线原型。协调规则、任务状态和用量台账均由 Python 和 SQLite 管理。DeepSeek 客户端只提供结构化建议。原型公开的开发接口为 `Orchestrator.process`、`pending`、`claim_next`、`mark_delivered` 和 `Advisor.suggest`。

```bash
python3.12 -B -m unittest discover -s tests -v
```

无需安装依赖、提供密钥或开启服务。GitHub Actions 配置仅运行离线 Mock。生产入口、跨仓库投递及生产持久化需要经批准后设计验收。

- [P0 可行性](docs/FEASIBILITY.md) 和 [架构](docs/ARCHITECTURE.md)
- [协议](docs/PROTOCOL.md)、[权限](docs/PERMISSIONS.md) 和 [安全](docs/SECURITY.md)
- [预算](docs/BUDGET.md)、[测试](docs/TEST_SPEC.md) 和 [变更记录](docs/CHANGELOG.md)
- [P4 认证、唤醒、跨 runner 状态及最小实测方案](docs/P4_PLAN.md)

## v1.0 运行入口

统一私有任务台账、版本化审核队列、终审导出和停机恢复见 [v1.0 安装与运行](docs/V1_RUNBOOK.md)。现有巡检和外部发布不由安装步骤启用。

## P8 整合

只读收件模块与 v1 平台的整合范围，以及只读视图 `orchestrator.intake_view` 的边界，见 [P8 整合说明](docs/P8_INTEGRATION.md)。

## P9 无损投递与恢复

原文与附件的离线无损投递、对账和崩溃恢复见 [P9 说明](docs/P9_DELIVERY.md)。该实现只使用模拟传输，真实传输、发布和收费开关保持关闭。

## P10 端点适配与同步

桌面、笔记本和执行端的离线适配、断网续传、冲突隔离与权限最小化见 [P10 说明](docs/P10_ADAPTERS.md)。该实现只使用模拟传输，真实传输、发布和收费开关保持关闭。

## P11 控制面板

任务、回执、异常、停机与恢复的离线控制面板见 [P11 说明](docs/P11_CONTROL_PANEL.md)。该实现只使用合成数据和模拟传输，真实传输、发布和收费开关保持关闭。

## P12 打包、升级回退与运维

离线安装校验、升级与回退、控制面板巡检、停机恢复，以及待授权实测清单见 [P12 运维说明](docs/P12_OPERATIONS_AND_CHECKLIST.md)。模拟通过不可报上线。
