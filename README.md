# MeterGW

Multi-tenant LLM API Gateway & Quota Metering Platform.

## 核心文档

- 架构与失败路径设计：[DESIGN.md](DESIGN.md)
- AI 协作规范与分阶段施工路线：[AGENT.md](AGENT.md)

## 基础设施

```powershell
# 启动 MySQL 8.4 + Redis 7
pnpm infra:up
```
