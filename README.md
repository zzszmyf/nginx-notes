# nginx 源码学习笔记

记录 nginx 源码的阅读路线，以及从 nginx 设计中提炼出的、可迁移到深度学习系统 / LLM 推理服务研发的工程思想。

笔记基于本地 nginx master 源码（2026-12 快照）整理，文中的路径均相对于 nginx 源码根目录。

## 笔记目录

| 文档 | 内容 |
|---|---|
| [从源码学习 nginx 的路线](docs/01-source-reading-roadmap.md) | 按依赖顺序分 5 层：基础设施、事件与进程、配置与模块、HTTP 协议栈、现代协议；附阅读方法与节奏 |
| [nginx 对 LLM 系统研发的价值](docs/02-llm-serving-mapping.md) | 事件循环 / 内存 / 缓存 / upstream / 限流 / 进程模型与 LLM 推理服务的对应关系，以及明确帮不上忙的部分 |
| [事件循环与流式背压](docs/03-event-loop-and-backpressure.md) | 逐函数走读主循环、epoll ET、accept、读写路径与 buffer 所有权；SSE 缓冲实测；映射到 LLM token 流式服务 |

## 这个仓库回答的两个问题

1. 想系统提升 C / 系统编程水平，nginx 源码应该从哪读、按什么顺序读？
2. 想做 LLM 推理系统 / AI 基础设施，nginx 里哪些设计值得借鉴？

## 学习进度

- [ ] 第 0 层：基础设施（内存池 / buffer / 容器 / slab）
- [ ] 第 1 层：事件驱动与进程模型
- [ ] 第 2 层：配置系统与模块机制
- [ ] 第 3 层：HTTP 协议栈
- [ ] 第 4 层：HTTP/2、HTTP/3 + QUIC、stream

## 待做的小实验

- [ ] 用 `--with-debug` 编译，gdb 跟一次完整请求
- [ ] 写一个 content handler 模块
- [ ] 写一个 body filter 模块
- [ ] 用 `limit_req` 的思路实现一个 token bucket 原型
- [ ] 模拟 prefix cache 的淘汰与防击穿
- [x] 对比 nginx 默认 `proxy_buffering on` 与 `off` 下的 SSE 流式行为

## 参考

- nginx 源码：<https://github.com/nginx/nginx>
- nginx 官方文档：<https://nginx.org/en/docs/>
- nginx 开发指南：<https://nginx.org/en/docs/dev/development_guide.html>
