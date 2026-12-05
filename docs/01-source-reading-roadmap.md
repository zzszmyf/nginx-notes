# 从源码学习 nginx：一条可执行的路线

## 0. 先建立地图

nginx 源码约 20 万行，主要目录：

| 目录 | 内容 |
|---|---|
| `src/core` | 基础设施：内存池、buffer、容器、配置解析、cycle、模块机制 |
| `src/event` | 事件框架与各平台事件模块；`quic/` 为 QUIC 实现 |
| `src/http` | HTTP 协议栈、upstream、`v2/`、`v3/`、各类 module |
| `src/stream` | TCP/UDP 四层代理 |
| `src/os/unix` | 进程、信号、共享内存、sendfile、各平台适配 |
| `src/mail` | 邮件代理（历史模块，可跳过） |

阅读原则：

- 不要线性通读，每次只回答一个具体问题。
- 用两条主线串起来：**一个连接的生命周期**、**一个请求的生命周期**。
- 每读一层，都配一个可验证的小实验，否则很容易“看懂了但说不出来”。

---

## 第 0 层：基础设施（1～2 周）

nginx 所有代码都建立在这套自研基础设施上，不先理解它们，后面会处处卡壳。

| 主题 | 入口 | 学什么 |
|---|---|---|
| 内存池 | `src/core/ngx_palloc.c` | lifetime 模型：一次请求一个 pool，小对象池内分配、大块直接 malloc；`ngx_pcalloc` / `ngx_pnalloc` 的语义 |
| 缓冲区 | `src/core/ngx_buf.c`、`ngx_buf.h` | `pos/last/temporary/memory/in_file` 表示数据在内存还是文件；buf 所有权如何流转 |
| 容器 | `ngx_array.c`、`ngx_list.c`、`ngx_hash.c`、`ngx_rbtree.c`、`ngx_radix_tree.c`、`ngx_queue.c`、`ngx_string.c` | 侵入式链表、手写哈希、定时器用的红黑树、前缀树 |
| Slab / 共享内存 | `src/core/ngx_slab.c`、`ngx_shmem.c` | worker 间共享的 `limit_req`、`proxy_cache` zone 如何分配内存 |
| 字符串与解析 | `ngx_string.c`、`ngx_parse*.c`、`ngx_inet.c` | 性能敏感场景下手写 strlen、大小写比较、IP 解析的写法 |

**这一层的价值**：这是 nginx 风格的“C 工程范式”，对任何 C/C++ 系统编程都有直接迁移价值。

**验证**：用 pool + array + rbtree 写一个小 demo，接入 nginx 编译流程。

---

## 第 1 层：事件驱动与进程模型（2～3 周，核心）

这是 nginx 高并发的“根”，也是学习价值最高的一块。

### 事件框架

- `src/event/ngx_event.c`、`ngx_event.h`
- 重点看事件模块抽象的边界：`ngx_event_actions`（add/del/process_events）
- `ngx_event_posted` 延迟队列：把回调推迟到本轮事件处理之后执行，避免递归和重入
- 定时器：`ngx_event_timer_rbtree`（红黑树实现的最小堆），`ngx_event_expire_timers` 如何批量触发
- 平台实现：`src/event/modules/ngx_epoll_module.c`，对比 `ngx_kqueue_module.c`（macOS 可跑），学习“同一抽象、多种实现”的接口设计

### accept 与惊群

- `src/event/ngx_event_accept.c`、`ngx_event.c`
- 重点：accept mutex、`SO_REUSEPORT`、`NGX_USE_ACCEPT_MUTEX`

### 进程生命周期

- `src/os/unix/ngx_process_cycle.c`、`ngx_process.c`、`ngx_channel.c`、`src/core/ngx_cycle.c`
- master/worker 如何启动
- 热重载：`ngx_init_cycle` 的交接
- 信号处理、平滑升级

### 事件数据流

- `src/event/ngx_event_pipe.c`
- upstream 的大块数据在内存与磁盘之间搬运的核心

**验证**：

- `strace -f` 启动 nginx，观察 fork / epoll_wait / signalfd
- gdb 给 `ngx_epoll_process_events` 下断点，看一次连接从 accept 到 read 的完整调用链

---

## 第 2 层：配置系统与模块机制（1～2 周，最能体现设计功力）

nginx 的可扩展性几乎全部来自这一层。

- `src/core/ngx_conf_file.c`：指令表的递归下降解析，`ngx_conf_handler` 如何按模块查找指令
- `src/core/ngx_module.h/.c`、`ngx_http_config.h`：模块 struct 布局、生命周期钩子 `create_conf / init_conf / preconfiguration / postconfiguration`、`ngx_module_t` 的编译期插入
- `src/http/ngx_http.c`：HTTP 模块如何注册 phase handler、filter、`NGX_HTTP_MODULE` 类型
- `src/http/ngx_http_script.c`：`proxy_pass`、`rewrite` 里的“复杂值”如何被**编译成字节码**

**这一层的价值**：展示了如何用 C 内置“插件系统”——静态链接、指令表、模块间依赖。

**验证**：写一个最简单的 `ngx_http_hello_module`，包含 handler + directive + conf 结构。这是投入产出比最高的练习。

---

## 第 3 层：HTTP 协议栈（3～4 周）

按“一个请求的完整路径”来读：

1. **请求状态机**：`src/http/ngx_http_request.c`
   `ngx_http_wait_request_handler → ngx_http_process_request_line → ngx_http_process_request_headers → ngx_http_process_request`
2. **手写 HTTP parser**：`src/http/ngx_http_parse.c`
   经典手写状态机。重点看“边界被切开”时如何处理，`NGX_AGAIN` 与 `NGX_DONE` 的区别。这是学习网络协议解析的最佳范例之一。
3. **Phase 引擎**：`src/http/ngx_http_core_module.h:110` 附近的 `NGX_HTTP_POST_READ_PHASE ... NGX_HTTP_LOG_PHASE`
   理解 rewrite / access / content 各阶段如何调度，`NGX_DECLINED / NGX_DONE` 如何流转。
4. **Filter 链**：`ngx_http_core_module.c` 里 `ngx_http_top_header_filter / ngx_http_top_body_filter` 的链表构建；`ngx_http_write_filter_module.c`、`ngx_output_chain.c` 的发送路径。
5. **subrequest**：`ngx_http_postpone_filter_module.c`，配合 `ssi`、`auth_request` 理解。
6. **upstream**：`ngx_http_upstream.c`（7400 行，**最后再读**）、`ngx_http_upstream_round_robin.c`
   关注连接池、keepalive、失败重试、busy 处理、`ngx_http_upstream_process_header` 的状态机。
7. **变量与脚本**：`ngx_http_variables.c`、`ngx_http_script.c`

**验证**：

- gdb + `--with-debug`，跟一个 `curl` 请求走完整个 phase 链
- 写一个 body filter 模块（例如把响应体里的 `foo` 替换成 `bar`）

---

## 第 4 层：现代协议与进阶（长期）

- **HTTP/2**：`src/http/v2/`
  关注多路复用与流状态机、HPACK（`ngx_http_v2_table.c`）
- **HTTP/3 + QUIC**：`src/http/v3/` + `src/event/quic/`
  当前仓库最近的提交集中在 QUIC（connection id、path migration 等），可顺着 `git log` 读：`ngx_event_quic_migration.c` 处理 path 验证与地址切换，`ngx_event_quic_connid.c` 处理 connection id。这是“协议状态机 + 定时器 + 丢包检测”的组合范例。
- **stream 模块**：`src/stream/`
  HTTP 模块的简化镜像，适合对照巩固模块体系。
- **SSL 层**：`src/event/ngx_event_openssl.c`（7000 行）
  建议当工具书用，不要线性通读。

---

## 方法论（比读哪一块更重要）

1. **带着问题读**：每次只回答一个具体问题，例如“keepalive 连接在哪释放”“worker 崩了 master 为什么能重启”“rewrite 为什么能拿到 `$arg_xxx`”。
2. **一定开 `--with-debug` 并编译**：
   ```sh
   ./configure --with-debug --with-http_v2_module --with-http_v3_module --with-stream
   ```
   把 error_log 设为 debug，一次请求的日志就是一张完美的调用图。
3. **单步调一次完整请求**：理解 nginx 最快的方法。
4. **写模块**：content handler → header/body filter → upstream/balancer → 共享内存 zone。每写一个，前面的抽象才真正变成自己的。
5. **读 commit 与 CHANGES**：nginx 的 commit message 极简但精准，配合 diff 看设计权衡。
6. **画图并产出**：状态机图、phase 流转图、master/worker 生命周期图。能画出来才算真懂。
7. **不要做的事**：
   - 不要从 `ngx_http_upstream.c`、`ngx_event_openssl.c` 开局
   - 不要纠结每个宏的展开
   - 不要试图一次读全

---

## 参考节奏

| 周 | 目标 | 产出 |
|---|---|---|
| 1–2 | 内存池 + buf + 容器 | 笔记 + 手写小 demo |
| 3–5 | 事件框架 + 进程模型 | master/worker + epoll 时序图；gdb 跟一次连接 |
| 6–7 | 配置与模块机制 | 跑通 hello module |
| 8–10 | HTTP 请求路径 + 协议栈 | 一个 body filter；gdb 跟完整 phase 链 |
| 11+ | upstream / HTTP2 / QUIC / stream | 源码笔记或小 patch |

如果只选**一个**切入点：**事件框架 + 进程模型**。它是 nginx 与普通 Web 服务器拉开差距的根本，读懂之后 HTTP 层会像“上层应用”一样容易理解。
