# 事件循环与流式背压

> 源码基线：nginx master（2026-12 快照）。行号以该快照为准，路径相对于 nginx 源码根目录。
>
> 这一篇回答两个问题：
> 1. nginx 一个 worker 的主循环到底长什么样，事件、定时器、连接如何协作？
> 2. 当“生产数据的速度 > 消费数据的速度”时，nginx 如何把背压一层层传回去？这对 LLM 的 token 流式输出意味着什么？

---

## 0. 为什么先读这一层

LLM 推理服务的请求模型和传统 Web 有一个关键区别：**连接长、响应慢、数据是流式的**。

一次生成请求可能持续几十秒，服务端每秒只产出几十个 token；客户端可能读得很快，也可能很慢，甚至中途断开。服务系统必须回答：

- 生成速度超过客户端消费速度时，未发送的 token 放在哪里？放多少？满了怎么办？
- 客户端断开后，如何立刻停止生成、释放 KV cache？
- 如何在同一个事件循环里同时服务成千上万条这样的流，而不被任何一条阻塞？

nginx 的事件循环和 buffer 体系，就是这类问题的一个久经考验的答案。读懂它，比直接读一个 Python 推理框架的 `asyncio` 封装更能看清本质。

---

## 1. 一个 worker 的心跳

主循环在 `src/event/ngx_event.c:195`：

```c
void
ngx_process_events_and_timers(ngx_cycle_t *cycle)
{
    ...
    timer = ngx_event_find_timer();

    if (ngx_use_accept_mutex) {
        ...
        if (ngx_accept_mutex_held) {
            flags |= NGX_POST_EVENTS;
        } else {
            ...
        }
    }

    (void) ngx_process_events(cycle, timer, flags);

    ngx_event_process_posted(cycle, &ngx_posted_accept_events);

    if (ngx_accept_mutex_held) {
        ngx_shmtx_unlock(&ngx_accept_mutex);
    }

    ngx_event_expire_timers();

    ngx_event_process_posted(cycle, &ngx_posted_events);
}
```

一个 worker 的一生就是重复这五步：

```
① 从定时器红黑树里取出“最近一个到期时间”，作为 epoll_wait/kqueue 的超时
② 等待事件（网络 I/O + 超时）
③ 处理 accept 类型的 posted 事件，然后释放 accept mutex
④ 触发所有已到期的定时器
⑤ 处理普通 posted 事件
```

几个关键设计：

### 1.1 定时器不是线程，而是 `epoll_wait` 的超时

`ngx_event_find_timer()`（`src/event/ngx_event_timer.c:33`）取红黑树最小节点，返回距离下一个定时器到期的毫秒数；没有定时器就返回 `NGX_TIMER_INFINITE`，`epoll_wait` 就会一直睡到有网络事件。

所以 nginx 不需要额外的 timer 线程，也不需要每 tick 轮询一遍所有定时器。代价是：**任何耗时操作都会推迟所有定时器**，这也解释了为什么事件循环里禁止阻塞。

### 1.2 posted 事件：把回调推迟，避免递归和重入

`ngx_event_process_posted()`（`src/event/ngx_event_posted.c:19`）只是从队列头取出事件、调用 `ev->handler(ev)`。

为什么需要这个队列？

- 在 `epoll_wait` 返回后直接调用 `rev->handler(rev)` 会让一次事件处理嵌套得很深：读 → 解析 → content handler → filter → 发送 → 可能立刻完成并 finalize 连接，整个调用栈都在同一次 `epoll_wait` 里。
- 把事件放进队列，等本轮 I/O 都收集完再统一执行，可以让“事件收集”和“事件处理”分离，避免在遍历事件数组时修改连接状态导致的复杂重入问题。
- 使用 accept mutex 时，accept 事件必须走 `ngx_posted_accept_events`，这样 worker 可以先释放锁，再慢慢处理新连接（`src/event/ngx_event.c:228-259`）。

`ngx_posted_next_events` 是一个更细的优化：写 filter 发现“本轮已经写出去一些数据、socket 仍然可写”时，会把写事件挂到这个队列（`src/http/ngx_http_write_filter_module.c:335-337`），主循环在下一轮开头把它并入普通 posted 队列并令 `timer = 0`（`src/event/ngx_event.c:241-244`）。效果是：**不等下一次 EPOLLOUT，立刻再试一次发送**，提高吞吐，同时仍然保持“每轮事件处理不重入”的约束。

### 1.3 事件模块的抽象

`ngx_event_actions_t`（`src/event/ngx_event.h:149`）定义了事件模块必须实现的接口：

```c
typedef struct {
    ngx_int_t (*add)(ngx_event_t *ev, ngx_int_t event, ngx_uint_t flags);
    ngx_int_t (*del)(...);
    ngx_int_t (*enable)(...);
    ngx_int_t (*disable)(...);
    ngx_int_t (*add_conn)(ngx_connection_t *c);
    ngx_int_t (*del_conn)(...);
    ngx_int_t (*notify)(ngx_event_handler_pt handler);
    ngx_int_t (*process_events)(ngx_cycle_t *cycle, ngx_msec_t timer,
                                ngx_uint_t flags);
    ngx_int_t (*init)(ngx_cycle_t *cycle, ngx_msec_t timer);
    void      (*done)(ngx_cycle_t *cycle);
} ngx_event_actions_t;
```

Linux 用 epoll，macOS/FreeBSD 用 kqueue，Solaris 用 eventport，最差情况退化为 poll/select。上层的 HTTP/stream 代码完全不感知平台差异。这是“一个抽象、多种实现”的典型范例。

---

## 2. 核心数据结构与不变量

### 2.1 连接 = 两个事件 + 一个内存池

`ngx_connection_t`（`src/core/ngx_connection.h`）把一条 TCP 连接表示为：

- `fd`：套接字
- `read` / `write`：两个 `ngx_event_t`，各自有 handler、ready、timer
- `pool`：连接级内存池
- `buffered`：连接层还有多少数据没写出去
- `recv` / `send_chain`：平台相关的 I/O 函数指针
- `data`：上层协议私有数据（HTTP 里指向 `ngx_http_connection_t`）

`ngx_event_t`（`src/event/ngx_event.h`）的关键字段：

| 字段 | 含义 |
|---|---|
| `handler` | 事件就绪时调用的函数 |
| `data` | 反向指针，通常是 `ngx_connection_t` |
| `ready` | 底层 I/O 是否可立即操作 |
| `active` | 是否注册在事件模块里 |
| `timedout` | 是否因超时被触发 |
| `delayed` | 是否被人为延迟（限速、flush 等） |
| `timer` | 红黑树节点，内嵌在事件里 |
| `queue` | posted 队列节点，内嵌在事件里 |

注意 `timer` 和 `queue` 都是**侵入式**的：一个 `ngx_event_t` 同时可以挂在定时器树和 posted 队列上，不需要额外分配节点。这是 nginx 容器设计的统一风格。

### 2.2 两个 `buffered` 位图

- `c->buffered`：连接级。低 4 位 `NGX_LOWLEVEL_BUFFERED`（`src/core/ngx_connection.h:120`）表示底层 send chain 还有数据；`NGX_HTTP_WRITE_BUFFERED`（`0x10`，`src/http/ngx_http_request.h:151`）表示 HTTP write filter 的 `r->out` 里还有没发完的 chain。
- `r->buffered`：请求级，通常由各个 filter 维护。

后面会看到，这两个标志是“是否还需要注册写事件”的唯一依据。

### 2.3 五条不变量

1. **事件循环线程永不阻塞**。任何 handler 都必须快速返回；文件 I/O、DNS、SSL 握手等都有对应的异步/线程化手段。
2. **一个事件同一时刻只有一个 handler 在跑**。重入通过 posted 队列规避。
3. **未发送的数据有明确所有者**。要么在 `r->out`，要么在 `c->buffered` 对应的底层 chain，要么在 event pipe 的 `busy` 链上。
4. **缓冲区有界**。所有缓冲都有上限（`client_body_buffer_size`、`proxy_buffers`、`busy_size`、`max_temp_file_size`）。
5. **定时器集中管理**。所有超时都进同一棵红黑树，由主循环统一触发。

这五条对写任何高并发服务都成立，不只是 nginx。

---

## 3. epoll：边沿触发与事件就绪

### 3.1 nginx 用的是边沿触发

`src/event/ngx_event.h:325-331`：

```c
#define NGX_READ_EVENT     (EPOLLIN|EPOLLRDHUP)
#define NGX_WRITE_EVENT    EPOLLOUT
#define NGX_LEVEL_EVENT    0
#define NGX_CLEAR_EVENT    EPOLLET
```

`ngx_epoll_init()` 把事件模块标志设为 `NGX_USE_CLEAR_EVENT`（`src/event/modules/ngx_epoll_module.c:371-377`），即 `EPOLLET`。

**边沿触发的铁律**：事件通知只在“状态发生变化”时来一次。如果可读时你只读了一部分就返回，剩下的数据不会再次触发 `EPOLLIN`，连接就卡死了。所以 nginx 的读循环必须一直读到 `EAGAIN`（或读满自己的缓冲区，且后续逻辑显式地不再关心剩余数据）。

### 3.2 `ngx_epoll_process_events`

`src/event/modules/ngx_epoll_module.c:784`：

1. `epoll_wait` 返回事件数组。
2. 用 `data.ptr` 的低位存 `instance`，检测“上一轮已关闭的 fd 的陈旧事件”（`:839-854`）。这是 epoll 编程的经典坑：fd 被关闭、复用后，旧事件可能还在队列里。
3. `EPOLLERR|EPOLLHUP` 时补上 `EPOLLIN|EPOLLOUT`（`:862-873`），保证至少有一个 handler 能观察到错误。
4. 可读：设置 `rev->ready = 1`，如果有 `EPOLLRDHUP` 则设置 `rev->pending_eof`（`:883-889`）。
5. 如果 `flags & NGX_POST_EVENTS`，把事件挂到 posted 队列；否则直接调用 `handler`（`:894-931`）。

注意 `rev->available` 在 epoll 下被设为 `-1`，因为 epoll 不告诉你还有多少字节；kqueue 则能给出准确值。这就是为什么很多代码要判断 `ngx_event_flags & NGX_USE_KQUEUE_EVENT`。

---

## 4. accept：连接如何进入事件循环

### 4.1 启动时预分配

`ngx_event_process_init()`（`src/event/ngx_event.c:632`）在每个 worker 启动时：

- 初始化 posted 队列和定时器树（`:667-673`）；
- 调用事件模块的 `init`（`:675-692`）；
- 预分配 `connection_n` 个 `ngx_connection_t`、`read_events`、`write_events`，串成空闲链表（`:750-796`）。

所以 `worker_connections` 决定了这个 worker 能同时持有多少连接，内存在启动时就固定下来，运行期不再为连接结构体分配内存。

### 4.2 accept 主逻辑

`ngx_event_accept()`（`src/event/ngx_event_accept.c:21`）：

```c
s = accept4(lc->fd, &sa.sockaddr, &socklen, SOCK_NONBLOCK);
```

- 新连接直接是非阻塞的（`accept4`）。
- `EMFILE/ENFILE`：调用 `ngx_disable_accept_events()` 暂时摘掉监听事件，避免事件循环被“accept 失败”刷爆（`:112-130`）。
- `ngx_accept_disabled = connection_n / 8 - free_connection_n`（`:139-140`）：空闲连接少于 1/8 时，这个 worker 主动减少抢 accept 的次数，把连接让给更空闲的 worker。这是**负载感知的准入控制**的雏形。
- 从空闲链表取连接，初始化 pool、sockaddr、log，最后调用 `ls->handler(c)`，也就是 HTTP 模块的 `ngx_http_init_connection`。

### 4.3 accept mutex 与 `SO_REUSEPORT`

`ngx_use_accept_mutex` 在多 worker 时启用（`src/event/ngx_event.c:645-652`）。持有锁的 worker 才注册监听事件；主循环在 `epoll_wait` 前尝试拿锁，拿到后设置 `NGX_POST_EVENTS`，把 accept 事件推后处理，处理完立即释放锁（`:219-259`）。

现代部署更常用 `SO_REUSEPORT`，让内核把连接散列到各 worker，省掉用户态锁竞争。两条路都指向同一个目标：**避免惊群，并让连接分配更均匀**。

---

## 5. 读路径：从可读到请求对象

### 5.1 等待请求

连接建立后，`ngx_http_init_connection()`（`src/http/ngx_http_request.c:211`）设置：

```c
rev->handler = ngx_http_wait_request_handler;
c->write->handler = ngx_http_empty_handler;
```

`ngx_http_wait_request_handler()`（`:377`）做第一件事：

```c
n = c->recv(c, b->last, size);
```

`c->recv` 在 Unix 上指向 `ngx_unix_recv`（`src/os/unix/ngx_recv.c:13`）。当返回 `NGX_AGAIN`（`:438-462`）时：

- 如果还没有定时器，挂上 `client_header_timeout`；
- `ngx_handle_read_event(rev, 0)` 确保读事件注册在事件模块里；
- 如果缓冲区是空的，尝试 `ngx_pfree` 把内存还给系统，避免空闲 keepalive 连接长期占着大 buffer。

这一段是“读侧背压”的第一层：**没数据时不要忙等，挂起事件、设好超时、释放多余内存**。

### 5.2 解析与分发

读到数据后：

```
ngx_http_process_request_line()      src/http/ngx_http_request.c:1115
  → ngx_http_process_request_headers()   :1401
    → ngx_http_process_request()         :2126
      → phase 引擎 → content handler（static / proxy / ...）
```

HTTP parser 是手写状态机，`NGX_AGAIN` 表示“数据不够，下次再来”。它的关键设计是**解析位置和状态都保存在请求对象里**，所以数据可以被任意切分。

### 5.3 读请求体时的背压

`ngx_http_read_client_request_body()`（`src/http/ngx_http_request_body.c:32`）和 `ngx_http_do_read_client_request_body()`（`:295`）的循环：

```c
for ( ;; ) {
    ...
    n = c->recv(c, rb->buf->last, size);

    if (n == NGX_AGAIN) {
        break;
    }
    ...
    rc = ngx_http_request_body_filter(r, &out);
    ...
}
```

当内部缓冲区满了、且下游处理不过来时：

```c
if (rb->busy != NULL) {
    if (r->request_body_no_buffering) {
        if (c->read->timer_set) {
            ngx_del_timer(c->read);
        }

        if (ngx_handle_read_event(c->read, 0) != NGX_OK) {
            return NGX_HTTP_INTERNAL_SERVER_ERROR;
        }

        return NGX_AGAIN;
    }
    ...
}
```

（`:331-353`）

含义很直白：**下游 busy buffer 没清空，就停止读取，重新挂起读事件**。如果是普通的带缓冲 body，则会把数据写临时文件（`ngx_http_write_request_body()`，`:549`），用磁盘换内存。

另一个容易忽略的函数是 `ngx_http_block_reading()`（`src/http/ngx_http_request.c:3195`）：

```c
if ((ngx_event_flags & NGX_USE_LEVEL_EVENT)
    && r->connection->read->active)
{
    if (ngx_del_event(r->connection->read, NGX_READ_EVENT, 0) != NGX_OK) {
        ...
    }
}
```

在 epoll/kqueue 这种边沿触发模式下，它**什么都不做**。因为边缘触发不会因为“还有未读数据”而反复通知；只要把 `read_event_handler` 换成一个空函数，读就自然停了。这是理解 ET 语义之后才能看懂的“无为而治”。

---

## 6. 写路径：filter 链如何形成背压

### 6.1 从 content handler 到 socket

```
content handler
  → ngx_http_send_header()        src/http/ngx_http_core_module.c:1904
  → ngx_http_output_filter()      src/http/ngx_http_core_module.c:1957
    → header filter 链
    → body filter 链
      → ngx_http_write_filter()   src/http/ngx_http_write_filter_module.c:48
        → c->send_chain()         ngx_linux_sendfile_chain.c:50 / ngx_darwin_sendfile_chain.c:31
```

`ngx_http_write_filter` 是整个输出链的最后一环，也是背压的核心。它做四件事：

#### ① 合并小包（但会伤害流式延迟）

```c
if (!last && !flush && in && size < (off_t) clcf->postpone_output) {
    return NGX_OK;
}
```

（`:213-221`）

`postpone_output` 默认 1460 字节。如果一批数据既不是最后一块、也没有 `flush` 标记、总量又小于 1460，就直接返回 `NGX_OK`，把数据留在 `r->out` 里等下次一起发。

**这对 LLM 流式输出是一个直接警告**：如果你只往输出里塞一个几十字节的 SSE event，却没有设置 flush，nginx 可能会把它攒到 1460 字节才发。表现就是“token 不实时”。

不过要注意，`proxy_buffering on` 并不必然导致每个 event 延迟——实测中，chunked 且上游逐块 flush 时，缓冲模式也能及时转发（见 11.3）。真正危险的是“小写入 + 无 flush + 压缩/慢客户端”的组合。要保证实时性，要么让每个 event 带 flush 语义，要么用 `proxy_buffering off` 走非缓冲路径，把是否发送的控制权交给下游消费节奏。

#### ② 限速：`delay` + 定时器

```c
if (r->limit_rate) {
    limit = ...;
    if (limit <= 0) {
        c->write->delayed = 1;
        delay = ...;
        ngx_add_timer(c->write, delay);
        c->buffered |= NGX_HTTP_WRITE_BUFFERED;
        return NGX_AGAIN;
    }
}
```

（`:258-292`）

`limit_rate` 不是靠睡眠实现的，而是把写事件标记为 `delayed`，挂一个定时器，时间到了再继续。事件循环不被阻塞，这是“限速”的正确实现方式。

#### ③ 发送并保留未发完的 chain

```c
chain = c->send_chain(c, r->out, limit);

if (chain == NGX_CHAIN_ERROR) { ... }

for (cl = r->out; cl && cl != chain; /* void */) {
    ln = cl;
    cl = cl->next;
    ngx_free_chain(r->pool, ln);
}

r->out = chain;

if (chain) {
    c->buffered |= NGX_HTTP_WRITE_BUFFERED;
    return NGX_AGAIN;
}
```

（`:299-350`）

`send_chain` 返回**没有发完的部分**。已发送的 chain link 被回收，剩下的继续挂在 `r->out` 上，并设置 `NGX_HTTP_WRITE_BUFFERED`。

#### ④ 注册写事件

`ngx_http_set_write_handler()`（`src/http/ngx_http_request.c:3079`）：

```c
r->write_event_handler = ngx_http_writer;
...
ngx_add_timer(wev, clcf->send_timeout);
ngx_handle_write_event(wev, clcf->send_lowat);
```

`ngx_http_writer()`（`:3112`）在 socket 可写时被调用：

```c
rc = ngx_http_output_filter(r, NULL);
```

把 `r->out` 里剩下的数据再冲一次。如果仍然有缓冲，就重新挂 `send_timeout` 和写事件（`:3162-3170`）；如果发完了，`ngx_http_finalize_request()` 收尾。

`socket 可写 → writer → 再发 → 还有剩余 → 等下一次可写`，这就是写侧的闭环。

### 6.2 写侧背压如何传回上游

写不出去只是结果，关键是**上游读取必须停下来**。nginx 有两条路径：

#### 路径 A：`proxy_buffering off`（非缓冲）

`ngx_http_upstream_process_non_buffered_request()`（`src/http/ngx_http_upstream.c:3956`）的核心结构：

```c
for ( ;; ) {
    if (do_write) {
        if (u->out_bufs || u->busy_bufs || downstream->buffered) {
            rc = ngx_http_output_filter(r, u->out_bufs);
            ...
            ngx_chain_update_chains(r->pool, &u->free_bufs, &u->busy_bufs,
                                    &u->out_bufs, u->output.tag);
        }

        if (u->busy_bufs == NULL) {
            ...
        }
    }

    size = b->end - b->last;

    if (size && upstream->read->ready) {
        n = upstream->recv(upstream, b->last, size);
        ...
    }
}
```

**只有 `u->busy_bufs == NULL` 时才继续从上游读**（`:3992-4017`）。下游没把 buffer 消费完，上游读事件就不会被重新激活。结束时：

```c
if (ngx_handle_read_event(upstream->read, flags) != NGX_OK) { ... }
```

（`:4074`）

还有一个细节：非缓冲路径的 input filter 会给每个 buffer 设置 `cl->buf->flush = 1`（`src/http/ngx_http_upstream.c:4124`），所以每次 `recv` 到的数据都会绕过 write filter 的 `postpone_output`，立即尝试发送。这正是 `proxy_buffering off` 能做到“来多少发多少”的代码依据。

这是最纯粹的流式背压模型：**下游消费能力直接决定上游读取速度**。这也是 SSE 场景常推荐 `proxy_buffering off` 的原因——它去掉了内存/临时文件这一层，让背压端到端地传回上游；但首字节延迟本身不一定因此改善（见 11.3 的实测）。

#### 路径 B：`proxy_buffering on`（缓冲 / event pipe）

缓冲模式下，上游数据进入 `ngx_event_pipe`：

- `ngx_event_pipe()`（`src/event/ngx_event_pipe.c:22`）循环“先写下游、再读上游”。
- `ngx_event_pipe_read_upstream()`（`:104`）在缓冲区用尽时：
  - 如果下游可写且数据不需要缓存，标记 `upstream_blocked` 并停止读（`:250-266`）；
  - 否则把数据写到临时文件，最多到 `max_temp_file_size`（`:268-293`）。
- `ngx_event_pipe_write_to_downstream()`（`:493`）用 `busy_size` 限制“已经交给下游但还没发完”的 buffer 总量（`:590-615`）。

缓冲模式用“磁盘 + 内存在途上限”换解耦：上游可以继续读，直到临时文件写满。代价是额外的内存/磁盘拷贝和延迟。

### 6.3 一张图

```
非缓冲（proxy_buffering off）：

  upstream socket
        │ recv（仅当 busy_bufs 为空）
        ▼
     u->buffer ──► ngx_http_output_filter ──► write_filter ──► send_chain
        ▲                                                     │
        │                                          返回未发完的 chain
        │                                                     ▼
        └──────── busy_bufs 清空后才重新 arm 读事件 ◄──── r->out / c->buffered
```

```
缓冲（proxy_buffering on）：

  upstream socket
        │ 持续读，直到 buf 用尽
        ▼
   event_pipe ──► 内存 buffer / 临时文件（上限 max_temp_file_size）
        │
        ▼
   downstream 可写时写出；busy_size 限制在途量
```

---

## 7. 定时器与 deadline

### 7.1 一棵红黑树

`ngx_event_timer_rbtree`（`src/event/ngx_event_timer.c:13`）是所有定时器的唯一索引。它允许重复 key（注释在 `:16-20`），因为只用来找最小值。

- `ngx_event_find_timer()`（`:33`）：取最小 key，算出距离当前时间的毫秒数，作为 `epoll_wait` 超时。
- `ngx_event_expire_timers()`（`:54`）：循环取最小值，只要到期就删除、置 `ev->timedout = 1`、调用 `ev->handler(ev)`。

注意：定时器回调**就在事件循环里执行**，所以同样不能阻塞。

### 7.2 关键超时

| 超时 | 作用 |
|---|---|
| `client_header_timeout` | 等请求行/请求头 |
| `client_body_timeout` | 两次读 body 之间 |
| `send_timeout` | 两次写操作之间（不是总时长） |
| `read_timeout`（upstream） | 两次读上游之间 |
| `keepalive_timeout` | 空闲 keepalive 连接 |
| `lingering_timeout` | 关闭前排空客户端数据 |

`ngx_http_writer()` 里：

```c
if (wev->timedout) {
    ngx_log_error(NGX_LOG_INFO, c->log, NGX_ETIMEDOUT, "client timed out");
    c->timedout = 1;
    ngx_http_finalize_request(r, NGX_HTTP_REQUEST_TIME_OUT);
    return;
}
```

（`src/http/ngx_http_request.c:3127-3134`）

### 7.3 断连检测

连接在“写响应”期间，读事件并没有闲置：`ngx_http_set_write_handler()` 把 `r->read_event_handler` 设为 `ngx_http_test_reading`（`src/http/ngx_http_request.c:3086-3088`）。

`ngx_http_test_reading()`（`:3213`）会检测 `EPOLLRDHUP` 或一次 `recv` 返回 0，然后设置 `c->error = 1`，让写路径尽快失败并释放资源。

**对 LLM 服务，这是必须照抄的模式**：客户端断开后，读事件会立刻告诉你，你应当取消生成、释放 KV cache，而不是继续算完再丢弃。

---

## 8. 流式协议层：chunked、SSE 与 HTTP/2

### 8.1 chunked

当响应没有 `Content-Length` 且 HTTP/1.1 时，nginx 用 chunked 编码。`ngx_http_chunked_body_filter()`（`src/http/modules/ngx_http_chunked_filter_module.c:107`）为每个 buffer 加 chunk 头和 CRLF。

chunked 只是分帧，不保证“每个 chunk 立刻发出去”；是否立刻发由写 filter 的 `flush` / `postpone_output` 决定。

### 8.2 SSE 与 `proxy_buffering`

SSE 本质是 `Content-Type: text/event-stream` 的长响应，每个事件是一小段文本。要让它实时到达客户端，需要保证两件事：

1. 上游每产生一个事件就 flush；
2. nginx 不把事件攒在缓冲区里。

实践上最稳妥的是：

```nginx
proxy_buffering off;
proxy_http_version 1.1;
proxy_set_header Connection "";
proxy_read_timeout 3600s;
```

或者让上游返回 `X-Accel-Buffering: no`，nginx 会为该响应关闭缓冲（`ngx_http_upstream.c:5410-5440`，`change_buffering` 字段）。

### 8.3 HTTP/2 的流控窗口：真正的 credit-based 背压

HTTP/2 的每个流和整条连接都有发送窗口。`ngx_http_v2_filter_module.c:1144-1150`：

```c
if (limit == 0 || limit > (off_t) h2c->send_window) {
    limit = h2c->send_window;
}

if (limit > stream->send_window) {
    limit = (stream->send_window > 0) ? stream->send_window : 0;
}
```

发送后扣减窗口（`:1244-1247`），收到 `WINDOW_UPDATE` 后恢复（`:2485-2575`、唤醒发送 `:1752-1775`）。

接收侧则维护 `recv_window`，低于 1/4 时补发 `WINDOW_UPDATE`（`src/http/v2/ngx_http_v2.c:982-992`、`:1026-1037`）。

这套机制比“TCP 缓冲区满了就阻塞”更精细：**接收方显式授予发送方信用**。LLM serving 里的 per-request token budget、prefill/decode 配额、KV block 预留，本质上都是同一种 credit 模型。

---

## 9. 完整调用链（一次 SSE 请求）

```
① epoll_wait 返回 EPOLLIN
   src/event/modules/ngx_epoll_module.c:784
② ngx_epoll_process_events 设置 rev->ready，调用/投递 handler
   :883-903
③ ngx_event_accept
   src/event/ngx_event_accept.c:21
④ ngx_http_init_connection
   src/http/ngx_http_request.c:211
   rev->handler = ngx_http_wait_request_handler   :329
⑤ ngx_http_wait_request_handler
   :377
   c->recv(...) 返回 NGX_AGAIN → 挂 client_header_timeout，handle_read_event
   :436-462
⑥ 下一次 EPOLLIN → ngx_http_process_request_line / headers / process_request
   :1115 / :1401 / :2126
⑦ phase 引擎 → content handler（static / proxy）
⑧ ngx_http_send_header / ngx_http_output_filter
   src/http/ngx_http_core_module.c:1904 / :1957
⑨ filter 链 → ngx_http_write_filter
   src/http/ngx_http_write_filter_module.c:48
   c->send_chain(...) 返回未发完的 chain   :299
   有剩余 → c->buffered |= NGX_HTTP_WRITE_BUFFERED, return NGX_AGAIN  :347-350
⑩ ngx_http_set_write_handler
   src/http/ngx_http_request.c:3079
   挂 send_timeout + 写事件  :3098-3102
⑪ EPOLLOUT → ngx_http_writer
   :3112
   ngx_http_output_filter(r, NULL) 继续冲  :3151
   还有缓冲 → 重新挂定时器和写事件  :3162-3170
⑫ 发完 → ngx_http_finalize_request
   :2743
   keepalive / lingering close
   :3000-3074 / :3728
```

注意 ⑨ 和 ⑪ 之间没有“睡眠”，只有“事件”。整个过程中，这个 worker 仍在服务其他几千条连接。

---

## 10. 映射到 LLM 推理服务

| nginx 机制 | LLM serving 中的对应物 | 可迁移的结论 |
|---|---|---|
| 单线程 reactor + posted 队列 | asyncio / uvloop 事件循环、vLLM `AsyncLLMEngine` | 事件循环线程只做 I/O 调度；tokenize、GPU 同步、日志写盘都要 offload |
| `c->buffered` + busy bufs | 每请求输出队列、KV block 占用 | 有界队列；满了就停止生成或降级，绝不无限排队 |
| `send_timeout` / `read_timeout` | 请求 deadline、TTFT/ITL 监控 | 连接不是永久资源；超时要能中断生成 |
| `EPOLLRDHUP` + `ngx_http_test_reading` | 客户端断连取消 | 断连是一等事件，立即释放 KV cache |
| `postpone_output` 合并小包 | continuous batching、输出聚合 | 吞吐和延迟是显式 tradeoff；流式场景要 flush |
| HTTP/2 `send_window` / `WINDOW_UPDATE` | token 预算、KV block 预留、credit 调度 | 用“接收方授予信用”代替“生产者无限缓冲” |
| `ngx_accept_disabled` | 副本负载感知、admission control | 接近饱和时主动减少接新请求 |
| `lingering_close` / 优雅退出 | 模型热切换 drain | 停止接新流，等存量生成结束，超时兜底 |

### 三条最重要的结论

1. **背压不是“写不出去就返回错误”，而是“让上游停止生产”**。
   nginx 的做法是：下游 busy buffer 未清空 → 不重新注册上游读事件。LLM 服务同理：客户端消费慢 → 暂停该请求的 decode，把 GPU 时间让给其他请求；如果长时间不消费，就断开并回收 KV。

2. **所有缓冲必须有序上限**。
   `client_body_buffer_size`、`proxy_buffers`、`busy_size`、`max_temp_file_size` 都是显式配置。LLM 服务里对应的就是“每请求最大排队 token 数”“KV block 配额”“最大并发流数”。没有上限的队列最终一定会把显存或内存打爆。

3. **流式延迟和批处理吞吐是对立的**。
   `postpone_output` 为了减少 syscall 会攒小包；continuous batching 为了 GPU 利用率会攒请求。两者都在牺牲单请求延迟。SSE 场景必须显式 flush，就像 LLM API 必须给流式请求单独的调度策略。

---

## 11. 动手实验

### 11.1 编译一个带 debug 的 nginx

在源码根目录：

```sh
./auto/configure \
    --builddir=/tmp/nginx-build \
    --prefix=/tmp/nginx-run \
    --with-debug \
    --without-http_rewrite_module \
    --without-http_gzip_module

make -f /tmp/nginx-build/Makefile -j4
```

启动：

```sh
/tmp/nginx-build/nginx -p /tmp/nginx-run -c /tmp/nginx-run/conf/nginx.conf
```

把 `error_log` 设为 `debug`，日志里会打印每一次 epoll 事件、每一次 timer 增删、每一次 filter 调用。

### 11.2 断点

Linux（gdb）：

```gdb
b ngx_process_events_and_timers
b ngx_epoll_process_events
b ngx_http_wait_request_handler
b ngx_http_write_filter
b ngx_http_writer
b ngx_event_expire_timers
```

macOS（lldb，事件模块是 kqueue）：

```sh
lldb /tmp/nginx-build/nginx
(lldb) b ngx_process_events_and_timers
(lldb) b ngx_http_wait_request_handler
(lldb) b ngx_http_write_filter
(lldb) b ngx_http_writer
```

观察点：

- `ngx_http_write_filter` 返回 `NGX_AGAIN` 时，`c->buffered` 和 `r->out` 是什么；
- `ngx_http_writer` 被调用的频率，以及 `wev->delayed` / `wev->timedout` 的值；
- 客户端 `Ctrl-C` 后，`ngx_http_test_reading` 是否被调用、`c->error` 何时置位。

### 11.3 SSE 慢客户端实验

用一个最小的 SSE 服务做上游，每 100ms 发一个事件；客户端故意慢读；对比 `proxy_buffering on/off` 下首字节时间和事件到达节奏。

上游（Python 标准库，无依赖）：

```python
# /tmp/nginx-lab/sse_server.py
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

        for i in range(20):
            data = f"data: token-{i} {time.time():.3f}\n\n".encode()
            self.wfile.write(f"{len(data):X}\r\n".encode() + data + b"\r\n")
            self.wfile.flush()
            time.sleep(0.1)

        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()

    def log_message(self, *args):
        pass

ThreadingHTTPServer(("127.0.0.1", 18080), Handler).serve_forever()
```

nginx 配置：

```nginx
# /tmp/nginx-lab/nginx.conf
worker_processes 1;
error_log /tmp/nginx-lab/error.log debug;
pid /tmp/nginx-lab/nginx.pid;
events { worker_connections 128; }

http {
    access_log off;

    server {
        listen 127.0.0.1:18081;
        location / {
            proxy_pass http://127.0.0.1:18080;
            proxy_http_version 1.1;
            proxy_set_header Connection "";
            proxy_buffering on;          # 对照组
        }
    }

    server {
        listen 127.0.0.1:18082;
        location / {
            proxy_pass http://127.0.0.1:18080;
            proxy_http_version 1.1;
            proxy_set_header Connection "";
            proxy_buffering off;         # 实验组
        }
    }
}
```

启动：

```sh
python3 /tmp/nginx-lab/sse_server.py &
/tmp/nginx-build/nginx -p /tmp/nginx-lab -c /tmp/nginx-lab/nginx.conf
```

客户端（记录首个事件到达时间，然后慢速读取）：

```python
# /tmp/nginx-lab/slow_client.py
import socket, sys, time

host, port = "127.0.0.1", int(sys.argv[1])
s = socket.create_connection((host, port))
s.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")

start = time.time()
first = None
total = 0
s.settimeout(10)

while True:
    try:
        chunk = s.recv(64)          # 故意小缓冲、慢消费
    except socket.timeout:
        break
    if not chunk:
        break
    total += len(chunk)
    if first is None and b"data:" in chunk:
        first = time.time() - start
    time.sleep(0.05)

print(f"port={port} first_event={first:.3f}s bytes={total}")
```

运行：

```sh
python3 /tmp/nginx-lab/slow_client.py 18081   # buffering on
python3 /tmp/nginx-lab/slow_client.py 18082   # buffering off
```

实测（本机，2026-12-05，nginx 1.31.11 debug build，macOS/kqueue）：

| 模式 | 首个事件 | 总字节 |
|---|---|---|
| `proxy_buffering on` | 0.163s | 924 |
| `proxy_buffering off` | 0.164s | 924 |

两者几乎无差别。原因：上游是 HTTP/1.1 chunked，每个事件单独成块并 flush；event pipe 的 buffer 带有 `recycled` / flush 语义，write filter 不会把它们攒到 `postpone_output` 才发。

这说明 **“`proxy_buffering on` 一定导致 SSE 卡顿”是一个过度概括**。要复现延迟，通常还需要“小写入且上游不 flush”“开启 gzip”“客户端极慢导致缓冲区压力”等条件。

#### 实验 B：背压到底落在谁身上

把上游换成“连续快速写 4096 个 1004 字节事件（约 4MB，无 sleep）”，客户端每 4ms 读 4KB（约 1MB/s）。测量上游从开始写到写完的耗时：

| 模式 | 上游写完耗时 | 下游读完耗时 | 观察 |
|---|---|---|---|
| `proxy_buffering on` | 0.065s | 5.04s | nginx 把约 3.4MB 写入 `proxy_temp` 临时文件，上游很快被放行 |
| `proxy_buffering off` | 2.256s | 5.02s | 上游被下游消费速度拖慢，几乎没有临时文件 |

两种模式下首个事件都是 2～3ms。

结论：

- 缓冲模式不改变“首字节延迟”，改变的是**背压落在谁身上**：`on` 时 nginx 用内存/临时文件吸收，上游尽快结束；`off` 时上游必须跟着客户端节奏走。
- 对 LLM 服务，这对应两种策略：把慢客户端的数据堆在网关（占用网关内存/磁盘，但 GPU 尽快释放），或者让生成端感知慢客户端（占用 KV cache / 生成槽位）。没有绝对优劣，取决于你的资源瓶颈。
- SSE 延迟问题通常来自“小写入 + 无 flush + gzip/慢客户端”的组合，不要只归因于 `proxy_buffering` 开关。用 debug 日志里的 `http write filter: l:.. f:.. s:..` 和 `pipe temp offset` 验证真实行为，而不是背结论。

---

## 12. 小结

把这一篇压缩成一句话：

> nginx 的事件循环负责“不阻塞地等待”，buffer 体系负责“有界地搬运”，定时器负责“兜底的 deadline”，而背压的本质是**当下游消费不动时，停止重新注册上游的读事件**。

对 LLM 系统研发，最值得抄的不是某段 C 代码，而是这四个约束：

1. 事件循环只做调度，重活 offload；
2. 每条流都有有界队列和明确的丢弃/降级策略；
3. 下游消费能力反向控制上游生产速度；
4. 断连、超时、优雅退出都是一等公民。

下一篇可以接着读 **进程模型与热更新**（`ngx_process_cycle.c` / `ngx_cycle.c`），或者直接进入 **upstream 状态机**（`ngx_http_upstream.c`），把这一篇里的背压闭环补全。
