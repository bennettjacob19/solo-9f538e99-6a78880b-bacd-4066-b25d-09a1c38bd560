# EndpointSlice 选路演练：发布入口 → Kubernetes Service 的 Ready 后端

用 FastAPI 搭的单 Service 演练环境，模拟「发布入口把工单交给 Service 的就绪后端」这一链路，
重点演练 EndpointSlice 分片、Watch 断线续接、410 重列，**重列期间选路到期 503 且事后不补发**，
以及**同一发布制品反复试单时稳定落到同一后端、复用该后端的预热**。

## 组件

| 组件 | 模块 | 职责 |
| --- | --- | --- |
| `mock-apiserver` | `app/mock_apiserver.py` | 模拟 kube-apiserver 的 EndpointSlice List/Watch；支持改分片、断 Watch、触发 410、拖慢重列 |
| `backend-a` / `backend-b` | `app/backend.py` | 两个默认 Ready 的 HTTP 后端，各自落库实收工单，提供 `/records` |
| `backend-c` | `app/backend.py` | 第三个 HTTP 后端，**默认不在任何分片里**，可随时加入/摘除 |
| `gateway`（发布入口） | `app/gateway.py` + `app/tracker.py` | 维护分片名单、选路转发、重列闸门、503 不补发、制品亲和路由 |
| 演练网页 | `static/index.html` | 改分片 / 断 Watch / 触发 410 + 延迟 / 带制品试单 / 回执核对 / 后端实收 |

## 核心语义（与 K8s 行为对齐）

1. **端点身份 = (IP, port)**。同一 `(IP, port)` 出现在多个分片只算一个端点；
   在**任一分片** Ready，合并名单里就是 Ready，可以接单（见 `tracker.py` 的 `_parse_slice` / `_recompute_ready_locked`）。
2. **先 List 后 Watch**。List 拿到完整分片名单与最新 `resourceVersion`（RV），再从该 RV 开 Watch。
3. **断线从最后已应用的 RV 续接，不重列**。Watch 流断开（含模拟断网、半开连接看门狗）后，
   用 tracker 内存里「最后一个已成功应用事件」的 RV 重新 Watch，期间积压事件由 mock 的 history 回放。
4. **410 立即重列**。RV 过期（`trigger-410` 或 reset）后，下一次 Watch 收到 HTTP 410，
   tracker 放弃增量、重新走完整 List；重列期间 `relisting=true` 且清掉「名单可用」信号。
5. **重列期间新单等完整名单，到期 503，绝不补发**。
   工单在网关只活到选路结束：等名单超时直接 503，单据内容不缓存、不入队，重列完成后也不会重发；
   该单同样不会触发任何后端预热（T11）。
6. **已转发的工单照常等回执**。选路完成后转发动作不受重列影响，后端慢处理时网关一直等响应（测试 T6）。
7. **RV 单调递增**。mock 的全局 RV 只增不减，reset 也不回零，并把旧 RV 标记为 Gone，避免跨纪元错读历史。

## 制品亲和选路与预热复用（新增）

试单请求可带 `artifact_identifier`（网页④区「制品标识」；也可留空）。

**网关侧：rendezvous hash（HRW），不存逐制品映射**

- 选路分数 = `sha256(制品标识, IP, 端口)`，在**当前 Ready 端点集合**取最大值。
  网关不保存、也不落盘任何「制品 → 端点」映射，重启或重列后同一名单上结果完全一致。
- 同一份名单下，同一制品总是发往同一端点。
- **摘除一个端点**：只有原本发往该端点的制品改派，其余制品的选路逐单不变。
- **加入一个端点**：被改派的制品只会去新端点，不会在旧端点之间来回倒。
- 未填制品标识时仍按合并名单**轮询**选路（原行为不变）。
- 重列闸门与 503 不补发对带标识的单子同样生效：等名单用满选路时限，到期退单，不补发。

**后端侧：同一制品在本进程内只预热一次**

- 首次带某制品的试单按 `backend_delay` 秒（回执里 `warmup_ms`）模拟预热；
- 预热期间到达的**同制品**试单排队等这次预热结束，再落库接单（`action=waited`）；
- 预热完成后的同制品试单直接复用（`action=cache_hit`，`reused=true`，几乎不等待）；
- 回执里的 `warmup` 字段（网关回执与网页⑥区均可核对）：
  `action` = `warmed` / `waited` / `cache_hit` / `none`，另有 `reused`、`waited_ms`、`warmup_ms`、`shared_with`。

**已实测的分布**（release-001 … release-100 各试一单，见 T8/T9）：

| 名单 | 各端点单数 | 说明 |
| --- | --- | --- |
| A、B 两端 Ready | A=53，B=47 | 均 ≥ 25 |
| 再加入 C（`orders-shard-2`） | A=33，B=26，C=41 | 41 单改派，**全部**只去新端点 C |
| 从三端中摘除 B | 原发往 B 的 26 个制品改派 | 其余 74 个制品选路逐一不变 |

## 用 Docker Compose 启动

```bash
docker compose up --build
# 网页：     http://localhost:8080/
# mock API： http://localhost:18080/  （仅排障用）
```

五个服务共用一个镜像，靠启动命令区分；gateway 等另外四个服务的 healthcheck 通过后才启动。
`backend-c` 默认在跑但**不在任何 EndpointSlice 里**，网页②区「一键加入 C」会从 `/config`
的实收后端列表里自动挑出那个不在当前名单中的端点（Docker 里是 `backend-c:8000`，
本机裸跑时是 `127.0.0.1:18084`），写进 `orders-shard-2` 即算加入 Service；
也可以手动把分片名选成 `orders-shard-2`、地址和端口照填。

### 网页推荐演练路径

1. 打开 `http://localhost:8080/`，确认①区两个 Ready 端点、状态「名单已同步」。
2. **制品亲和**：④区制品标识填 `release-001`、试单延迟 1.5 秒，连提两单——
   ⑥区回执显示两单同一端点；第一单 `warmed`（约 1.5s），第二单 `cache_hit`「复用」。
3. **加入第三端**：②区「一键加入 C」，再用 release-001…100 各试一单（可用上面的 curl 循环），
   观察⑥区与⑤区汇总：部分制品改派到 C，且改派的只去 C；已预热的后端继续复用预热。
4. **摘除端点**：删掉 `orders-shard-1`，原发往 B 的制品改派，其余制品去向不变。
5. **跨分片摘除**：②区把同一后端地址同时写进 `orders-shard-0` / `orders-shard-1`，
   观察合并名单只有一个端点；删掉其中一个分片仍可接单，两个都删则试单返回 503。
6. **断线续接**：③区「断开 Watch」，观察④区日志「从 RV=x 续接」，RV 持续推进、不重列。
7. **重列到期 503**：③区把重列延迟设为 8 秒 → 点「触发 410」→ 立刻提交一个
   选路时限 2 秒的工单（可带制品标识），约 2 秒后收到 503；等重列完成后看⑤区，
   该单号从未出现在任何后端，也没有产生预热。

## 本机无 Docker 时的等价跑法（本次实测使用）

```bash
# 依赖装到独立目录，不污染系统 Python
python3 -m pip install --target=/tmp/pylibs -r requirements.txt
PYLIBS=/tmp/pylibs bash scripts/run_local.sh start      # 五进程：18080 网关 / 18081 mock / 18082 A / 18083 B / 18084 C
PYTHONPATH=/tmp/pylibs python3 -I scripts/smoke_test.py
bash scripts/run_local.sh stop
```

`backend-c` 在 18084，默认未加入 Service；测试脚本用 `BACKEND_C_HOST` / `BACKEND_C_PORT` 覆盖。

## 一次跑满 100 个制品

```bash
for i in $(seq -w 1 100); do   # 001 … 100
  curl -s -X POST http://127.0.0.1:18080/orders -H 'Content-Type: application/json' \
    -d "{\"order_no\":\"R-$i\",\"artifact_identifier\":\"release-$i\",\"routing_deadline_seconds\":10}"
  echo
done
```

（脚本 T8 也按同样方式并发跑了一遍并断言分布。）

## 自动化测试

`scripts/smoke_test.py` 仅用标准库，共 **61 个断言**，覆盖：

- T1 基线轮询：两个 Ready 后端轮流收单；未加入 Service 的 backend-c 不收单
- T2 跨分片去重与摘除：同 `(IP,port)` 两片只算一个；摘一片仍可接单；全摘 503 且后端无记录
- T3 任一分片 Ready 即接单；全 NotReady 时 503
- T4 断 Watch 后从最后 RV 续接，断线期间变更在重连后正确应用
- T5 410 + 6 秒重列延迟：1.5 秒选路时限的工单在 ~1.5 秒拿到 503；重列完成后核对后端**从未收到**该单
- T6 已转发工单（后端慢处理 2.5 秒）在重列期间照常拿到 200 回执且后端实收
- T7 同一制品重复试单：同一端点、首单预热、次单复用缓存（<300ms、`reused=true`）；
      `artifact` / `artifact_id` 字段别名等价；`/status` 中不含任何逐制品映射
- T8 release-001..100：两端各 ≥25 单；第三端加入后 ≥10 单转给它，且改派**只去新端点**
- T9 摘除端点：只有原发往该端点的制品改派，其余 74 个制品选路逐一不变
- T10 并发预热：6 个同制品冷启动并发，1 单 `warmed` + 5 单 `waited`，全部等满本次预热后落库；
      已预热后再并发 6 单全部 `cache_hit`
- T11 重列期间带制品的试单：等名单、到期 503、事后不补发、不触发预热

## 目录

```
app/mock_apiserver.py   EndpointSlice List/Watch 模拟端 + 控制面
app/tracker.py          网关侧名单跟踪器（List/Watch/续接/410 重列/重列闸门/HRW 制品选路）
app/gateway.py          FastAPI 入口：/orders、/status、/config、控制面代理、后端记录聚合、静态页
app/backend.py          记录实收工单、按制品预热一次并复用的 HTTP 后端
static/index.html       演练网页（含回执核对与按制品汇总）
scripts/smoke_test.py   端到端冒烟测试（标准库）
scripts/run_local.sh    无 Docker 时的本地五进程启停
docker-compose.yml      五服务编排
```

## 简化与边界（未做成完整 K8s）

- 只模拟 EndpointSlice 的 discovery.k8s.io/v1 List/Watch 子集，没有 informer 分页、
  bookmark、protobuf；事件历史保留最近 500 条。
- 端点端口取 slice 级 `ports`（真实 EndpointSlice 还有 endpoint 级端口覆盖，解析代码已兼容但网页不演示）。
- 转发失败（连接错误）返回 502 且同样不重试、不补发；没有实现真实 Service 的会话亲和性。
- 制品亲和是**网关侧 rendezvous hash**，不是 K8s 原生能力（真实 Service 的 `sessionAffinity`
  只按客户端 IP，不按制品）；后端预热缓存也只在本进程内存里，Pod 重启即失效。
- 单 uvicorn 进程内的 asyncio 演练，不涉及多副本网关的名单一致性；多网关副本时 HRW 仍能
  在相同名单上得到相同结果，但预热缓存各副本后端各自独立。
- 后端预热按制品串行：预热期间同制品试单等待；不同制品之间不互斥，可并行预热。
