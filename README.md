# lab.test 主从权威 DNS + 设备指标采样（Python / FastAPI / SQLite）

网络管理员批量更新 `lab.test` 仪器地址的最小可用主从权威 DNS，并在从节点按设备名
采样仪器的 HTTP 指标：

- **主节点**（`dnslab/master_app.py`）：通过 HTTP API（Swagger UI 在 `/docs`）维护 A 记录全集；
  每次发布（单条增删改或整体批量替换）在**一个 SQLite 事务**内完成记录变更、
  SOA 序列号递增（从 1 开始每次 +1）、并落一份带 SHA-256 校验和的**不可变快照**。
- **从节点**（`dnslab/slave_app.py`）：经 HTTP 从主节点拉取整份快照，校验通过且序列号
  严格更新后才生效；以 UDP 回答 `A` / `SOA` 查询，对域内不存在的名字回答 `NXDOMAIN`
  （authority 带本版 SOA），域外查询 `REFUSED`。同时在 `/docs` 提供按设备名的指标采样：
  按**现役 A 记录的 IPv4** 查预设端点表，异步发起 HTTP 探测，只入账当前绑定的读数。
- **模拟设备**（`dnslab/fake_device.py`，仅标准库）：在 `GET /metrics` 返回 JSON 读数，
  支持 `?delay=秒`（挂起响应，模拟换址前派出、换址后才返回的在途采样）和
  `?fail=1`（回 500，验证探测失败不覆盖旧读数）。

## 指标采样的一致性保证

从节点为每个现役 `(设备名, IP)` 绑定维护一个**全局单调的世代号（generation）**。
采样请求派出时捕获 `(name, generation)`，响应回来后只有该世代仍是当前绑定时才入账。

| 场景 | 行为 |
|---|---|
| 换址前派出、换址后才返回的采样 | 响应到达时世代已不匹配 → 丢弃（`/status` 的 `probes.dropped_stale` 计数），永不入账 |
| 换址（A 记录 IP 变化） | 快照应用事务内立即作废旧绑定：世代换新、读数清空；新采样走新地址的预设端点 |
| 删除记录 | 绑定行在同一事务内删除，读数端点立即返回 404（无现役绑定即无当前读数） |
| 删记录后又在**原地址**重建 | 重建是全新绑定，分配新的全局世代；旧绑定的迟到采样依旧丢弃（世代号不会复用） |
| 地址未变的换版（仅 TTL/序列号变化） | 绑定行原样保留：世代、最后读数不变，换版前已在途的采样照常入账 |
| 探测失败（超时/非 200/非 JSON） | 记录 `last_error`，**不覆盖**最后一个有效读数（`probes.failed` 计数） |
| 快照应用失败 | 整个事务回滚，现役区域、绑定与读数全部保留；重启后仍可查询 |
| 从节点重启 | 绑定、世代、最后读数随快照一并从 SQLite 恢复，无需重新采样即可查询 |
| 现役 IP 没有预设端点 | 采样请求返回 422，不产生探测；在 `METRIC_ENDPOINTS` 中补映射即可 |

世代计数持久化在从节点 SQLite 的 `meta` 表（`binding_gen`），重启后继续单调递增，
因此"重启前在途、重启后返回"的探测同样无法撞上新世代。

## DNS 一致性保证

| 场景 | 行为 |
|---|---|
| 发布与拉取交错 | 快照是主节点单事务读出的不可变版本；从节点要么整体应用某版本，要么不应用 |
| 并发同步 | 从节点同步串行化；应用前在锁内复查序列号，最终版本一定是见过的最大序列号 |
| 中途断流 / 数据被改 | 传输中断 → 拉取报错；SHA-256 校验失败 → 拒绝；现役版本不受影响 |
| 迟到旧版 | 序列号 ≤ 现役版本的一律拒绝（`applied: false`），不会覆盖新版 |
| 记录与 SOA 同版 | 每条应答都由同一个不可变 `ZoneData` 对象生成，SOA 序列号与记录同属一版 |
| 主节点失联 | 从节点继续用最后一次成功同步的版本应答；`/sync` 报 502 但不影响应答 |
| 从节点重启 | 启动时从 SQLite 恢复最后成功版本，无需先同步即可应答 |
| 初次同步失败 | 没有任何版本时回答 `SERVFAIL`（不可用），绝不凭空应答 |

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build
```

四个服务：

| 服务 | 地址 | 说明 |
|---|---|---|
| master | http://localhost:8000/docs | 主节点 API |
| slave | http://localhost:8001/docs | 从节点 API（DNS 在 `127.0.0.1:5353/udp`） |
| device1 | http://localhost:9001/metrics | 模拟仪器 1（容器内 `device1:9000`） |
| device2 | http://localhost:9002/metrics | 模拟仪器 2（容器内 `device2:9000`） |

从节点的预设端点表由环境变量 `METRIC_ENDPOINTS` 给出（`IPv4=URL`，逗号分隔，
也支持 JSON 对象）。compose 里预置了 `10.0.0.1/2/9/10` 四个地址，其中 `.9/.10`
用于换址演示。从节点数据在命名卷 `slave-data` 中，`docker compose restart slave`
后区域、绑定与读数都保留。

DNS 查询示例：

```bash
dig @127.0.0.1 -p 5353 host1.lab.test A
dig @127.0.0.1 -p 5353 lab.test SOA
```

### 本地（无 Docker）

```bash
pip install -r requirements.txt
MASTER_DB=/tmp/master.db uvicorn dnslab.master_app:app --port 8000 &
SLAVE_DB=/tmp/slave.db MASTER_URL=http://127.0.0.1:8000 DNS_PORT=5353 \
METRIC_ENDPOINTS='10.0.0.1=http://127.0.0.1:9001/metrics,10.0.0.9=http://127.0.0.1:9001/metrics' \
  uvicorn dnslab.slave_app:app --port 8001 &
DEVICE_ID=instrument-1 DEVICE_PORT=9001 python -m dnslab.fake_device &
```

## 使用（均可在 `/docs` 中操作）

```bash
# 批量发布仪器地址（一次事务、一个新序列号）
curl -X POST http://localhost:8000/records/bulk -H 'Content-Type: application/json' -d '{
  "records": [
    {"name": "host1.lab.test", "ip": "10.0.0.1"},
    {"name": "host2.lab.test", "ip": "10.0.0.2", "ttl": 60}
  ]}'

# 单条增改 / 删除
curl -X PUT  http://localhost:8000/records/host3.lab.test -H 'Content-Type: application/json' -d '{"ip": "10.0.0.3"}'
curl -X DELETE http://localhost:8000/records/host2.lab.test

# 从节点：发起同步、查看现役序列号
curl -X POST http://localhost:8001/sync -H 'Content-Type: application/json' -d '{}'
curl http://localhost:8001/status

# ---- 指标采样（从节点 /docs，按设备名）----
# 派出一次采样：按 host1 现役 A 记录的 IPv4 查 METRIC_ENDPOINTS，异步探测
curl -X POST http://localhost:8001/metrics/sample/host1.lab.test -H 'Content-Type: application/json' -d '{}'
# 查询当前绑定最后入账的读数（换址/删除后立即为空或 404）
curl http://localhost:8001/metrics/readings/host1.lab.test
# 查看全部现役绑定（世代、在途数、最后读数/错误）
curl http://localhost:8001/metrics/bindings

# ---- 换址与在途采样交错演示 ----
# 1) 派一个 3 秒后才返回的慢采样
curl -X POST http://localhost:8001/metrics/sample/host1.lab.test -d '{"delay": 3}'
# 2) 不等返回，立刻换址并同步
curl -X PUT  http://localhost:8000/records/host1.lab.test -d '{"ip": "10.0.0.9"}'
curl -X POST http://localhost:8001/sync -d '{}'
# 3) 读数立即为空；3 秒后旧采样返回也会被丢弃（dropped_stale +1）
curl http://localhost:8001/metrics/readings/host1.lab.test
curl http://localhost:8001/status
```

`POST /sync` 可选参数：`{"serial": N}` 拉取指定历史版本（主节点保留最近
`KEEP_VERSIONS=100` 版，主要用于测试迟到旧版）；`{"url": ...}` 覆盖快照来源。
设 `SYNC_INTERVAL=秒数` 可让从节点周期自动同步（默认 0，仅手动）。
`POST /metrics/sample/{name}` 的 `delay`/`fail` 参数仅用于配套模拟设备的演示，
对真实仪器端点无意义。

## 自测

```bash
python tests/selftest.py        # 端到端：真实主/从/两台模拟设备进程
python tests/demo_interleave.py # 手动叙事版：慢采样与换址/删除交错
```

`selftest.py` 拉起真实进程，覆盖原有的 10 组 DNS 场景，并新增：

11. 按设备名采样、读数入账、未采样时读数为空、未知设备 404；
12. **换址前派出的慢采样在换址后返回 → 丢弃**，换址瞬间读数清空、世代递增；
13. 地址不变的换版保留世代与读数，换版前在途采样照常入账；
14. 删记录立即 404；同地址重建是全新世代，旧采样在地址恢复后返回仍丢弃；
15. 探测 500 只记 `last_error`，不覆盖最后有效读数；
16. 重启后绑定、世代与读数从 SQLite 完整恢复；
17. 故障注入使快照应用失败 → 事务回滚，原绑定/读数/DNS 应答全部保留，重启仍可查。

## 目录

```
dnslab/dnsproto.py       最小 DNS 线格式编解码与应答逻辑（仅标准库）
dnslab/master_app.py     主节点 FastAPI 应用
dnslab/slave_app.py      从节点 FastAPI 应用 + UDP DNS 服务 + 指标采样
dnslab/fake_device.py    模拟仪器的 /metrics 服务（仅标准库）
tests/selftest.py        端到端自测（17 组场景、80 项断言）
tests/demo_interleave.py 采样/换址交错的手动演示脚本
Dockerfile / docker-compose.yml
```

## 已知限制

- 仅 UDP、仅 `A`/`SOA`/`ANY` 查询；不支持 TCP、EDNS、IXFR/AXFR、DNSSEC、NOTIFY。
- 序列号比较用简单“严格大于”（本系统序列号从 1 单调 +1，未实现 RFC 1982 回绕比较）。
- 快照为全量传输，适合 lab 规模；超大区域需增量机制。
- 从节点应用快照时的 SQLite 写入在事件循环内完成，记录数极大时会短暂阻塞循环（lab 规模无感）。
- 指标端点预设表是静态配置（`METRIC_ENDPOINTS`），不支持按设备动态发现；未配置的现役 IP 采样返回 422。
- 采样为"按需触发 + 异步入账"模型，没有后台周期轮询；进程重启会丢失尚未返回的在途探测（其结果本就按世代校验，迟到后自动丢弃）。
- 主节点 `/debug/snapshot/truncated`、`/debug/snapshot/corrupt` 与从节点
  `SLAVE_SIMULATE_APPLY_FAILURE=1` 仅用于故障注入测试，生产应移除。
