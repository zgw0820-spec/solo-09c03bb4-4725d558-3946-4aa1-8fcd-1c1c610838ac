# ECMP 三上联调权演练页

机房交换机按 **IPv4 五元组哈希**把流分到 **64 个 ECMP 桶**，同桶共用一个上联出口。
本项目用 FastAPI 提供一个三上联（uplink1 / uplink2 / uplink3）调权演练页，支持网管
试发首包、续包、结束指定流，并在严格的空闲桶约束下调整各上联的桶份额。

在调权演练之外，页面还带一套**突发试包仿真**：填写包长（1～1500 字节）后试发首包 /
续包，试包会按流钉住的出口进入该出口独立的 FIFO，用来观察突发流量在哪个上联被尾丢、
什么时候发完、等待中的调整在什么时候切表。

## 业务规则（实现要点）

### 流与桶

1. 五元组 `(src_ip, dst_ip, src_port, dst_port, protocol)` 经 SHA-256 哈希后对 64 取模定桶。
2. 一条流在**首包**时按**现行桶表**确定桶与上联并钉住；续包始终返回首包出口，切表不影响已有流。

### 调权

3. 调权目标为三个非负整数，**合计必须等于 64**，否则接口 422 拒绝。
4. 只迁移**空闲桶**：既没有活动流、也没有未发完的试包。
5. 必须**一次凑齐**三个上联的全部目标份额才原子切表；任一上联名下可迁出的空闲桶不足，
   则**维持现行表**，调整进入等待，并在页面与接口中给出每个上联
   “还差几个可迁出的桶”。
6. 等待空闲桶与试算新表期间，新流仍然按**现行表**接入。
7. 桶占用发生变化（流结束使桶空闲、新流占掉空闲桶、同一时刻的一批发完）后，
   若存在等待中的调整则**自动重试**，凑齐即自动切表；仍凑不齐则继续等待并刷新缺口。
   **同一时刻发完的包全部释放后，只重试一次**。
8. 新的有效目标会**替换**等待中的调整，旧目标立即失效。

### 突发试包（填写包长时）

9. 包长可填 **1～1500** 字节；**留空**则照常试流，不进入队列。
10. 带包长的首包 / 续包按流**钉住的出口**进入该出口独立的 FIFO。
11. 各出口独立按**每毫秒 100 字节**发送，串行发送、先入先出；单包耗时
    `⌈包长 / 100⌉` 毫秒（例如 1～100 字节 = 1ms，1500 字节 = 15ms）。
12. **未发完的包按整包字节数**计入该出口的 **3000 字节容量**；放不下就从队尾**尾丢**，
    尾丢包不占容量、也不占用桶。
13. 结束流后，队列里的包仍从**原出口**发完；这些包所在桶在发完前仍算占用，
    不能迁移。
14. 只有页面上的**时间推进**会改变仿真时钟（`POST /api/time/advance`）；入队、尾丢、
    发完、切表都按仿真毫秒记录。试算、提交、重试与切表判断都把**有未发完包的桶**
    算作占用。
15. 没有新操作插入时，同一时段**一次快进**与**逐毫秒分步**推进，发完与切表的时刻完全一致。

## 目录结构

```
app/
  engine.py        # 纯 Python 引擎：哈希、流钉桶、突发队列、仿真时钟、试算/等待/自动重试（线程安全）
  main.py          # FastAPI 路由与入参校验
  static/index.html# 单页演练界面（2 秒轮询 /api/state + 手动推进时钟）
tests/
  test_engine.py     # 原有调权规则单测（10 个用例）
  test_api.py        # 原有 HTTP 集成测（6 个用例，含等待→自动切换全链路）
  test_packets.py    # 突发队列 / 时钟单测（16 个用例）
  test_packet_api.py # 突发包 HTTP 集成测（7 个用例，含快进=分步一致）
Dockerfile
docker-compose.yml
requirements.txt / requirements-dev.txt
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

容器带 healthcheck（`/api/uplinks`），状态随容器内存保存，重启即回到初始表
（uplink1=22、uplink2=21、uplink3=21，轮询分配）与仿真时钟 `t=0ms`。

## 本地（无 Docker 时）开发运行

```bash
python3 -m pip install -r requirements-dev.txt
python3 -m uvicorn app.main:app --host 0.0.0.0 --port 8000
python3 -m pytest -q
```

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 桶表（出口/活动流/未发完包）、活动流、等待中的调整与缺口、三出口队列、试包记录、事件日志、仿真时钟 |
| POST | `/api/flows/first-packet` | 试发首包，按现行表定桶定出口并钉住；可选 `packet_length`（1～1500）入队 |
| POST | `/api/flows/continuation-packet` | 试发续包，返回首包钉住的桶与出口（流不存在返回 404）；可选 `packet_length` 按钉住出口入队 |
| POST | `/api/flows/end` | 结束指定五元组的流；桶空出时自动重试等待中的切表，未发完包继续发完 |
| POST | `/api/adjustments/dry-run` | 试算新表，不改状态，返回迁移方案或各上联缺口 |
| POST | `/api/adjustments` | 提交目标（合计须为 64）；可行即原子切表，否则进入等待 |
| POST | `/api/time/advance` | 按毫秒推进仿真时钟 `{"ms": N}`，返回此时段发完的包与切表时刻 |
| GET | `/api/uplinks` | 上联清单与桶总数 |

`packet_length` 留空（或不传）表示普通试流；传 0、>1500、小数或布尔值返回 422。

## 页面说明

- **试流区**：输入五元组与可选包长后试发首包/续包、结束该流；响应直接显示命中的
  哈希桶、出口、包长对应的入队与预计发完时刻（或尾丢时刻）。
  “结束”按钮对队列里的剩余包不做清理，仍按原出口发完。
- **仿真时钟区**：显示当前 `t=？ms`，可“快进 N ms”或“+1 ms 分步”，并回显此时段内
  发完的包与自动切表的时刻。
- **调权区**：填写三个目标桶数（实时显示合计是否为 64），可先试算再提交；
  不可行时展示每个上联“需迁出 / 名下空桶 / 还差几个 / 需迁入”。
- **等待区**：展示等待中的目标与当前缺口；新目标提交后旧等待项即被替换。
- **出口队列区**：三个上联各自的未发完字节 / 3000 容量、排队包数与下一个空闲时刻。
- **桶表区**：64 格颜色区分上联，白框表示桶上有活动流或未发完包（不可迁移）。
- **试包明细 / 包事件流**：每个试包的入队、尾丢、发完出口与仿真时刻。
- **活动流表 / 事件日志**：列出所有在跑流的桶与出口，以及建流、结束、切表等事件
  （切表事件带 `t=？ms` 切表时刻）。

## 手动验证示例（curl）

```bash
# 1) 同一出口连续两个 1500 字节包装满 3000 字节，第三个尾丢
curl -s localhost:8000/api/flows/first-packet        -H 'Content-Type: application/json' \
  -d '{"src_ip":"10.0.0.1","dst_ip":"10.1.0.1","src_port":10001,"dst_port":443,"protocol":6,"packet_length":1500}'
curl -s localhost:8000/api/flows/continuation-packet -H 'Content-Type: application/json' \
  -d '{"src_ip":"10.0.0.1","dst_ip":"10.1.0.1","src_port":10001,"dst_port":443,"protocol":6,"packet_length":1500}'
curl -s localhost:8000/api/flows/continuation-packet -H 'Content-Type: application/json' \
  -d '{"src_ip":"10.0.0.1","dst_ip":"10.1.0.1","src_port":10001,"dst_port":443,"protocol":6,"packet_length":1500}'
# 第三个包返回 status=tail_dropped，dropped_at_ms=0

# 2) 快进 15ms，前两个包先后在 t=15ms、t=30ms 发完
curl -s localhost:8000/api/time/advance -H 'Content-Type: application/json' -d '{"ms":15}'
curl -s localhost:8000/api/time/advance -H 'Content-Type: application/json' -d '{"ms":15}'
```
