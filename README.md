# GSB 备份按块恢复 API

异地备份恢复场景下的按块恢复服务：值班员通过 FastAPI 接口按「恢复点 + 块序号」取数据，
近端（本地中继存储）缺块、长度或 SHA-256 校验失败时才回源异地，
所有请求共用一份可配置的出网额度。回源结算支持两种模式（`GSB_ORIGIN_SETTLEMENT_MODE`）：
`direct` 按本服务实际读到的字节即时结算，`bill` 按异地源自己的用量账单结算，
拿不到最终账单时把整块预留挂成待结算账目，由值班员重查后结算。

## 结构

```
app/            恢复 API（FastAPI）
  config.py     环境变量配置（清单、近端目录、异地地址、额度、结算模式）
  budget.py     共享出网额度账本（预留/结算/归还，整块才可回源，票据一次性）
  accounts.py   bill 模式的待结算账目登记（进程内存，仅本轮运行有效）
  store.py      近端校验、异地流式回源、账单重查、按 (恢复点, 块) 单飞去重
  errors.py     错误码 → HTTP 状态映射
  main.py       路由与启动校验
offsite/        本地 HTTP 异地源（按块协议 + 每次传输的用量账单，可注入断流/坏块故障）
common/         清单模型与路径安全工具
data/           样例：manifest.json + local/（近端）+ origin/（异地）
scripts/        make_sample_data.py 造样例，dev_up.py 本地起两个服务
tests/          单元 + 真实 HTTP 集成测试
docker-compose.yml
```

## 启动

```bash
# direct 模式（默认，与历史行为一致）
docker compose up --build

# bill 模式：回源按异地账单结算，拿不到最终账单就挂待结算账目
GSB_ORIGIN_SETTLEMENT_MODE=bill docker compose up --build
```

- 恢复 API：<http://127.0.0.1:8000>
- 异地源只在 compose 内网暴露（`http://origin:9000`），不发布到宿主机。
- `data/` 以只读方式挂进两个容器。

不用 Docker 时：

```bash
pip install -r requirements-dev.txt
python scripts/make_sample_data.py --root data   # 已提交样例时可不跑
python scripts/dev_up.py                          # API :8000，异地源 :9000
python scripts/dev_up.py --settlement-mode bill   # 账单结算模式
```

样例数据里恢复点 `rp-daily-2026-11-29` 故意缺块 2、5，块 3 近端内容被改坏，
因此这三个块会走异地源；其余块直接由近端交付。

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/restore-points` | 恢复点列表 |
| GET | `/restore-points/{rp}` | 恢复点详情（每块的 index/length/sha256/file） |
| GET | `/restore-points/{rp}/blocks/{index}` | 取一块原始字节 |
| GET | `/budget` | 当前额度：limit / used / reserved / remaining |
| GET | `/accounts` | 结算账目列表，可带 `?status=open|settled`（仅 bill 模式产生账目） |
| POST | `/accounts/{id}/recheck` | 重查该笔账目对应的异地账单，拿到最终用量即结算 |
| GET | `/healthz` | 存活检查（含当前 `settlement_mode`） |

异地源侧另有账单接口（compose 内网）：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/bills/{bill_id}` | 查询某次块传输的最终用量；传输进行中为 `open`，结束后为 `final` |

块响应为 `application/octet-stream`，附带头：

- `X-Block-Source: near|origin`
- `X-Block-Sha256`、`X-Restore-Point`、`X-Block-Index`
- `X-Budget-Remaining-Bytes`：本次响应后剩余额度
- bill 模式回源时还带 `X-Origin-Bill-Id`（异地账单号）与 `X-Settlement-Account-Id`（结算账目号）

错误统一为 `{"error": {"code": ..., "message": ..., ...}}`：

| 状态 | code | 含义 |
| --- | --- | --- |
| 404 | `restore_point_not_found` / `block_not_found` / `settlement_account_not_found` | 清单里没有该恢复点/块，或没有该结算账目 |
| 400 | `invalid_account_status` | `/accounts` 的 `status` 参数不是 `open`/`settled` |
| 507 | `origin_budget_exhausted` | 余额不足一整块（含被待结算账目预留住的额度），拒绝新回源 |
| 502 | `origin_truncated` / `origin_length_mismatch` / `origin_checksum_mismatch` / `origin_unavailable` | 异地数据不可信或不可达，拒绝交付该块 |
| 504 | `origin_timeout` | 异地超时 |

## 关键语义

**近端优先，校验后才用。** 近端块必须长度与 SHA-256 都和清单一致；缺块、读失败、
长度不符、摘要不符都会回源。清单同时是恢复点/块序号的唯一白名单，用户输入不会直接拼进文件路径。

**额度按字节计，整块预留。** 所有请求共用一份额度（`GSB_ORIGIN_BUDGET_BYTES`）。
回源前必须一次性预留整块字节数，余额不足一整块直接 507，不会先读一点再失败；
近端读取不经过额度，额度耗尽时照常可读。并发请求同一块时只回源一次，
因此只扣一次额度。

**失败照扣已读正文，未用额度归还。**
- 异地断流/超时：按实际读到的字节数计费，剩余预留归还。
- 长度超限：只计费清单长度内的字节，剩余归还。
- 摘要不符：完整读到的一块全部计费（正文确实已出网），但不交付给客户端。
- 请求被取消：先结算再向上抛，额度不会泄漏。

**两种异地账单结算模式（`GSB_ORIGIN_SETTLEMENT_MODE`）。**
- `direct`（默认）：以上面的本地计数为准，传输结束立即结算，行为与早期版本一致。
- `bill`：异地源对**每次实际回源**单独开一笔用量账单，按成功交给 HTTP 层的块正文
  计数——传输中断、客户端断开也会在流结束时定稿，记下最终字节数。重取同一块是新的
  一次回源，另开账单、另记账目。
  - 回源前仍先预留整块额度；余额不足一整块直接 507，不会先读一点再失败。
  - 块通过 SHA-256 校验即可交付，**不等账单**。
  - 成功传输若当时就能查到 `final` 账单，立即按账单字节结算并归还未用额度；
    查不到最终账单（账单接口不可达、传输仍 `open`、源没有账单号）时，
    **整笔预留保留**为一笔 `open` 待结算账目，本地观察到的字节只作记录、不据此扣款。
  - 传输失败（断流/坏块/超时/取消）一律不自行结算，整笔预留挂在待结算账目上，
    等值班员显式重查。
  - 值班员通过 `GET /accounts` 查询待结算账目，`POST /accounts/{id}/recheck`
    重查异地账单；查到 `final` 用量后扣除对应字节（封顶为整块预留），归还未用额度。
  - **同一次传输只结算一次**：账本票据是一次性的，账目结算后不可重开；
    对已结算账目重复重查是幂等的，不会二次扣款。
  - 账目和账单都只保存在进程内存，**仅本轮服务运行期间有效**，重启即清空。

**同一异地块并发只回源一次，首个请求断开不影响其余。**
单飞任务由服务自己持有（不是请求任务），使用 `asyncio.shield` 等待，
所以发起请求的客户端断开会只放弃自己的等待，回源继续跑完，其余等待者仍拿到结果；
失败的共享任务同样把错误交给所有等待者，不会退化成每人重试一次。
bill 模式下同一次共享回源也只对应一笔账单、一笔结算账目。

**近端是只读的。** 从异地取到的块只交付、不写回近端目录，避免把恢复介质改脏；
需要预热近端请在恢复窗口之外单独做。

## 配置

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `GSB_MANIFEST_PATH` | `/data/manifest.json` | 清单路径 |
| `GSB_NEAR_ROOT` | `/data/local` | 近端根目录（API） |
| `GSB_ORIGIN_ROOT` | `/data/origin` | 异地根目录（origin 服务） |
| `GSB_ORIGIN_BASE_URL` | `http://127.0.0.1:9000` | API 回源地址 |
| `GSB_ORIGIN_BUDGET_BYTES` | `4194304` | 本轮共享出网额度（字节） |
| `GSB_ORIGIN_TIMEOUT_SECONDS` | `30` | 异地请求超时 |
| `GSB_ORIGIN_SETTLEMENT_MODE` | `direct` | 结算模式：`direct`（按本地计数即时结算）或 `bill`（按异地账单结算，待值班员重查） |
| `GSB_ORIGIN_ALLOW_FAULTS` | `0` | 异地源是否接受 `?fault=truncate` / `?fault=corrupt` |
| `GSB_ORIGIN_FAULT` | 空 | 异地源对**所有**块请求注入故障：`corrupt` 或 `truncate:<字节数>` |
| `GSB_ORIGIN_RATE_BYTES_PER_SEC` | `0` | 异地限速（0 = 不限） |

额度保存在进程内存，**只支持单 worker**（compose 已固定 `--workers 1`）。
横向扩容需要把账本换成共享存储（如 Redis），当前实现刻意不假装支持。

## 测试

```bash
python -m pytest -q
```

覆盖：清单解析与路径逃逸、额度账本（含票据一次性、防重复结算）、结算账目登记、
近端缺块/坏长度/坏摘要回源、整块额度门槛和中途余额不足、近端在额度耗尽时仍可读、
异地断流/坏块计费与归还、同块并发只回源一次、发起请求断开后其余等待者仍成功、
共享失败传播、异地账单的定稿与重查（含断流/客户端断开）、bill 模式即时结算与
待结算挂账、值班员重查结算与幂等、重取同块另记账目、账目仅存本轮内存、
compose/镜像配置。
集成测试会起真实 uvicorn 服务，因此断连、流中断都是真的走 TCP。

## 故障演练

异地源支持两种故障注入：按请求的查询参数（需 `GSB_ORIGIN_ALLOW_FAULTS=1`），
以及适用于所有块请求的环境变量 `GSB_ORIGIN_FAULT`（恢复 API 不会透传查询参数，
所以经 API 演练时用它）。

```yaml
# docker-compose.yml, origin 服务
environment:
  GSB_ORIGIN_ALLOW_FAULTS: "1"
  # 经恢复 API 演练断流：所有块只发送前 1000 字节
  GSB_ORIGIN_FAULT: "truncate:1000"
  # 或者演练坏块：最后一个字节被翻转，SHA-256 必然不符
  # GSB_ORIGIN_FAULT: "corrupt"
```

```bash
# 直接对异地源验证故障数据（直接访问时也可以走查询参数）
curl -sS "http://localhost:9000/restore-points/rp-daily-2026-11-29/blocks/2?fault=truncate&cut_after=1000"
curl -sS "http://localhost:9000/restore-points/rp-daily-2026-11-29/blocks/2?fault=corrupt"
# 经恢复 API 演练（direct 模式）：预期 502，且 /budget 显示只扣了实际读到的字节
curl -sS -D - "http://127.0.0.1:8000/restore-points/rp-daily-2026-11-29/blocks/2"
curl -sS http://127.0.0.1:8000/budget
```

`tests/test_budget_api.py` 用同样的环境级故障注入了覆盖断流、坏块的计费与归还。

### bill 模式值班员结算演练

```bash
GSB_ORIGIN_SETTLEMENT_MODE=bill docker compose up --build
# 另开终端，给异地源加上断流故障后取块：预期 502，整块预留被挂账
curl -sS "http://127.0.0.1:8000/restore-points/rp-daily-2026-11-29/blocks/2"
# 看待结算账目：status=open，reserved_bytes 是整块，observed_bytes 仅供参考
curl -sS "http://127.0.0.1:8000/accounts?status=open"
# 值班员重查异地账单：查到 final 用量后扣对应字节、归还未用额度
curl -sS -X POST "http://127.0.0.1:8000/accounts/1/recheck"
# 再查一次是幂等的：settled_now=false，不会二次扣款
curl -sS -X POST "http://127.0.0.1:8000/accounts/1/recheck"
curl -sS "http://127.0.0.1:8000/budget"
```

`tests/test_settlement_api.py`、`tests/test_settlement_pending.py` 和
`tests/test_origin_bills.py` 覆盖了上述流程的真实 HTTP 集成版本。
