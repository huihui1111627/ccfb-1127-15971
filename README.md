# striperaid — 在线条带化单校验存储

用本地文件模拟多块磁盘的 RAID-5 风格条带化存储,核心能力是**在线重排**:不停前台
读写即可加盘、减盘、修改条带块大小;重排过程中任意时刻断电(杀进程)、坏盘都不丢数据。

## 为什么需要它

四块盘的阵列快满时,传统做法要先把数据全部倒出、重建阵列再倒回,期间停服数天。
本系统通过新旧两代布局共存 + 覆盖前留底 + 写日志,实现加盘后数据在线重分布到更宽条带。

## 核心设计

### 1. 物理槽位与帧

每块盘是 `disk-<id>/chunks/` 下的一组槽位文件 `slot-<stripe>`。每个文件是一个带帧头的定长帧:

```
magic | version | gen | stripe | role | payloadLen | headerCRC | payload | payloadCRC
```

- **gen(布局代数)**:重排一次 +1,帧头自带代数,重启后无需外部索引即可判断属于新布局还是旧布局
- **role**:数据块 `D` 还是校验块 `P`
- **双 CRC**:帧头与载荷各一个 CRC,半写/位腐烂能被精确识别
- 帧写入走**临时文件 + fsync + rename**,单帧永远要么是旧整帧、要么是新整帧,不存在半帧

物理槽位按**条带号**寻址(不是条带内槽位号),否则校验轮换会让不同条带写到同一文件互相覆盖。

### 2. 布局与校验轮换

```
paritySlot(s) = (s * (N-1)) % N
```

校验槽随条带号在 N 块盘上 left-symmetric 轮换,长期均匀分布,不会集中在一块盘。
数据槽按顺序承载逻辑块 `s*(N-1)+0 .. s*(N-1)+N-2`。

### 3. 在线重排协议(关键)

新旧两代布局会映射到**同一个物理槽位** —— 新条带写入时可能覆盖还没搬走的旧数据。
每个新条带的搬运严格按四阶段、每步 fsync 落 journal:

```
begin   → 该条带占用的槽位上,凡装着旧代帧的,覆盖前整体复制到 backup 区留底
backed  → 留底完成(数据块和校验块都留)
        → 按字节从旧布局读出数据(自动处理新旧 chunkSize 不同的重切分),重算校验
        → 逐块原子写新帧
commit  → 整带完整后才推进游标
```

- **游标只在 commit 后推进**,严格递增 → 任意逻辑位置在一次重排中只搬一次
- 断电后无 commit 的条带一律视为未完成,从旧布局(原位或备份)整体重做;备份幂等、帧写原子,重做安全
- 重排结束:删旧代原帧 → 删备份 → 原子切换 `meta.json` → 删 journal,全部幂等可重入

### 4. 两级日志

| 日志 | 保护对象 | 协议 |
|---|---|---|
| `rebuild.log` | 重排(条带迁移) | transit / begin / backed / commit |
| `write-intent.log` | 前台 RMW 条带写(防撕裂) | begin(写前留底到 writeback)/ end |

前台一个条带的 N 个帧要一起更新,若在中途断电会形成"部分新帧+部分旧帧"的撕裂条带。
写意图在覆盖前把原帧留底,重启时**有 begin 无 end 的条带用留底回滚**到写之前的完整状态。

### 5. 三级块读取

读一个逻辑块按顺序解析:

1. 物理槽位原帧,gen/条带/角色匹配直接用
2. 原帧缺失/被新一代覆盖/CRC 损坏 → 找 `backup`(或 `writeback`)同代完整副本
3. 备份也没有 → 用同条带其余 N-1 块**异或重建**(单校验允许任意一块缺失)

重建为**非递归直接读 + 计数**,两块及以上同时不可用才报错,避免多块缺失时相互递归死锁。

### 6. 故障模型

- **坏盘**:`KillDisk` 把该盘 chunks 目录改名 `quarantine`(模拟物理下线),标记 dead,
  读走重建、写跳过(降级);`ReviveDisk` 清标记并巡检,用校验逐块重建补齐
- **帧损坏**:`InjectCorruption` 翻转载荷字节,CRC 失败后巡检自动重建修复
- **重排中坏盘**:重排暂停,revive 巡检后续跑;旧代槽位若已让给新帧,修复块转写备份,绝不覆盖新帧

## 目录结构

```
internal/array/     存储核心:布局、帧、journal、重排、故障、巡检
internal/server/    HTTP API + 内嵌监控网页(web/index.html)
internal/harness/   验收框架:子进程 + HTTP,真实 SIGKILL/坏盘/损坏注入
cmd/striperaid/     主程序:create / serve
cmd/accept/         端到端验收程序
```

## 使用

```bash
go build -o bin/striperaid ./cmd/striperaid
go build -o bin/accept   ./cmd/accept

# 建阵列:4 块盘、块 256KiB、卷 256MiB、单盘容量上限 2GiB
./bin/striperaid create --root data --disks 0,1,2,3 \
  --chunk 256KiB --size 256MiB --disk-cap 2GiB

# 启动服务,浏览器打开监控网页
./bin/striperaid serve --root data --addr :8080
```

网页展示:每块盘容量/占用、新旧布局各覆盖到哪个位置、重排速度与 ETA、
前台读写 P50/P95/P99 延迟、每个逻辑位置的搬运次数(一次重排恒为 1)。

### HTTP API

| 接口 | 作用 |
|---|---|
| `GET /api/status` | 阵列与重排状态、磁盘占用、延迟 |
| `GET /api/moves` | 每个逻辑块的搬运次数 |
| `GET /api/io?offset=&length=` | 前台读 |
| `POST /api/io?offset=` | 前台写(请求体为数据) |
| `POST /api/rebalance` | `{"disks":[...],"chunk_size":N}` 加盘/减盘/改块大小 |
| `POST /api/disk/kill` / `revive` | 模拟坏盘 / 恢复并巡检 |
| `POST /api/fault/corrupt` | 随机损坏一帧 |
| `POST /api/scrub` | 全阵列巡检并修复 |

## 验收

```bash
./bin/accept --size 256MiB --chunk 64KiB --disk-cap 2GiB \
  --kill-every 4 --max-kills 6 --kill-disk-mod 2 --corrupt-mod 3
```

验收程序把 `striperaid serve` 当**子进程**拉起,所有 I/O 走 HTTP:

1. 固定种子写满整卷,同步维护一份内存参照
2. 发起重排,多个 worker 并发前台随机读写(写更新参照,读立即逐块比对)
3. 重排每推进若干条带 `SIGKILL` 真实杀子进程(独立进程组,整组回收),journal 自动续跑
4. 定期坏盘+恢复、注入帧损坏+巡检
5. 结束后全量逐字节对照内存参照 + 全阵列异或巡检,输出重排耗时与延迟分位

已验证场景(64MiB,6 次 SIGKILL + 3 次坏盘 + 2 次损坏):**数据不一致 0、真实 IO 错误 0、
巡检错误 0**。更大容量把 `--size` 调到数 GiB 即可,协议与容量无关。

## 测试

```bash
go test ./internal/array/ -count=1 -timeout 240s
```

覆盖:基础读写、子区间写、校验轮换、扩盘、缩盘+改块大小、仅改块大小、连续两次重排、
重排中前台并发写、坏盘降级/恢复、帧损坏修复、重排各阶段断电恢复(含 backed 后断电)、
重启后坏盘组合、撕裂前台写回滚、搬运次数恒为 1。
