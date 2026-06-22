# 尼日跨库迁移执行器

源库（`ng_loan_market` / `ng_loan_core`）与目标库（`id` / `id2`）**不在同一 MySQL 实例**时使用本目录脚本。

SQL 方案见上级目录：[feishu_optimized_sql_content.md](../feishu_optimized_sql_content.md)

**前提**：目标库正式表已建好。物化表 `dt_mig_*` 建在**目标库**，Step0 只 DROP/CREATE 物化表，不碰正式表。

## 文件

| 文件 | 说明 |
|------|------|
| `ng_migration_run.py` | 主脚本（step0 / user / application / verify / drop_staging） |
| `ng_migration_batch.sh` | 同机迁移备用 |
| `ng_migration.env.example` | 配置模板 |
| `ng_migration.env` | 本地凭据（gitignore） |

## 部署与更新（远程 165.154.176.95）

```bash
# 本地改代码后
cd docs/migration/ng-migration-runner
git add -A && git commit -m "..." && git push origin main

# 远程
ssh root@165.154.176.95
cd /opt/ng-migration-runner
git pull origin main
# ng_migration.env 仅在远程维护，不提交 git
```

## 快速开始

```bash
pip3 install pymysql
cp ng_migration.env.example ng_migration.env   # 填密码

# 1. 目标库物化（约 1~3h，只跑一次）
python3 ng_migration_run.py step0

# 2. 分批灌 user 系
python3 ng_migration_run.py user

# 3. application + loan
python3 ng_migration_run.py application

# 4. 校验
python3 ng_migration_run.py verify

# 5. 可选：删除目标库 dt_mig_* 物化表
python3 ng_migration_run.py drop_staging
```

## 目标库物化表（Step0）

| 表 | 用途 |
|----|------|
| `dt_mig_ud_info` | 每用户最新 user_data（含银行卡字段） |
| `dt_mig_lup_latest` | 每 (appId,mobile) 最新 password |
| `dt_mig_dac_latest` / `dt_mig_dac_channel` | 设备渠道 |
| `dt_mig_uri_latest` | 每用户最新注册 IP |
| `dt_mig_user_batch_wN` | 每 worker 批次临时键表 |

`user_info` / `user_bankcard` 在目标库 JOIN 物化表，不再逐行标量子查询。

### Step0 并行（加速全量物化）

```bash
STEP0_WORKERS=6      # 线程池大小
STEP0_UD_SHARDS=4    # user_data 按 userId 分片
STEP0_LUP_SHARDS=4    # log_user_password 按 appId 分片
STEP0_URI_SHARDS=4    # user_reg_ip 按 userId 分片
STEP0_CHUNK=10000     # 每批 fetch/insert 行数
```

四张物化表**同时写**（ud / lup / dac / uri 并行），每张表内再按 id 分片多线程。使用 SSDictCursor 流式读，降低内存。

改完 step0 逻辑后需**停掉旧 step0 重跑**（会 DROP 重建物化表）。

## 多 worker 并行

```bash
LO=0        HI=3000000 WORKERS=1 PROGRESS_FILE=/tmp/mig_w1.env python3 ng_migration_run.py user &
LO=3000000  HI=6000000 WORKERS=1 PROGRESS_FILE=/tmp/mig_w2.env python3 ng_migration_run.py user &
wait
```

## 配置项

`SOURCE_*` / `TARGET_*` / `USER_BATCH` / `WORKERS` / `STEP0_CHUNK` / `LOG_FILE`
