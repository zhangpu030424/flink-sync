#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
尼日老库 → id 库 跨机迁移脚本（源库与目标库可不在同一 MySQL 实例）

源库：10.52.x ng_loan_market / ng_loan_core（只读）
目标库：101.47.x id / id2（正式表 + 物化表 dt_mig_*）

group_user_id = user_id（u.id）
Step0 在目标库物化 dt_mig_ud_info / dt_mig_lup_latest / dt_mig_dac_* / dt_mig_uri_latest

依赖：pip install pymysql

用法：
  python3 ng_migration_run.py step0          # 目标库物化（约 1~3h，只跑一次）
  python3 ng_migration_run.py user          # 分批灌 user 系
  python3 ng_migration_run.py application  # application + loan
  python3 ng_migration_run.py verify
  python3 ng_migration_run.py drop_staging   # 可选：删除目标库 dt_mig_* 物化表
"""
import argparse
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    import pymysql
    from pymysql.cursors import DictCursor, SSDictCursor
except ImportError:
    print("请先安装: pip install pymysql", file=sys.stderr)
    sys.exit(1)

HERE = Path(__file__).resolve().parent
ENV_FILE = HERE / "ng_migration.env"


def load_env() -> Dict[str, str]:
    if ENV_FILE.exists():
        for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())
    cfg = {
        "source_host": os.environ.get("SOURCE_HOST", "127.0.0.1"),
        "source_port": int(os.environ.get("SOURCE_PORT", "3306")),
        "source_user": os.environ.get("SOURCE_USER", "root"),
        "source_password": os.environ.get("SOURCE_PASSWORD", ""),
        "target_host": os.environ.get("TARGET_HOST", "127.0.0.1"),
        "target_port": int(os.environ.get("TARGET_PORT", "3306")),
        "target_user": os.environ.get("TARGET_USER", "id"),
        "target_password": os.environ.get("TARGET_PASSWORD", ""),
        "target_db": os.environ.get("TARGET_DB", "id"),
        "max_user_id": int(os.environ.get("MAX_USER_ID", "9153604")),
        "max_app_id": os.environ.get("MAX_APP_ID", "").strip(),
        "user_batch": int(os.environ.get("USER_BATCH", "5000")),
        "app_batch": int(os.environ.get("APP_BATCH", "50000")),
        "workers": int(os.environ.get("WORKERS", "1")),
        "progress_file": os.environ.get("PROGRESS_FILE", "/tmp/ng_mig_progress.env"),
        "log_file": os.environ.get("LOG_FILE", "").strip(),
        "log_every": int(os.environ.get("LOG_EVERY", "10")),
        "step0_chunk": int(os.environ.get("STEP0_CHUNK", "10000")),
        "step0_workers": int(os.environ.get("STEP0_WORKERS", "6")),
        "step0_ud_shards": int(os.environ.get("STEP0_UD_SHARDS", "4")),
        "step0_lup_shards": int(os.environ.get("STEP0_LUP_SHARDS", "4")),
        "step0_uri_shards": int(os.environ.get("STEP0_URI_SHARDS", "4")),
        "lo": os.environ.get("LO", "").strip(),
        "hi": os.environ.get("HI", "").strip(),
    }
    return cfg


def connect_source(cfg: Dict[str, Any]):
    return pymysql.connect(
        host=cfg["source_host"],
        port=cfg["source_port"],
        user=cfg["source_user"],
        password=cfg["source_password"],
        charset="utf8mb4",
        autocommit=False,
        cursorclass=DictCursor,
    )


def connect_target(cfg: Dict[str, Any]):
    return pymysql.connect(
        host=cfg["target_host"],
        port=cfg["target_port"],
        user=cfg["target_user"],
        password=cfg["target_password"],
        database=cfg["target_db"],
        charset="utf8mb4",
        autocommit=False,
        cursorclass=DictCursor,
    )


def exec_sql(conn, sql: str, params: Optional[tuple] = None) -> int:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.rowcount


def exec_many_statements(conn, sql_block: str) -> None:
    """按分号拆分执行（跳过空语句）。"""
    buf: List[str] = []
    for line in sql_block.splitlines():
        stripped = line.strip()
        if stripped.startswith("--"):
            continue
        buf.append(line)
    text = "\n".join(buf)
    parts = [p.strip() for p in text.split(";") if p.strip()]
    with conn.cursor() as cur:
        for part in parts:
            cur.execute(part)


def load_progress(path: str) -> Dict[str, str]:
    out: Dict[str, str] = {}
    p = Path(path)
    if not p.exists():
        return out
    for line in p.read_text(encoding="utf-8").splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def save_progress(path: str, key: str, val: str) -> None:
    data = load_progress(path)
    data[key] = val
    lines = [f"{k}={v}" for k, v in sorted(data.items())]
    Path(path).write_text("\n".join(lines) + "\n", encoding="utf-8")


_log_file: Optional[str] = None
_log_lock = threading.Lock()


def init_log(cfg: Dict[str, Any]) -> None:
    global _log_file
    _log_file = cfg.get("log_file") or None
    if _log_file:
        Path(_log_file).parent.mkdir(parents=True, exist_ok=True)


def mig_log(msg: str) -> None:
    line = f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}"
    with _log_lock:
        try:
            print(line, flush=True)
        except UnicodeEncodeError:
            sys.stdout.buffer.write((line + "\n").encode("utf-8", errors="replace"))
            sys.stdout.buffer.flush()
        if _log_file:
            with open(_log_file, "a", encoding="utf-8") as f:
                f.write(line + "\n")


def _fmt_speed(rows: int, elapsed: float) -> str:
    if elapsed <= 0:
        return "n/a"
    if rows > 0:
        rps = rows / elapsed
        ms = elapsed * 1000 / rows
        return f"{rps:.1f} rows/s, {ms:.1f} ms/row"
    return f"{elapsed:.2f}s"


def log_step(prefix: str, step: str, rows: int, elapsed: float, extra: str = "") -> None:
    speed = _fmt_speed(rows, elapsed)
    suffix = f" | {extra}" if extra else ""
    mig_log(f"{prefix} {step}: rows={rows} elapsed={elapsed:.2f}s ({speed}){suffix}")


def log_batch_summary(prefix: str, batch_elapsed: float, steps: List[Tuple[str, int, float]]) -> None:
    """steps: [(step_name, rows, elapsed), ...]"""
    total_rows = sum(r for _, r, _ in steps)
    parts = []
    for name, rows, el in steps:
        pct = (el / batch_elapsed * 100) if batch_elapsed > 0 else 0
        parts.append(f"{name}={el:.1f}s/{rows}r({pct:.0f}%)")
    mig_log(
        f"{prefix} BATCH_DONE total={batch_elapsed:.2f}s "
        f"throughput={_fmt_speed(total_rows, batch_elapsed)} | " + " ".join(parts)
    )


class CumulativeStats:
    def __init__(self, label: str, prefix: str, every: int) -> None:
        self.label = label
        self.prefix = prefix
        self.every = max(1, every)
        self.batch_count = 0
        self.total_elapsed = 0.0
        self.step_stats: Dict[str, Dict[str, float]] = {}

    def add_batch(self, batch_elapsed: float, steps: List[Tuple[str, int, float]]) -> None:
        self.batch_count += 1
        self.total_elapsed += batch_elapsed
        for name, rows, el in steps:
            s = self.step_stats.setdefault(name, {"rows": 0, "elapsed": 0.0})
            s["rows"] += rows
            s["elapsed"] += el
        if self.batch_count % self.every == 0:
            self._print_summary()

    def _print_summary(self) -> None:
        total_rows = sum(s["rows"] for s in self.step_stats.values())
        mig_log(
            f"{self.prefix} CUMULATIVE [{self.label}] batches={self.batch_count} "
            f"total={self.total_elapsed:.1f}s avg_batch={self.total_elapsed / self.batch_count:.2f}s "
            f"overall={_fmt_speed(total_rows, self.total_elapsed)}"
        )
        for name, s in sorted(self.step_stats.items(), key=lambda x: -x[1]["elapsed"]):
            mig_log(
                f"{self.prefix}   - {name}: rows={int(s['rows'])} elapsed={s['elapsed']:.1f}s "
                f"({_fmt_speed(int(s['rows']), s['elapsed'])})"
            )

    def finish(self) -> None:
        if self.batch_count % self.every != 0:
            self._print_summary()


_worker_stats: Dict[int, CumulativeStats] = {}
_app_stats: Optional[CumulativeStats] = None


def _get_worker_stats(cfg: Dict[str, Any], worker_id: int) -> CumulativeStats:
    if worker_id not in _worker_stats:
        _worker_stats[worker_id] = CumulativeStats(
            "user", f"[W{worker_id}]", cfg["log_every"]
        )
    return _worker_stats[worker_id]


MATERIALIZED_TABLES = (
    "dt_mig_ud_info",
    "dt_mig_lup_latest",
    "dt_mig_dac_latest",
    "dt_mig_dac_channel",
    "dt_mig_uri_latest",
)


def _batch_table_name(worker_id: int) -> str:
    return f"dt_mig_user_batch_w{worker_id}"


DAC_JOIN = """
    LEFT JOIN (
        SELECT dac1.deviceId, dac1.channel,
               dac1.google_ads_campaign_id, dac1.google_ads_adgroup_id,
               dac1.fb_install_referrer_campaign_id,
               dac1.fb_install_referrer_campaign_group_id
        FROM ng_loan_market.device_ad_channel dac1
        INNER JOIN (
            SELECT deviceId, MAX(id) AS max_id
            FROM ng_loan_market.device_ad_channel WHERE deviceId > 0
            GROUP BY deviceId
        ) t ON t.max_id = dac1.id
    ) dac ON dac.deviceId = u.`deviceId` AND u.`deviceId` > 0
"""


def _create_materialized_tables(cfg: Dict[str, Any]) -> None:
    """在目标库建 dt_mig_* 物化表（DROP 仅针对物化表，不碰正式表）。"""
    tgt = connect_target(cfg)
    try:
        _session_opts(tgt)
        ddl = """
        DROP TABLE IF EXISTS dt_mig_user_batch_w0;
        DROP TABLE IF EXISTS dt_mig_user_batch_w1;
        DROP TABLE IF EXISTS dt_mig_user_batch_w2;
        DROP TABLE IF EXISTS dt_mig_user_batch_w3;
        DROP TABLE IF EXISTS dt_mig_user_batch_w4;
        DROP TABLE IF EXISTS dt_mig_user_batch_w5;
        DROP TABLE IF EXISTS dt_mig_user_batch_w6;
        DROP TABLE IF EXISTS dt_mig_user_batch_w7;
        DROP TABLE IF EXISTS dt_mig_user_batch_w8;
        DROP TABLE IF EXISTS dt_mig_ud_info;
        DROP TABLE IF EXISTS dt_mig_lup_latest;
        DROP TABLE IF EXISTS dt_mig_dac_latest;
        DROP TABLE IF EXISTS dt_mig_dac_channel;
        DROP TABLE IF EXISTS dt_mig_uri_latest;

        CREATE TABLE dt_mig_ud_info (
            `userId` BIGINT UNSIGNED NOT NULL,
            ud_id INT DEFAULT NULL,
            bvn VARCHAR(64) DEFAULT NULL,
            `firstName` VARCHAR(64) DEFAULT NULL,
            `middleName` VARCHAR(64) DEFAULT NULL,
            `lastName` VARCHAR(64) DEFAULT NULL,
            email VARCHAR(128) DEFAULT NULL,
            birthday VARCHAR(32) DEFAULT NULL,
            gender TINYINT DEFAULT NULL,
            `addressState` VARCHAR(64) DEFAULT NULL,
            `addressDistrict` VARCHAR(64) DEFAULT NULL,
            address VARCHAR(255) DEFAULT NULL,
            company VARCHAR(128) DEFAULT NULL,
            education TINYINT DEFAULT NULL,
            marital TINYINT DEFAULT NULL,
            profession VARCHAR(64) DEFAULT NULL,
            salary INT DEFAULT NULL,
            `emergencyContact` TEXT,
            `numberOfChildren` TINYINT DEFAULT NULL,
            `payCycle` TINYINT DEFAULT NULL,
            `salaryDay` TINYINT DEFAULT NULL,
            bankCode VARCHAR(64) DEFAULT NULL,
            bankAccount VARCHAR(64) DEFAULT NULL,
            PRIMARY KEY (`userId`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

        CREATE TABLE dt_mig_lup_latest (
            `appId` INT NOT NULL DEFAULT 0,
            mobile VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
            password VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
            KEY idx_app_mobile (`appId`, mobile)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

        CREATE TABLE dt_mig_dac_latest (
            id INT NOT NULL,
            `deviceId` INT NOT NULL,
            channel VARCHAR(191) DEFAULT NULL,
            google_ads_campaign_id VARCHAR(191) DEFAULT NULL,
            google_ads_adgroup_id VARCHAR(191) DEFAULT NULL,
            fb_install_referrer_campaign_id VARCHAR(191) DEFAULT NULL,
            fb_install_referrer_campaign_group_id VARCHAR(191) DEFAULT NULL,
            PRIMARY KEY (id),
            UNIQUE KEY uk_device_id (`deviceId`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

        CREATE TABLE dt_mig_dac_channel (
            `deviceId` INT NOT NULL,
            channel VARCHAR(191) DEFAULT NULL,
            PRIMARY KEY (`deviceId`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

        CREATE TABLE dt_mig_uri_latest (
            `userId` BIGINT UNSIGNED NOT NULL,
            ip VARCHAR(64) DEFAULT NULL,
            PRIMARY KEY (`userId`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
        """
        exec_many_statements(tgt, ddl)
        for wid in range(9):
            exec_sql(tgt, f"""
                CREATE TABLE IF NOT EXISTS {_batch_table_name(wid)} (
                    user_id BIGINT UNSIGNED NOT NULL,
                    app_id INT DEFAULT NULL,
                    mobile VARCHAR(191) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
                    device_id INT DEFAULT NULL,
                    created_ts BIGINT DEFAULT NULL,
                    app_name VARCHAR(128) DEFAULT NULL,
                    PRIMARY KEY (user_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """)
        tgt.commit()
    finally:
        tgt.close()


INSERT_UD_INFO_SQL = """INSERT INTO dt_mig_ud_info (
    `userId`, ud_id, bvn, `firstName`, `middleName`, `lastName`, email, birthday, gender,
    `addressState`, `addressDistrict`, address, company, education, marital, profession,
    salary, `emergencyContact`, `numberOfChildren`, `payCycle`, `salaryDay`,
    bankCode, bankAccount
) VALUES (
    %(userId)s, %(ud_id)s, %(bvn)s, %(firstName)s, %(middleName)s, %(lastName)s,
    %(email)s, %(birthday)s, %(gender)s, %(addressState)s, %(addressDistrict)s,
    %(address)s, %(company)s, %(education)s, %(marital)s, %(profession)s, %(salary)s,
    %(emergencyContact)s, %(numberOfChildren)s, %(payCycle)s, %(salaryDay)s,
    %(bankCode)s, %(bankAccount)s
)"""

INSERT_LUP_SQL = (
    "INSERT INTO dt_mig_lup_latest (`appId`, mobile, password) "
    "VALUES (%(appId)s, %(mobile)s, %(password)s)"
)

INSERT_DAC_SQL = """INSERT INTO dt_mig_dac_latest (
    id, `deviceId`, channel, google_ads_campaign_id, google_ads_adgroup_id,
    fb_install_referrer_campaign_id, fb_install_referrer_campaign_group_id
) VALUES (
    %(id)s, %(deviceId)s, %(channel)s, %(google_ads_campaign_id)s, %(google_ads_adgroup_id)s,
    %(fb_install_referrer_campaign_id)s, %(fb_install_referrer_campaign_group_id)s
)"""

INSERT_URI_SQL = "INSERT INTO dt_mig_uri_latest (`userId`, ip) VALUES (%(userId)s, %(ip)s)"


def _id_shards(max_id: int, shards: int) -> List[Tuple[int, int]]:
    if max_id <= 0:
        return [(0, 0)]
    shards = max(1, shards)
    if shards == 1:
        return [(0, max_id)]
    span = (max_id + shards - 1) // shards
    out: List[Tuple[int, int]] = []
    lo = 0
    while lo < max_id:
        hi = min(lo + span, max_id)
        out.append((lo, hi))
        lo = hi
    return out


def _step0_source_bounds(cfg: Dict[str, Any]) -> Dict[str, int]:
    m = "ng_loan_market"
    src = connect_source(cfg)
    try:
        with src.cursor() as cur:
            cur.execute(f"SELECT MAX(`userId`) AS m FROM {m}.user_data")
            max_ud_user = int(cur.fetchone()["m"] or 0)
            cur.execute(f"SELECT MAX(`appId`) AS m FROM {m}.log_user_password")
            max_app_id = int(cur.fetchone()["m"] or 0)
            cur.execute(f"SELECT MAX(`userId`) AS m FROM {m}.user_reg_ip")
            max_uri_user = int(cur.fetchone()["m"] or 0)
    finally:
        src.close()
    return {
        "max_ud_user": max_ud_user,
        "max_app_id": max_app_id,
        "max_uri_user": max_uri_user,
    }


def _stream_source_to_target(
    cfg: Dict[str, Any],
    label: str,
    source_sql: str,
    insert_sql: str,
    params: Optional[tuple] = None,
) -> int:
    """源库 SSDictCursor 流式读，避免大结果集占满内存。"""
    chunk = cfg["step0_chunk"]
    src = connect_source(cfg)
    tgt = connect_target(cfg)
    total = 0
    t0 = time.perf_counter()
    try:
        _session_opts(tgt)
        with src.cursor(SSDictCursor) as sc:
            sc.execute(source_sql, params)
            while True:
                rows = sc.fetchmany(chunk)
                if not rows:
                    break
                with tgt.cursor() as tc:
                    tc.executemany(insert_sql, rows)
                tgt.commit()
                total += len(rows)
                if total % chunk == 0 or len(rows) < chunk:
                    mig_log(f"  step0 {label}: +{len(rows)} total={total}")
        mig_log(f"  step0 {label} DONE rows={total} elapsed={time.perf_counter()-t0:.1f}s")
    finally:
        src.close()
        tgt.close()
    return total


def _step0_ud_info_shard(cfg: Dict[str, Any], lo: int, hi: int, shard_id: int) -> int:
    m = "ng_loan_market"
    sql = f"""
        SELECT ud.`userId`, ud.id AS ud_id, ud.bvn, ud.`firstName`, ud.`middleName`, ud.`lastName`,
               ud.email, ud.birthday, ud.gender, ud.`addressState`, ud.`addressDistrict`,
               ud.address, ud.company, ud.education, ud.marital, ud.profession, ud.salary,
               ud.`emergencyContact`, ud.`numberOfChildren`, ud.`payCycle`, ud.`salaryDay`,
               ud.bankCode, ud.bankAccount
        FROM {m}.user_data ud
        INNER JOIN (
            SELECT `userId`, MAX(id) AS max_id FROM {m}.user_data
            WHERE `userId` > %s AND `userId` <= %s
            GROUP BY `userId`
        ) t ON t.max_id = ud.id
    """
    return _stream_source_to_target(
        cfg, f"dt_mig_ud_info[s{shard_id}:{lo},{hi}]",
        sql, INSERT_UD_INFO_SQL, (lo, hi),
    )


def _step0_lup_shard(cfg: Dict[str, Any], lo: int, hi: int, shard_id: int) -> int:
    m = "ng_loan_market"
    sql = f"""
        SELECT l1.`appId`, l1.mobile, l1.password
        FROM {m}.log_user_password l1
        INNER JOIN (
            SELECT `appId`, mobile, MAX(id) AS max_id
            FROM {m}.log_user_password
            WHERE `appId` > %s AND `appId` <= %s
            GROUP BY `appId`, mobile
        ) t ON t.max_id = l1.id
    """
    return _stream_source_to_target(
        cfg, f"dt_mig_lup_latest[s{shard_id}:{lo},{hi}]",
        sql, INSERT_LUP_SQL, (lo, hi),
    )


def _step0_dac(cfg: Dict[str, Any]) -> int:
    m = "ng_loan_market"
    total = _stream_source_to_target(
        cfg, "dt_mig_dac_latest",
        f"""
        SELECT dac1.id, dac1.`deviceId`, dac1.channel,
               dac1.google_ads_campaign_id, dac1.google_ads_adgroup_id,
               dac1.fb_install_referrer_campaign_id, dac1.fb_install_referrer_campaign_group_id
        FROM {m}.device_ad_channel dac1
        INNER JOIN (
            SELECT `deviceId`, MAX(id) AS max_id
            FROM {m}.device_ad_channel
            WHERE `deviceId` IS NOT NULL AND `deviceId` > 0
            GROUP BY `deviceId`
        ) t ON t.max_id = dac1.id
        """,
        INSERT_DAC_SQL,
    )
    tgt = connect_target(cfg)
    try:
        exec_sql(tgt, """
            INSERT INTO dt_mig_dac_channel (`deviceId`, channel)
            SELECT `deviceId`, channel FROM dt_mig_dac_latest
            WHERE `deviceId` IS NOT NULL AND `deviceId` > 0
        """)
        tgt.commit()
        mig_log("  step0 dt_mig_dac_channel DONE")
    finally:
        tgt.close()
    return total


def _step0_uri_shard(cfg: Dict[str, Any], lo: int, hi: int, shard_id: int) -> int:
    m = "ng_loan_market"
    sql = f"""
        SELECT uri1.`userId`, uri1.ip
        FROM {m}.user_reg_ip uri1
        INNER JOIN (
            SELECT `userId`, MAX(id) AS max_id FROM {m}.user_reg_ip
            WHERE `userId` > %s AND `userId` <= %s
            GROUP BY `userId`
        ) t ON t.max_id = uri1.id
    """
    return _stream_source_to_target(
        cfg, f"dt_mig_uri_latest[s{shard_id}:{lo},{hi}]",
        sql, INSERT_URI_SQL, (lo, hi),
    )


def step0_materialize(cfg: Dict[str, Any]) -> None:
    """Step0：多线程分片物化（表级并行 + userId/appId 分片）。"""
    mig_log(f"== Step0 目标库物化 @ {cfg['target_host']}/{cfg['target_db']} ==")
    t0 = time.perf_counter()
    _create_materialized_tables(cfg)

    bounds = _step0_source_bounds(cfg)
    ud_shards = _id_shards(bounds["max_ud_user"], cfg["step0_ud_shards"])
    lup_shards = _id_shards(bounds["max_app_id"], cfg["step0_lup_shards"])
    uri_shards = _id_shards(bounds["max_uri_user"], cfg["step0_uri_shards"])
    pool_size = max(1, cfg["step0_workers"])

    mig_log(
        f"  step0 parallel workers={pool_size} "
        f"ud_shards={len(ud_shards)} lup_shards={len(lup_shards)} uri_shards={len(uri_shards)} "
        f"(max_userId={bounds['max_ud_user']} max_appId={bounds['max_app_id']})"
    )

    tasks = []
    for i, (lo, hi) in enumerate(ud_shards):
        tasks.append(("ud", i, lo, hi))
    for i, (lo, hi) in enumerate(lup_shards):
        tasks.append(("lup", i, lo, hi))
    tasks.append(("dac", 0, 0, 0))
    for i, (lo, hi) in enumerate(uri_shards):
        tasks.append(("uri", i, lo, hi))

    def _run_task(task: Tuple[str, int, int, int]) -> Tuple[str, int]:
        kind, sid, lo, hi = task
        if kind == "ud":
            return kind, _step0_ud_info_shard(cfg, lo, hi, sid)
        if kind == "lup":
            return kind, _step0_lup_shard(cfg, lo, hi, sid)
        if kind == "dac":
            return kind, _step0_dac(cfg)
        return kind, _step0_uri_shard(cfg, lo, hi, sid)

    totals: Dict[str, int] = {"ud": 0, "lup": 0, "dac": 0, "uri": 0}
    with ThreadPoolExecutor(max_workers=pool_size) as pool:
        futs = [pool.submit(_run_task, t) for t in tasks]
        for f in as_completed(futs):
            kind, n = f.result()
            totals[kind] += n

    mig_log(
        f"  step0 shard totals: ud_info={totals['ud']} lup={totals['lup']} "
        f"dac={totals['dac']} uri={totals['uri']}"
    )

    tgt = connect_target(cfg)
    try:
        with tgt.cursor() as cur:
            for tbl in MATERIALIZED_TABLES:
                cur.execute(f"SELECT COUNT(*) AS c FROM `{tbl}`")
                mig_log(f"  step0 {tbl}: {cur.fetchone()['c']} rows")
    finally:
        tgt.close()

    mig_log(f"== Step0 完成 total={time.perf_counter()-t0:.1f}s ==")


def check_materialized(cfg: Dict[str, Any]) -> None:
    tgt = connect_target(cfg)
    try:
        with tgt.cursor() as cur:
            for tbl in MATERIALIZED_TABLES:
                cur.execute(f"SELECT COUNT(*) AS c FROM `{tbl}`")
                cnt = int(cur.fetchone()["c"])
                if cnt == 0:
                    raise RuntimeError(
                        f"目标库 `{tbl}` 为空，请先运行: python3 ng_migration_run.py step0"
                    )
                mig_log(f"check {tbl}: {cnt} rows")
    finally:
        tgt.close()


def drop_staging_tables(cfg: Dict[str, Any]) -> None:
    tgt = connect_target(cfg)
    try:
        parts = ["DROP TABLE IF EXISTS dt_mig_user_batch_w%d" % i for i in range(9)]
        parts += [f"DROP TABLE IF EXISTS `{t}`" for t in MATERIALIZED_TABLES]
        exec_many_statements(tgt, ";\n".join(parts) + ";")
        tgt.commit()
        mig_log("== 已删除目标库 dt_mig_* 物化表 ==")
    finally:
        tgt.close()


def _session_opts(conn) -> None:
    exec_sql(conn, "SET SESSION unique_checks = 0")
    exec_sql(conn, "SET SESSION foreign_key_checks = 0")


def migrate_user_batch(cfg: Dict[str, Any], lo: int, hi: int, worker_id: int = 0) -> None:
    """单批：源库 SELECT → 目标库 INSERT；user_info/bankcard 用目标库物化表 JOIN。"""
    m = "ng_loan_market"
    batch_tbl = _batch_table_name(worker_id)
    prefix = f"[W{worker_id} batch ({lo},{hi}]"
    batch_t0 = time.perf_counter()
    step_timings: List[Tuple[str, int, float]] = []

    t_conn = time.perf_counter()
    src = connect_source(cfg)
    tgt = connect_target(cfg)
    conn_elapsed = time.perf_counter() - t_conn
    mig_log(f"{prefix} connect src+tgt {conn_elapsed:.2f}s")

    try:
        _session_opts(tgt)

        # 2.1 user
        sql_user = f"""
            SELECT
                u.id AS user_id, u.`appId` AS app_id, u.id AS group_user_id, u.id AS info_user_id,
                CASE WHEN u.mobile LIKE '+234%%' THEN u.mobile
                     WHEN u.mobile LIKE '234%%' THEN CONCAT('+', u.mobile)
                     WHEN u.mobile LIKE '0%%' THEN CONCAT('+234', SUBSTRING(u.mobile, 2))
                     ELSE CONCAT('+234', u.mobile) END AS mobile,
                CASE WHEN u.`isCancel` IN (1, '1') THEN UNIX_TIMESTAMP(u.updated) * 1000 ELSE 0 END AS closed_time,
                IFNULL(CAST(u.`deviceId` AS CHAR), '') AS reg_device_uuid,
                UNIX_TIMESTAMP(u.created) * 1000 AS reg_time,
                0 AS test_flag,
                CASE UPPER(dac.channel)
                    WHEN 'ORGANIC' THEN 'organic' WHEN 'FB' THEN 'facebook'
                    WHEN 'TT' THEN 'tiktok' WHEN 'GG' THEN 'google' ELSE NULL END AS utm_source,
                NULL AS utm_medium, NULL AS utm_campaign, NULL AS utm_content, NULL AS utm_term,
                CASE dac.channel
                    WHEN 'GG' THEN dac.google_ads_campaign_id
                    WHEN 'FB' THEN dac.fb_install_referrer_campaign_id ELSE NULL END AS campaign_id,
                CASE dac.channel
                    WHEN 'GG' THEN dac.google_ads_adgroup_id
                    WHEN 'FB' THEN dac.fb_install_referrer_campaign_group_id ELSE NULL END AS ad_group_id,
                NULL AS advertiser_id
            FROM {m}.`user` u
            {DAC_JOIN}
            WHERE u.id > %s AND u.id <= %s
        """
        t0 = time.perf_counter()
        with src.cursor() as cur:
            cur.execute(sql_user, (lo, hi))
            rows_user = cur.fetchall()
        el = time.perf_counter() - t0
        log_step(prefix, "user SELECT", len(rows_user), el)
        step_timings.append(("user_sel", len(rows_user), el))

        t0 = time.perf_counter()
        if rows_user:
            ins_user = """
                INSERT INTO `user` (
                    user_id, app_id, group_user_id, info_user_id, mobile, closed_time,
                    reg_device_uuid, reg_time, test_flag,
                    utm_source, utm_medium, utm_campaign, utm_content, utm_term,
                    campaign_id, ad_group_id, advertiser_id
                ) VALUES (
                    %(user_id)s, %(app_id)s, %(group_user_id)s, %(info_user_id)s, %(mobile)s, %(closed_time)s,
                    %(reg_device_uuid)s, %(reg_time)s, %(test_flag)s,
                    %(utm_source)s, %(utm_medium)s, %(utm_campaign)s, %(utm_content)s, %(utm_term)s,
                    %(campaign_id)s, %(ad_group_id)s, %(advertiser_id)s
                )
            """
            with tgt.cursor() as cur:
                cur.executemany(ins_user, rows_user)
        el = time.perf_counter() - t0
        log_step(prefix, "user INSERT", len(rows_user), el)
        step_timings.append(("user_ins", len(rows_user), el))

        # 2.2 user_info：源库 batch 键 → 目标库 JOIN 物化表
        sql_batch_keys = f"""
            SELECT u.id AS user_id, u.`appId` AS app_id, u.mobile,
                   u.`deviceId` AS device_id,
                   CAST(UNIX_TIMESTAMP(u.created) AS UNSIGNED) * 1000 AS created_ts,
                   ap.name AS app_name
            FROM {m}.`user` u
            LEFT JOIN {m}.app ap ON ap.id = u.`appId`
            WHERE u.id > %s AND u.id <= %s
        """
        t0 = time.perf_counter()
        with src.cursor() as cur:
            cur.execute(sql_batch_keys, (lo, hi))
            rows_batch = cur.fetchall()
        el = time.perf_counter() - t0
        log_step(prefix, "batch_keys SELECT", len(rows_batch), el)
        step_timings.append( ("batch_keys_sel", len(rows_batch), el))

        t0 = time.perf_counter()
        exec_sql(tgt, f"TRUNCATE TABLE `{batch_tbl}`")
        if rows_batch:
            with tgt.cursor() as cur:
                cur.executemany(
                    f"""INSERT INTO `{batch_tbl}`
                       (user_id, app_id, mobile, device_id, created_ts, app_name)
                       VALUES (%(user_id)s, %(app_id)s, %(mobile)s, %(device_id)s,
                               %(created_ts)s, %(app_name)s)""",
                    rows_batch,
                )
        el = time.perf_counter() - t0
        log_step(prefix, "batch_keys INSERT", len(rows_batch), el)
        step_timings.append( ("batch_keys_ins", len(rows_batch), el))

        sql_info_tgt = f"""
            INSERT INTO user_info (user_id, id_number, full_name, password, live_image, id_card, info)
            SELECT
                ub.user_id,
                IFNULL(ud.bvn, ''),
                IFNULL(TRIM(CONCAT_WS(' ', ud.`firstName`, ud.`middleName`, ud.`lastName`)), ''),
                IFNULL(lup.password, ''),
                '', '',
                IFNULL(JSON_OBJECT(
                    'email', ud.email, 'birthday', ud.birthday, 'gender', ud.gender,
                    'address', JSON_OBJECT('province', NULL, 'city', ud.`addressState`,
                        'district', ud.`addressDistrict`, 'detail', ud.address),
                    'company', ud.company, 'education', ud.education, 'marital', ud.marital,
                    'profession', ud.profession, 'salary', ud.salary,
                    'emergency_contacts', ud.`emergencyContact`,
                    'registration_ip', uri.ip,
                    'registration_time', ub.created_ts,
                    'children_num', ud.`numberOfChildren`, 'pay_cycle', ud.`payCycle`,
                    'salary_day', ud.`salaryDay`,
                    'app', JSON_OBJECT('name', ub.app_name, 'app_id', CAST(ub.app_id AS CHAR), 'version', NULL),
                    'install_source', dac_info.channel
                ), JSON_OBJECT())
            FROM `{batch_tbl}` ub
            LEFT JOIN dt_mig_ud_info ud ON ud.`userId` = ub.user_id
            LEFT JOIN dt_mig_lup_latest lup
                ON lup.`appId` = ub.app_id AND lup.mobile = ub.mobile
            LEFT JOIN dt_mig_uri_latest uri ON uri.`userId` = ub.user_id
            LEFT JOIN dt_mig_dac_channel dac_info
                ON dac_info.`deviceId` = ub.device_id AND ub.device_id > 0
        """
        t0 = time.perf_counter()
        with tgt.cursor() as cur:
            cur.execute(sql_info_tgt)
            info_rows = cur.rowcount
        el = time.perf_counter() - t0
        log_step(prefix, "user_info INSERT (target JOIN)", info_rows, el)
        step_timings.append( ("info_ins", info_rows, el))

        sql_bc_tgt = f"""
            INSERT INTO user_bankcard (id, group_user_id, bank_code, bank_account_number, is_default)
            SELECT ud.ud_id, ub.user_id, ud.bankCode, ud.bankAccount, 1
            FROM `{batch_tbl}` ub
            INNER JOIN dt_mig_ud_info ud ON ud.`userId` = ub.user_id
            WHERE ud.bankCode <> '' AND ud.bankAccount <> ''
        """
        t0 = time.perf_counter()
        with tgt.cursor() as cur:
            cur.execute(sql_bc_tgt)
            bc_rows = cur.rowcount
        el = time.perf_counter() - t0
        log_step(prefix, "user_bankcard INSERT (target JOIN)", bc_rows, el)
        step_timings.append( ("bc_ins", bc_rows, el))

                # 2.4 user_product
        sql_prod = f"""
            SELECT pick.group_user_id, CAST(pick.`productId` AS CHAR) AS product_id,
                JSON_OBJECT('repayment_method', 1, 'interest_start', 'next_day', 'term', 7, 'periods', 1,
                    'periods_days', CAST('[7]' AS JSON),
                    'param_tpl', JSON_OBJECT('interest_rate', 0, 'penalty_rate', 0.05, 'post_paid_rate', 0,
                        'reduction_rate', 0, 'roll_allowed', 0, 'roll_due_method', 1, 'rollover_rate', 0,
                        'service_fee_rate', 0, 'tax_fee_rate', 0, 'upfront_rate', 0.35, 'value_date', 0)
                ) AS schemes,
                1 AS is_open,
                IFNULL(CAST(a.amount AS UNSIGNED), 0) AS credit_amount,
                IFNULL(CAST(a.amount AS UNSIGNED), 0) AS unpaid_amount,
                0 AS locked_amount, 0 AS available_amount
            FROM (
                SELECT u.id AS group_user_id, ap.`productId`, MAX(ap.id) AS max_app_id
                FROM {m}.`user` u
                INNER JOIN {m}.application ap
                    ON ap.`userId` = u.id AND ap.`productId` IS NOT NULL AND ap.`productId` <> 0
                WHERE u.id > %s AND u.id <= %s
                GROUP BY u.id, ap.`productId`
            ) pick
            INNER JOIN {m}.application a ON a.id = pick.max_app_id
        """
        t0 = time.perf_counter()
        with src.cursor() as cur:
            cur.execute(sql_prod, (lo, hi))
            rows_prod = cur.fetchall()
        el = time.perf_counter() - t0
        log_step(prefix, "user_product SELECT", len(rows_prod), el)
        step_timings.append(("prod_sel", len(rows_prod), el))

        t0 = time.perf_counter()
        if rows_prod:
            with tgt.cursor() as cur:
                cur.executemany(
                    """INSERT INTO user_product (
                        group_user_id, product_id, schemes, is_open,
                        credit_amount, unpaid_amount, locked_amount, available_amount
                    ) VALUES (
                        %(group_user_id)s, %(product_id)s, %(schemes)s, %(is_open)s,
                        %(credit_amount)s, %(unpaid_amount)s, %(locked_amount)s, %(available_amount)s
                    )""",
                    rows_prod,
                )
        el = time.perf_counter() - t0
        log_step(prefix, "user_product INSERT", len(rows_prod), el)
        step_timings.append(("prod_ins", len(rows_prod), el))

        t0 = time.perf_counter()
        tgt.commit()
        commit_el = time.perf_counter() - t0
        log_step(prefix, "commit", 0, commit_el)

        batch_elapsed = time.perf_counter() - batch_t0
        log_batch_summary(prefix, batch_elapsed, step_timings)
        _get_worker_stats(cfg, worker_id).add_batch(batch_elapsed, step_timings)
    except Exception:
        tgt.rollback()
        raise
    finally:
        src.close()
        tgt.close()


def _worker_range(cfg: Dict[str, Any], lo_start: int, lo_end: int, worker_id: int) -> None:
    batch = cfg["user_batch"]
    progress = cfg["progress_file"]
    lo = lo_start
    prog = load_progress(progress)
    if prog.get("user_lo") and lo_start == int(cfg["lo"] or 0):
        saved = int(prog["user_lo"])
        if saved > lo:
            lo = saved
            mig_log(f"[W{worker_id}] resume from user_lo={lo}")
    mig_log(f"[W{worker_id}] START range=({lo},{lo_end}] batch_size={batch}")
    while lo < lo_end:
        hi = min(lo + batch, lo_end)
        migrate_user_batch(cfg, lo, hi, worker_id)
        lo = hi
        save_progress(progress, "user_lo", str(lo))
    _get_worker_stats(cfg, worker_id).finish()
    mig_log(f"[W{worker_id}] DONE range end={lo_end}")


def migrate_user_all(cfg: Dict[str, Any]) -> None:
    check_materialized(cfg)
    max_id = cfg["max_user_id"]
    lo_env = cfg["lo"]
    hi_env = cfg["hi"]
    lo_start = int(lo_env) if lo_env else 0
    lo_end = int(hi_env) if hi_env else max_id
    workers = max(1, cfg["workers"])

    if workers == 1:
        _worker_range(cfg, lo_start, lo_end, 0)
        return

    span = (lo_end - lo_start + workers - 1) // workers
    ranges = []
    for i in range(workers):
        a = lo_start + i * span
        b = min(lo_start + (i + 1) * span, lo_end)
        if a < b:
            ranges.append((a, b, i))

    mig_log(f"== 启动 {len(ranges)} 个 worker, id 段 {ranges} ==")
    with ThreadPoolExecutor(max_workers=len(ranges)) as pool:
        futs = [pool.submit(_worker_range, cfg, a, b, wid) for a, b, wid in ranges]
        for f in as_completed(futs):
            f.result()


def migrate_app_batch(cfg: Dict[str, Any], lo: int, hi: int) -> None:
    m, c = "ng_loan_market", "ng_loan_core"
    prefix = f"[app batch ({lo},{hi}]"
    batch_t0 = time.perf_counter()
    step_timings: List[Tuple[str, int, float]] = []

    t_conn = time.perf_counter()
    src = connect_source(cfg)
    tgt = connect_target(cfg)
    conn_elapsed = time.perf_counter() - t_conn
    mig_log(f"{prefix} connect src+tgt {conn_elapsed:.2f}s")

    try:
        _session_opts(tgt)
        sql_app = f"""
            SELECT
                a.applicationNo AS application_no,
                CASE WHEN a.mobile LIKE '+234%%' THEN a.mobile
                     WHEN a.mobile LIKE '234%%' THEN CONCAT('+', a.mobile)
                     WHEN a.mobile LIKE '0%%' THEN CONCAT('+234', SUBSTRING(a.mobile, 2))
                     ELSE CONCAT('+234', a.mobile) END AS mobile,
                'ng01' AS bid, a.`appId` AS app_id, '1.0.0' AS app_version,
                a.`userId` AS user_id, a.`userId` AS group_user_id,
                a.applicationNo AS sn, 0 AS is_test,
                CASE WHEN a.`repeatLoan` = 0 THEN 1 ELSE 0 END AS is_first_apply,
                0 AS is_auto_apply,
                IFNULL((SELECT ud.bvn FROM {m}.user_data ud
                    WHERE ud.userId = a.userId ORDER BY ud.id DESC LIMIT 1), '') AS id_number,
                IFNULL(NULLIF(a.gaid, ''), NULL) AS gaid_idfa,
                IFNULL(d.deviceUUID, '') AS device_uuid, NULL AS session_id,
                IFNULL(a.bankCode, ''), '' AS bank_account_name, IFNULL(a.bankAccount, ''),
                CAST(a.`productId` AS CHAR) AS product_id, 'PROD-002-D7' AS product_scheme_id, '1' AS product_calculator_version,
                JSON_OBJECT('penalty_rate', 0.05, 'upfront_rate', 0.35, 'interest_rate', 0, 'post_paid_rate', 0.05) AS product_scheme_param,
                a.term, 1 AS periods, 1 AS repayment_method,
                JSON_OBJECT('roll_sequence', 0, 'period', 1, 'principal', a.shouldLoanAmount,
                    'disbursed_amount', a.disburseAmount, 'interest', 0,
                    'admin_fee', GREATEST(a.amount - a.shouldLoanAmount, 0),
                    'service_fee', 0, 'tax_fee', 0, 'reduction_amount', 0,
                    'total_amount', a.repayment, 'term', a.term,
                    'start_date', DATE(FROM_UNIXTIME(a.applyDate)),
                    'due_date', DATE(FROM_UNIXTIME(a.dueDate)), 'roll_allowed', 0) AS repayment_plan,
                a.amount AS credit_limit, a.amount AS loan_amount, a.shouldLoanAmount AS principal,
                a.repayment AS total_amount, a.disburseAmount AS disbursed_amount,
                a.applyDate * 1000 AS created_time,
                IFNULL(ca.apply_time, 0) * 1000 AS submited_time,
                IFNULL(ca.audit_time, 0) * 1000 AS reviewed_time,
                a.disburseTime * 1000 AS disbursed_time,
                IFNULL((SELECT MAX(rr.repay_time) FROM {c}.repay_record rr WHERE rr.sn = ca.sn), 0) * 1000 AS last_paid_time,
                a.paidTime * 1000 AS paid_off_time,
                (a.applyDate + 7 * 86400) * 1000 AS lock_expire_time,
                DATE(FROM_UNIXTIME(a.dueDate)) AS due_date,
                IFNULL(DATE(FROM_UNIXTIME(a.dueDate)), '1970-01-01') AS due_date_final,
                CASE a.`status`
                    WHEN 0 THEN 1 WHEN 1 THEN 1 WHEN 2 THEN 1 WHEN 4 THEN 1 WHEN 5 THEN 3
                    WHEN 3 THEN 5 WHEN 6 THEN 5 WHEN 8 THEN 7 WHEN 7 THEN 11 WHEN 9 THEN 13
                    WHEN 12 THEN 15 WHEN 13 THEN 20 WHEN 14 THEN 20
                    WHEN 15 THEN 23 WHEN 17 THEN 27 WHEN 18 THEN 27 WHEN 19 THEN 27
                    ELSE a.`status` END AS status
            FROM {m}.application a
            LEFT JOIN {m}.device d ON d.id = a.`deviceId`
            LEFT JOIN {c}.application ca ON ca.ext_sn = a.applicationNo
            WHERE a.applicationNo IS NOT NULL AND a.applicationNo <> ''
              AND a.id > %s AND a.id <= %s
        """
        t0 = time.perf_counter()
        with src.cursor() as cur:
            cur.execute(sql_app, (lo, hi))
            rows = cur.fetchall()
        el = time.perf_counter() - t0
        log_step(prefix, "application SELECT", len(rows), el)
        step_timings.append(("app_sel", len(rows), el))

        t0 = time.perf_counter()
        if rows:
            cols = list(rows[0].keys())
            ph = ", ".join(f"%({c})s" for c in cols)
            coln = ", ".join(f"`{c}`" for c in cols)
            with tgt.cursor() as cur:
                cur.executemany(f"INSERT INTO application ({coln}) VALUES ({ph})", rows)
        el = time.perf_counter() - t0
        log_step(prefix, "application INSERT", len(rows), el)
        step_timings.append(("app_ins", len(rows), el))

        sql_loan = f"""
            SELECT CONCAT('NG-', rp.plan_sn) AS loan_no, ma.applicationNo AS application_no,
                1 AS period, 0 AS roll_sequence,
                IFNULL(CAST(FROM_UNIXTIME(rp.start_date) AS DATE), '1970-01-01') AS start_date,
                IFNULL(CAST(FROM_UNIXTIME(rp.due_date) AS DATE), '1970-01-01') AS due_date,
                IFNULL(CAST(FROM_UNIXTIME(rp.due_date) AS DATE), '1970-01-01') AS due_date_final,
                CAST(rp.prin_amt AS UNSIGNED) AS principal, CAST(rp.interest AS UNSIGNED) AS interest,
                CAST(rp.orig_fee AS UNSIGNED) AS admin_fee, 0 AS service_fee, 0 AS tax_fee,
                CAST(rp.penalty AS UNSIGNED) AS penalty_amount, 0 AS reduction_amount,
                CAST(rp.amt AS UNSIGNED) AS total_amount,
                CASE WHEN rp.`status` IN (2, 4) THEN CAST(rp.repaid_amt AS UNSIGNED) ELSE 0 END AS paid_amount,
                CASE WHEN rp.repay_last_time > 0 THEN CAST(rp.repay_last_time AS UNSIGNED) ELSE NULL END AS paid_time,
                CASE WHEN rp.settle_time > 0 THEN CAST(FROM_UNIXTIME(rp.settle_time) AS DATE) ELSE NULL END AS paid_off_date,
                CAST(UNIX_TIMESTAMP(rp.created_at) AS UNSIGNED) * 1000 AS created_time,
                CASE WHEN rp.`status` = 1 AND rp.repaid_amt = 0 THEN 20
                     WHEN rp.`status` = 1 AND rp.repaid_amt <> 0 THEN 24
                     WHEN rp.`status` = 3 THEN 23 WHEN rp.`status` = 4 THEN 25
                     WHEN rp.`status` = 2 THEN 27 ELSE rp.`status` END AS status
            FROM {m}.application ma
            INNER JOIN {c}.application ca ON ca.ext_sn = ma.applicationNo
            INNER JOIN {c}.repay_plan rp ON rp.sn = ca.sn
               AND rp.plan_sn = (SELECT MAX(rp2.plan_sn) FROM {c}.repay_plan rp2 WHERE rp2.sn = ca.sn)
            WHERE ma.applicationNo IS NOT NULL AND ma.applicationNo <> ''
              AND ma.id > %s AND ma.id <= %s
        """
        t0 = time.perf_counter()
        with src.cursor() as cur:
            cur.execute(sql_loan, (lo, hi))
            rows_loan = cur.fetchall()
        el = time.perf_counter() - t0
        log_step(prefix, "loan SELECT", len(rows_loan), el)
        step_timings.append(("loan_sel", len(rows_loan), el))

        t0 = time.perf_counter()
        if rows_loan:
            cols = list(rows_loan[0].keys())
            ph = ", ".join(f"%({c})s" for c in cols)
            coln = ", ".join(f"`{c}`" for c in cols)
            with tgt.cursor() as cur:
                cur.executemany(f"INSERT INTO loan ({coln}) VALUES ({ph})", rows_loan)
        el = time.perf_counter() - t0
        log_step(prefix, "loan INSERT", len(rows_loan), el)
        step_timings.append(("loan_ins", len(rows_loan), el))

        t0 = time.perf_counter()
        tgt.commit()
        commit_el = time.perf_counter() - t0
        log_step(prefix, "commit", 0, commit_el)

        batch_elapsed = time.perf_counter() - batch_t0
        log_batch_summary(prefix, batch_elapsed, step_timings)
        global _app_stats
        if _app_stats:
            _app_stats.add_batch(batch_elapsed, step_timings)
    except Exception:
        tgt.rollback()
        raise
    finally:
        src.close()
        tgt.close()


def migrate_application_all(cfg: Dict[str, Any]) -> None:
    src = connect_source(cfg)
    try:
        with src.cursor() as cur:
            if cfg["max_app_id"]:
                max_id = int(cfg["max_app_id"])
            else:
                cur.execute("SELECT MAX(id) AS m FROM ng_loan_market.application")
                max_id = int(cur.fetchone()["m"] or 0)
    finally:
        src.close()

    batch = cfg["app_batch"]
    progress = cfg["progress_file"]
    prog = load_progress(progress)
    lo = int(prog.get("app_lo", 0))
    global _app_stats
    _app_stats = CumulativeStats("application", "[app]", cfg["log_every"])
    mig_log(f"== application 从 id={lo} 到 {max_id}, batch={batch} ==")
    while lo < max_id:
        hi = min(lo + batch, max_id)
        migrate_app_batch(cfg, lo, hi)
        lo = hi
        save_progress(progress, "app_lo", str(lo))
    _app_stats.finish()
    mig_log(f"== application DONE end={max_id} ==")


def verify_counts(cfg: Dict[str, Any]) -> None:
    tgt = connect_target(cfg)
    try:
        tables = ["user", "user_info", "user_bankcard", "user_product", "application", "loan"]
        with tgt.cursor() as cur:
            for t in tables:
                cur.execute(f"SELECT COUNT(*) AS c FROM `{t}`")
                print(f"  {t}: {cur.fetchone()['c']}")
    finally:
        tgt.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="尼日跨库迁移")
    parser.add_argument(
        "command",
        choices=["step0", "user", "application", "verify", "drop_staging"],
    )
    args = parser.parse_args()
    cfg = load_env()
    init_log(cfg)
    mig_log(f"== ng_migration {args.command} START "
            f"source={cfg['source_host']} target={cfg['target_host']}/{cfg['target_db']} ==")

    if args.command == "step0":
        step0_materialize(cfg)
    elif args.command == "user":
        migrate_user_all(cfg)
    elif args.command == "application":
        migrate_application_all(cfg)
    elif args.command == "verify":
        verify_counts(cfg)
    elif args.command == "drop_staging":
        drop_staging_tables(cfg)

    mig_log(f"== ng_migration {args.command} END ==")


if __name__ == "__main__":
    main()
