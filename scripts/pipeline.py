#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GeoLite2 地理数据流水线
=======================

用途
----
1. 访问 NetBird 的 geolocation-dbs 下载端点，从响应头 Content-Disposition 中读出
   远端数据集的真实文件名，从而得到数据版本日期（例如 GeoLite2-City-CSV_20261013.zip -> 20261013）。
2. 下载 CSV 包（GeoLite2-City-CSV_YYYYMMDD.zip）与 MMDB 包（GeoLite2-City_YYYYMMDD.tar.gz）。
3. 从 CSV 包提取 GeoLite2-City-Locations-en.csv，按 main.go 定义的表结构生成 SQLite 库。
4. 从 MMDB 包提取 GeoLite2-City.mmdb。
5. 按日期命名产出到 dist/：
       dist/GeoLite2-City_YYYYMMDD.mmdb
       dist/geonames_YYYYMMDD.db
       dist/manifest.json

用法
----
  py -3 scripts/pipeline.py                # 正常跑：远端日期与本地产物一致时快速跳过
  py -3 scripts/pipeline.py --force        # 强制重新下载并重建
  py -3 scripts/pipeline.py --keep-cache   # 保留 build/cache 下的原始压缩包
  py -3 scripts/pipeline.py --push         # 额外把产物同步进仓库并提交推送（默认关闭，需显式开启）

说明
----
- 数据库表结构与 main.go 中 GORM AutoMigrate 的结果保持一致：表名 geonames，
  geoname_id 为 integer，其余字段为 text，无额外索引。
- 全程不写入仓库工作区以外的位置；中间文件位于 build/，最终产物位于 dist/。
"""

import argparse
import csv
import hashlib
import io
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from datetime import datetime

REPO_DIR = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
BUILD_DIR = os.path.join(REPO_DIR, "build")
CACHE_DIR = os.path.join(BUILD_DIR, "cache")
WORK_DIR = os.path.join(BUILD_DIR, "work")
LOG_DIR = os.path.join(BUILD_DIR, "logs")
DIST_DIR = os.path.join(REPO_DIR, "dist")

CSV_URL = "https://pkgs.netbird.io/geolocation-dbs/GeoLite2-City-CSV/download?suffix=zip"
MMDB_URL = "https://pkgs.netbird.io/geolocation-dbs/GeoLite2-City/download?suffix=tar.gz"

CSV_MEMBER = "GeoLite2-City-Locations-en.csv"
DATE_RE = re.compile(r"_(\d{8})")
UA = "geonames-pipeline/1.0 (+https://github.com/timi137137/geonames)"

COLUMNS = [
    ("geoname_id", "integer"),
    ("locale_code", "text"),
    ("continent_code", "text"),
    ("continent_name", "text"),
    ("country_iso_code", "text"),
    ("country_name", "text"),
    ("subdivision_1_iso_code", "text"),
    ("subdivision_1_name", "text"),
    ("subdivision_2_iso_code", "text"),
    ("subdivision_2_name", "text"),
    ("city_name", "text"),
    ("metro_code", "text"),
    ("time_zone", "text"),
    ("is_in_european_union", "text"),
]

_log_fh = None


def log(msg):
    line = f"[{datetime.now().strftime('%H:%M:%S')}] {msg}"
    print(line, flush=True)
    if _log_fh:
        _log_fh.write(line + "\n")
        _log_fh.flush()


def ensure_dirs():
    for d in (BUILD_DIR, CACHE_DIR, WORK_DIR, LOG_DIR, DIST_DIR):
        os.makedirs(d, exist_ok=True)


def _open(url, method="GET", retries=3, extra_headers=None):
    """带重试的请求；网络抖动（SSL EOF/超时）时退避重试。"""
    headers = {"User-Agent": UA}
    if extra_headers:
        headers.update(extra_headers)
    last = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, method=method, headers=headers)
            return urllib.request.urlopen(req, timeout=120)
        except Exception as e:  # noqa: BLE001
            last = e
            if attempt == retries:
                break
            wait = 2 * attempt
            log(f"  请求失败({type(e).__name__}: {e})，{wait}s 后重试 {attempt}/{retries - 1}")
            time.sleep(wait)
    raise RuntimeError(f"请求失败（已重试 {retries} 次）: {url} -> {type(last).__name__}: {last}")


def remote_info(url):
    """返回 (filename, content_length)。filename 优先取 Content-Disposition；HEAD 不可用时降级为 Range GET。"""
    try:
        with _open(url, method="HEAD") as resp:
            cd = resp.headers.get("Content-Disposition", "")
            length = int(resp.headers.get("Content-Length") or 0)
    except RuntimeError:
        log("  HEAD 不可用，降级为 Range GET 探测")
        with _open(url, extra_headers={"Range": "bytes=0-0"}) as resp:
            cd = resp.headers.get("Content-Disposition", "")
            cr = resp.headers.get("Content-Range", "")
            m = re.search(r"/(\d+)$", cr)
            length = int(m.group(1)) if m else int(resp.headers.get("Content-Length") or 0)
    m = re.search(r'filename="?([^";]+)"?', cd)
    if not m:
        raise RuntimeError(f"响应头缺少 filename，无法判定数据版本: {url} -> {cd!r}")
    return m.group(1).strip(), length


def date_of(filename, label):
    m = DATE_RE.search(filename)
    if not m:
        raise RuntimeError(f"{label} 文件名中未找到 8 位日期: {filename}")
    return m.group(1)


def download(url, dest, expected_len, label):
    if os.path.exists(dest) and expected_len and os.path.getsize(dest) == expected_len:
        log(f"{label} 命中缓存: {os.path.basename(dest)} ({expected_len/1048576:.1f} MB)")
        return dest
    tmp = dest + ".part"
    for p in (dest, tmp):
        if os.path.exists(p):
            os.remove(p)
    log(f"{label} 开始下载: {url}")
    start = time.time()
    done = 0
    next_mark = 10
    with _open(url) as resp, open(tmp, "wb") as f:
        total = int(resp.headers.get("Content-Length") or expected_len or 0)
        while True:
            chunk = resp.read(1024 * 512)
            if not chunk:
                break
            f.write(chunk)
            done += len(chunk)
            pct = (done * 100 // total) if total else 0
            if pct >= next_mark:
                log(f"  {label} {pct}% ({done/1048576:.1f}/{total/1048576:.1f} MB)")
                next_mark += 10
    if expected_len and done != expected_len:
        raise RuntimeError(f"{label} 下载不完整: {done} != {expected_len}")
    os.replace(tmp, dest)
    log(f"{label} 下载完成: {os.path.basename(dest)} {done/1048576:.1f} MB, 耗时 {time.time()-start:.0f}s")
    return dest


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def extract_locations_csv(zip_path, out_dir):
    with zipfile.ZipFile(zip_path) as zf:
        bad = zf.testzip()
        if bad:
            raise RuntimeError(f"zip 校验失败，损坏成员: {bad}")
        target = None
        for name in zf.namelist():
            base = os.path.basename(name)
            if base == CSV_MEMBER:
                target = name
                break
        if not target:
            for name in zf.namelist():
                base = os.path.basename(name)
                if base.startswith("GeoLite2-City-Locations-") and base.endswith(".csv"):
                    target = name
                    break
        if not target:
            raise RuntimeError("压缩包中未找到 GeoLite2-City-Locations-en.csv")
        out_path = os.path.join(out_dir, CSV_MEMBER)
        with zf.open(target) as src, open(out_path, "wb") as dst:
            shutil.copyfileobj(src, dst, 1024 * 1024)
    log(f"已提取 {CSV_MEMBER} ({os.path.getsize(out_path)/1048576:.1f} MB)")
    return out_path


def extract_mmdb(tar_path, out_dir):
    with tarfile.open(tar_path, "r:gz") as tf:
        member = None
        for m in tf.getmembers():
            if m.isfile() and m.name.lower().endswith(".mmdb"):
                member = m
                break
        if not member:
            raise RuntimeError("tar.gz 中未找到 .mmdb 文件")
        f = tf.extractfile(member)
        out_path = os.path.join(out_dir, os.path.basename(member.name))
        with f, open(out_path, "wb") as dst:
            shutil.copyfileobj(f, dst, 1024 * 1024)
    log(f"已提取 {os.path.basename(out_path)} ({os.path.getsize(out_path)/1048576:.1f} MB)")
    return out_path


def build_sqlite(csv_path, db_path):
    if os.path.exists(db_path):
        os.remove(db_path)
    cols = ", ".join(f"{name} {typ}" for name, typ in COLUMNS)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA journal_mode=OFF")
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute(f"CREATE TABLE `geonames` ({cols})")
        insert_sql = "INSERT INTO `geonames` ({}) VALUES ({})".format(
            ", ".join(f"`{n}`" for n, _ in COLUMNS),
            ", ".join("?" * len(COLUMNS)),
        )
        rows = []
        with open(csv_path, "r", encoding="utf-8", newline="") as f:
            reader = csv.reader(f)
            header = next(reader, None)
            if header is None:
                raise RuntimeError("CSV 为空")
            for i, rec in enumerate(reader, start=2):
                if len(rec) < len(COLUMNS):
                    raise RuntimeError(f"CSV 第 {i} 行列数不足: {len(rec)}")
                rec = rec[: len(COLUMNS)]
                rec[0] = int(rec[0]) if rec[0].strip() else None
                rows.append(tuple(rec))
                if len(rows) >= 5000:
                    conn.executemany(insert_sql, rows)
                    rows.clear()
        if rows:
            conn.executemany(insert_sql, rows)
        conn.commit()
        count = conn.execute("SELECT COUNT(*) FROM geonames").fetchone()[0]
    finally:
        conn.close()
    log(f"已生成 {os.path.basename(db_path)}：{count} 行")
    return count


def check_mmdb(path):
    """MMDB 的元数据标记 \xab\xcd\xefMaxMind.com 位于文件末尾，检查尾部 256KB。"""
    size = os.path.getsize(path)
    if size < 1024:
        raise RuntimeError(f"{os.path.basename(path)} 体积异常: {size} 字节")
    with open(path, "rb") as f:
        tail = 262144 if size > 262144 else size
        f.seek(-tail, os.SEEK_END)
        buf = f.read(tail)
    if b"\xab\xcd\xefMaxMind.com" not in buf:
        raise RuntimeError(f"{os.path.basename(path)} 不是合法 MMDB 文件（缺少 MaxMind 元数据标记）")
    return True


def copy_file(src, dst):
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    shutil.copy2(src, dst)
    return dst


def git_push(repo_dir, files, csv_src, mmdb_src):
    """把产物同步进仓库并推送。默认不执行，只有显式 --push 时才会走到这里。"""
    log("PUSH 步骤开始：同步产物到仓库工作区")
    copy_file(csv_src, os.path.join(repo_dir, CSV_MEMBER))
    copy_file(mmdb_src, os.path.join(repo_dir, "GeoLite2-City.mmdb"))
    copy_file(os.path.join(DIST_DIR, f"geonames_{VERSION}.db"), os.path.join(repo_dir, "geonames.db"))

    def run(args):
        log("$ git " + " ".join(args))
        r = subprocess.run(["git"] + args, cwd=repo_dir, capture_output=True, text=True)
        if r.stdout.strip():
            log(r.stdout.strip())
        if r.returncode != 0:
            raise RuntimeError(f"git {args[0]} 失败: {r.stderr.strip()}")

    run(["add", "-A"])
    # geonames.db / *.db 原本被 .gitignore 忽略，推送产物时需要强制加入
    run(["add", "-f", "geonames.db", "GeoLite2-City.mmdb", CSV_MEMBER])
    status = subprocess.run(["git", "status", "--porcelain"], cwd=repo_dir, capture_output=True, text=True).stdout.strip()
    if not status:
        log("仓库无变更，跳过提交")
        return
    run(["commit", "-m", f"data: update geolocation db to {VERSION}"])
    run(["push", "origin", "HEAD"])


def main():
    global _log_fh, VERSION
    ap = argparse.ArgumentParser(description="GeoLite2 -> mmdb + sqlite 流水线")
    ap.add_argument("--force", action="store_true", help="忽略本地已有产物，强制重新下载构建")
    ap.add_argument("--keep-cache", action="store_true", help="构建结束后保留 build/cache 中的原始压缩包")
    ap.add_argument("--push", action="store_true", help="构建完成后提交并推送仓库（默认关闭）")
    args = ap.parse_args()

    ensure_dirs()
    global_log = os.path.join(LOG_DIR, f"pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log")
    _log_fh = open(global_log, "w", encoding="utf-8")
    t0 = time.time()
    log("=" * 66)
    log("GeoLite2 流水线启动")
    log(f"仓库目录: {REPO_DIR}")

    try:
        # 1. 探测远端版本（日期来自下载端返回的真实文件名）
        csv_name, csv_len = remote_info(CSV_URL)
        mmdb_name, mmdb_len = remote_info(MMDB_URL)
        csv_date = date_of(csv_name, "CSV 包")
        mmdb_date = date_of(mmdb_name, "MMDB 包")
        VERSION = csv_date
        log(f"远端 CSV : {csv_name} ({csv_len/1048576:.1f} MB) -> 版本 {csv_date}")
        log(f"远端 MMDB: {mmdb_name} ({mmdb_len/1048576:.1f} MB) -> 版本 {mmdb_date}")
        if csv_date != mmdb_date:
            log(f"警告: CSV 与 MMDB 版本日期不一致，产物将分别按各自日期命名")

        mmdb_out = os.path.join(DIST_DIR, f"GeoLite2-City_{mmdb_date}.mmdb")
        db_out = os.path.join(DIST_DIR, f"geonames_{csv_date}.db")
        manifest_path = os.path.join(DIST_DIR, "manifest.json")

        if not args.force and os.path.exists(mmdb_out) and os.path.exists(db_out):
            log(f"dist 中已存在 {os.path.basename(mmdb_out)} 与 {os.path.basename(db_out)}，版本未变化")
            log("流水线无事可做（需要重建请加 --force）")
            log(f"总耗时 {time.time()-t0:.1f}s")
            return 0

        # 2. 下载
        zip_path = download(CSV_URL, os.path.join(CACHE_DIR, csv_name), csv_len, "CSV 包")
        tar_path = download(MMDB_URL, os.path.join(CACHE_DIR, mmdb_name), mmdb_len, "MMDB 包")

        # 3. 解压
        csv_path = extract_locations_csv(zip_path, WORK_DIR)
        mmdb_path = extract_mmdb(tar_path, WORK_DIR)
        check_mmdb(mmdb_path)
        log("MMDB 文件头校验通过")

        # 4. 构建 sqlite（表结构对齐 main.go）
        db_build = os.path.join(WORK_DIR, f"geonames_{csv_date}.db")
        row_count = build_sqlite(csv_path, db_build)

        # 5. 产出到 dist
        os.makedirs(DIST_DIR, exist_ok=True)
        copy_file(db_build, db_out)
        copy_file(mmdb_path, mmdb_out)
        manifest = {
            "built_at": datetime.now().isoformat(timespec="seconds"),
            "version_date": csv_date,
            "csv_source": {"url": CSV_URL, "filename": csv_name, "bytes": csv_len},
            "mmdb_source": {"url": MMDB_URL, "filename": mmdb_name, "bytes": mmdb_len},
            "outputs": {
                os.path.basename(mmdb_out): {
                    "bytes": os.path.getsize(mmdb_out),
                    "sha256": sha256_of(mmdb_out),
                },
                os.path.basename(db_out): {
                    "bytes": os.path.getsize(db_out),
                    "rows": row_count,
                    "sha256": sha256_of(db_out),
                },
            },
        }
        with open(manifest_path, "w", encoding="utf-8") as f:
            json.dump(manifest, f, ensure_ascii=False, indent=2)
        log(f"清单已写入 {manifest_path}")

        if args.push:
            git_push(REPO_DIR, [db_out, mmdb_out], csv_path, mmdb_path)
        else:
            log("未指定 --push，跳过推送（仓库保持不变）")

        if not args.keep_cache:
            for p in (zip_path, tar_path):
                if os.path.exists(p):
                    os.remove(p)
            log("已清理 build/cache 中的原始压缩包")

        log("=" * 66)
        log("产物:")
        log(f"  {mmdb_out}")
        log(f"  {db_out}")
        log(f"总耗时 {time.time()-t0:.1f}s")
        return 0
    except Exception as e:
        log(f"失败: {type(e).__name__}: {e}")
        return 1
    finally:
        if _log_fh:
            _log_fh.close()


if __name__ == "__main__":
    sys.exit(main())
