---
AIGC:
    Label: "1"
    ContentProducer: 001191440300708461136T1XGW3
    ProduceID: 6c2db763b566d4b7f72a3878771d931a_c68eb707eefb11f1a20652540072b1e8
    ReservedCode1: RKryqqFQdz/qwAlyXR/I89dV8hsTheU2I0ISwCQK9mErjGg3urctk0iGotD38n7RbzvOdS51GHJEO9T79PVfzjxtp5g3+uQRORTLC/eg7fHaywZ3RUKdtIC4KoVv7pXyeWqdR+zbCbDqzFa2S9WyeS9j++MjXKHmscUGLQ1HdxfleRKKwtUaFNfLnLQ=
    ContentPropagator: 001191440300708461136T1XGW3
    PropagateID: 6c2db763b566d4b7f72a3878771d931a_c68eb707eefb11f1a20652540072b1e8
    ReservedCode2: RKryqqFQdz/qwAlyXR/I89dV8hsTheU2I0ISwCQK9mErjGg3urctk0iGotD38n7RbzvOdS51GHJEO9T79PVfzjxtp5g3+uQRORTLC/eg7fHaywZ3RUKdtIC4KoVv7pXyeWqdR+zbCbDqzFa2S9WyeS9j++MjXKHmscUGLQ1HdxfleRKKwtUaFNfLnLQ=
---

# GeoLite2 数据流水线说明

本目录在原有 Go 导入工具（`main.go`：CSV → SQLite）基础上，补了一条可在本机运行的
「下载 → 解包 → 建库 → 产出」流水线。

## 1. 数据来源与版本日期

| 产物 | 数据来源 | 日期来源 |
| --- | --- | --- |
| `GeoLite2-City_YYYYMMDD.mmdb` | `https://pkgs.netbird.io/geolocation-dbs/GeoLite2-City/download?suffix=tar.gz` | 响应头 `Content-Disposition` 中的真实文件名，如 `GeoLite2-City_20261013.tar.gz` |
| `geonames_YYYYMMDD.db` | `https://pkgs.netbird.io/geolocation-dbs/GeoLite2-City-CSV/download?suffix=zip` | 响应头 `Content-Disposition` 中的真实文件名，如 `GeoLite2-City-CSV_20261013.zip` |

要点：**日期不是本地猜的，也不是当前日期**，必须先请求下载端点、读回真实文件名才知道。
流水线用 `HEAD` 请求读取该文件名，再决定是否要下载与重建。

## 2. 目录约定

```
geonames/
├── scripts/pipeline.py     # 流水线主脚本
├── run_pipeline.cmd        # 手动入口（双击即可）
├── build/                  # 中间产物：cache（原始压缩包）、work（解包文件）、logs（运行日志）
├── dist/                   # 最终产物：mmdb + db + manifest.json
├── main.go / Makefile      # 原有 Go 工具，保持不变
└── GeoLite2-City-Locations-en.csv  # 仓库内原有数据文件，保持不变
```

## 3. 手动执行

方式一：双击 `run_pipeline.cmd`（带暂停，便于看日志）。

方式二：命令行。

```powershell
cd D:\Data\TempFiles\geonames
py -3 scripts\pipeline.py            # 正常执行；远端版本与 dist 中已有产物一致时直接跳过
py -3 scripts\pipeline.py --force    # 忽略本地产物，强制重新下载并重建
py -3 scripts\pipeline.py --keep-cache   # 保留 build\cache 里的原始压缩包
```

退出码：`0` 成功；`1` 失败（日志在 `build\logs\pipeline_*.log`）。

## 4. GitHub Actions（定时 + 手动）

工作流文件：`.github/workflows/geolite2.yml`

| 触发方式 | 说明 |
| --- | --- |
| 定时 | `schedule: cron "0 3 1 * *"`，即 UTC 03:00 / 北京时间每月 1 号中午 11:00 自动检查上游版本 |
| 手动 | Actions 页面选 `GeoLite2 Pipeline` → `Run workflow`，或 `gh workflow run geolite2.yml` |

手动触发参数：

| 参数 | 默认 | 含义 |
| --- | --- | --- |
| `force` | false | 强制重新下载并重建，忽略与已有产物的版本比对 |
| `commit_artifacts` | true | 把 `geonames.db` 与最新 CSV 提交回仓库 |
| `commit_mmdb` | false | 额外把约 50MB 的 `GeoLite2-City.mmdb` 提交回仓库 |

一次运行做的事：还原 `build/cache` 与 `dist` 缓存 → 跑 `scripts/pipeline.py` → 读出
`dist/manifest.json` 的版本日期 → 把 `GeoLite2-City_YYYYMMDD.mmdb` 与 `geonames_YYYYMMDD.db`
原样上传到 Release（tag `geolite2-YYYYMMDD`）→ 按参数把产物提交回仓库。

产物发布方式（不压缩）：

- 用 `gh release create / upload` 发布，而不是 `actions/upload-artifact`。后者无论什么类型都会先打
  zip，下载到手的还是压缩包；Release 资产按原始字节存储，下载地址直接就是 mmdb / db 文件本身。
- 下载地址：
  `https://github.com/<owner>/<repo>/releases/download/geolite2-YYYYMMDD/GeoLite2-City_YYYYMMDD.mmdb`
  与 `.../geonames_YYYYMMDD.db`，同名资产重复运行时用 `--clobber` 覆盖。
- 只发布 mmdb 与 db 两个文件，`manifest.json` 仅留在 `dist` 与运行摘要里。

说明：

- 缓存命中且上游版本未变时，流水线 1 秒内跳过，`git diff --cached` 为空，不会产生空提交。
- 用 `GITHUB_TOKEN` 推送的提交不会再次触发工作流，不会形成循环。
- 提交回仓库后，`main.go` 会自然使用仓库根目录最新的 `GeoLite2-City-Locations-en.csv`；
  原有 `go.yml` 会在这类提交上再跑一次 Go 构建，属于预期行为。
- mmdb 默认不提交进 git 历史：它约 50MB 且每周变化，纳入版本库会让仓库体积快速膨胀；
  需要原始文件时从 Release 资产下载即可。

## 5. 本地手动执行（可选）

本机调试仍可直接跑脚本，本机不设置任何定时任务：

```powershell
cd D:\Data\TempFiles\geonames
py -3 scripts\pipeline.py            # 正常执行；远端版本与 dist 中已有产物一致时直接跳过
py -3 scripts\pipeline.py --force    # 忽略本地产物，强制重新下载并重建
py -3 scripts\pipeline.py --keep-cache   # 保留 build\cache 里的原始压缩包
```

退出码：`0` 成功；`1` 失败（日志在 `build\logs\pipeline_*.log`）。
`run_pipeline.cmd` 为双击入口。

`pipeline.py --push` 是本机直接推送的备用通道（同步产物到仓库根目录并 commit + push），
CI 里不使用它。

## 6. 数据库结构

与 `main.go` 中 GORM `AutoMigrate` 的结果一致：表 `geonames`，字段
`geoname_id`（integer）+ 其余 13 个字段（text），无额外索引。

```sql
SELECT city_name, country_name FROM geonames WHERE country_iso_code = 'CN';
```

## 7. 校验手段

- 压缩包：`zipfile.testzip()` 校验 ZIP 完整性。
- MMDB：检查文件末尾的 `\xab\xcd\xefMaxMind.com` 元数据标记（MMDB 元数据在文件尾部，不在头部）。
- 可用 `maxminddb` 库读取元数据与 IP 记录做实测：
  `py -3 -m pip install maxminddb`
- SQLite：建库后统计总行数并写入 `dist\manifest.json`。
- `dist\manifest.json` 记录版本日期、两个源文件 URL/大小、产物大小与 sha256、行数。
*（内容由AI生成，仅供参考）*
