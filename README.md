# ⚡ tfex-intraday-collector

ระบบเก็บข้อมูลตลาด **TFEX SET50 Futures / Options และ SET50 Spot** ระหว่างวันแบบ **Hybrid Realtime CDC + REST** จาก Settrade Open API ลงฐานข้อมูล **Turso (libSQL)** พร้อมระบบตรวจสอบความต่อเนื่อง, ล้างข้อมูลเก่า, และแจ้งเตือนสถานะทาง Telegram

---

## 📁 โครงสร้างโปรเจกต์ (Project Structure)

```text
tfex-intraday-collector/
├── .github/workflows/
│   ├── collect_tfex.yml      # Workflow รัน session / once / notify (workflow_dispatch)
│   └── tests.yml             # CI: Python 3.11, python -m pytest -q (101 tests)
├── .env.example              # ตัวอย่างการตั้งค่า Environment Variables
├── requirements.txt          # requests, pytz, settrade_v2, paho-mqtt, tfex-common (SHA pin)
├── requirements-dev.txt      # + pytest==9.2.0
├── collector.py              # Hybrid CDC + REST session worker & CLI
├── test_cdc_collector.py     # Unit tests หลัก (96 tests)
└── test_lifecycle_wiring.py  # Unit tests การแจ้งเตือน lifecycle (5 tests)
```

> **Dependencies (`requirements.txt`):** `requests==2.34.2`, `pytz==2026.6`, `settrade_v2==2.2.1`, `paho-mqtt==1.6.1` และ `tfex-common @ git+https://github.com/met37818-stack/tfex-common.git@281d4253e718325d55f560632c3380c39f502446`

---

## 🏗️ สถาปัตยกรรม Hybrid Realtime CDC + REST (`--session`)

1. **Realtime Pool (`paho-mqtt` over WebSocket):** จัดการ `RealtimeDataConnection` สูงสุด `35` topics/connection พร้อมหน่วงเปิดทีละ `250 ms`
2. **`CDCFlushThread`:** รวบรวมการเปลี่ยนราคาและ flush แบบ micro-batch ทุก `3s` (debounce เฉพาะ depth update `15s`); หากล้มเหลวติดกัน `>= 3` รอบจะส่ง Critical Telegram Alert
3. **`CDCWatchdogThread`:** ตรวจความเงียบทุก `15s` — เตือนเมื่อเงียบ `> 15s`, auto-reconnect เมื่อเงียบ `> 30s`, และ re-auth หากค้างซ้ำ `>= 2` รอบ
4. **`OptionsQuoteRefreshThread`:** ดึง REST เสริมค่า `last` / `volume` / `open_interest` ทุก `OPTIONS_QUOTE_REFRESH_INTERVAL_SEC` วินาที (default `90`, min `15`; cap ที่ `5` workers / `30` RPS)
5. **`MinutePoll` Executor:** ดึง REST ราย 1 นาทีสำหรับ SET50 Spot และ Front Futures, ปรับศูนย์ strikes ใหม่เมื่อ Spot ขยับ `>= 100` จุด, และตรวจ rollover หลัง `16:30 ICT` วันหมดอายุ
6. **Baseline & Incremental Snapshots:** บันทึก baseline เต็มที่ `09:45_MORNING_OPEN`, `12:30_MIDDAY_CLOSE`, `13:45_AFTERNOON_OPEN`, `16:55_EVENING_CLOSE` และ heartbeat ทุก 30 นาที (`:15`, `:45`)
7. **Transactional Turso Writes:** เขียนเป็น batch ละ `100` แถว (`BEGIN; ... COMMIT;`) ด้วย `ON CONFLICT(symbol, captured_at_bkk) DO UPDATE` + `COALESCE` + change-filter และ `retry_on_read_timeout=False`
8. **Session Auth & Hygiene:** Proactive re-auth ทุก 2 ชั่วโมง, `call_with_retry()` (3 attempts + re-auth 1 ครั้งเมื่อ 401), และ `_sanitize_bid_ask()` กรองราคา crossed/ไม่เป็นบวก

---

## ⚙️ ช่วงเวลาทำการ (`SESSION_CONFIG`) และ Environment Variables

### ช่วงเวลา Session (เวลาไทย `ICT`)

| Session | Wakeup | Pre-warm | เปิดตลาด | Holiday Verify | ปิดตลาด | Cutoff (grace) | End |
|---|---|---|---|---|---|---|---|
| `MORNING` | `09:00` | `09:44:30` | `09:45` | `09:55` | `12:30` | `12:30:05` | `12:30:10` |
| `AFTERNOON` | `13:00` | `13:44:30` | `13:45` | `13:55` | `16:55` | `16:55:05` | `16:55:10` |

### Environment Variables (10 ตัว — ตรงกับ `.env.example`)

| ตัวแปร | บังคับ | ค่าเริ่มต้น | หมายเหตุ |
|---|---|---|---|
| `SETTRADE_APP_ID` | `--session` / `--once` | — | App ID จาก Settrade Open API |
| `SETTRADE_APP_SECRET` | `--session` / `--once` | — | App Secret |
| `SETTRADE_BROKER_ID` | `--session` / `--once` | — | รหัสโบรกเกอร์ |
| `SETTRADE_APP_CODE` | ไม่ | `ALGO` | App Code |
| `SETTRADE_IS_SANDBOX` | ไม่ | `false` | `true` / `1` / `yes` |
| `TURSO_DATABASE_URL` | ทุกโหมด | — | `libsql://...` หรือ `https://...` |
| `TURSO_AUTH_TOKEN` | ทุกโหมด | — | Read/Write JWT token |
| `TELEGRAM_BOT_TOKEN` | `--notify` / Alerts | — | Bot token |
| `TELEGRAM_CHAT_ID` | `--notify` / Alerts | — | Chat ID ปลายทาง |
| `OPTIONS_QUOTE_REFRESH_INTERVAL_SEC` | ไม่ | `90` | ช่วงเวลา REST refresh options (min clamp `15s`; ยังไม่ถูกส่งใน `collect_tfex.yml` จึงใช้ `90s` บน Actions) |

---

## 🗄️ Database Schema (5 ตาราง + 5 Indexes)

| ตาราง | Primary Key / Unique | รายละเอียด |
|---|---|---|
| `spot_snapshots` | `id INTEGER PRIMARY KEY`, `UNIQUE(symbol, captured_at_bkk)` | `captured_at_bkk NOT NULL`, `symbol NOT NULL`, `last`, `volume`, `value` |
| `futures_snapshots` | `id INTEGER PRIMARY KEY`, `UNIQUE(symbol, captured_at_bkk)` | `captured_at_bkk NOT NULL`, `symbol NOT NULL`, `bid`, `ask`, `bid_vol`, `ask_vol`, `last`, `volume`, `open_interest` |
| `options_snapshots` | `id INTEGER PRIMARY KEY`, `UNIQUE(symbol, captured_at_bkk)` | `captured_at_bkk NOT NULL`, `symbol NOT NULL`, `series`, `strike`, `option_type`, `bid`, `ask`, `bid_vol`, `ask_vol`, `last`, `volume`, `open_interest` |
| `intraday_telegram_log` | `PRIMARY KEY (trade_date, checkpoint)` | บันทึก checkpoint ที่ส่งแล้วกันส่งซ้ำ |
| `intraday_tick_errors` | `id INTEGER PRIMARY KEY` | `trade_date`, `captured_at_bkk`, `session_name`, `error_type`, `error_message` (redacted, สูงสุด 300 chars) |

> **หมายเหตุ:** `id` ใช้ `INTEGER PRIMARY KEY` (**ไม่ใช้ `AUTOINCREMENT`**)

**Indexes (`DDL_INDEXES` — 5 ตัว):**
- `idx_spot_snapshots_captured`
- `idx_futures_snapshots_captured`
- `idx_options_snapshots_captured`
- `idx_options_snapshots_series_captured`
- `idx_intraday_tick_errors_trade_date`

**Migration & Retention:**
- `ensure_unique_snapshot_indexes()`: ตรวจ unique index `(symbol, captured_at_bkk)`, ลบ legacy `idx_*_sym_captured` / duplicate `uidx_*`, ทำ bounded dedup (chunk `5,000`, max `20` chunks/ตาราง, budget `45s`) ก่อนสร้าง `uidx_*_sym_captured`
- `prune_old_intraday_snapshots()`: รันตอนเริ่ม session — เก็บ `options_snapshots` **14 วัน**, `futures_snapshots` & `spot_snapshots` **90 วัน** (`batch_size=5000`, `max_batches_per_table=5`, สอดคล้องกับ `tfex-eod-collector`)

---

## 🚀 คู่มือ CLI & ตัวอย่างคำสั่ง

**ลำดับความสำคัญของโหมด (หากส่งหลาย flag พร้อมกัน):** `--clean` > `--notify` > `--once` > `--session` (default)

| Flag | ค่าเริ่มต้น | รายละเอียด |
|---|---|---|
| `--session` | default | รัน Hybrid CDC + REST session worker จนปิดรอบ |
| `--once` | `False` | เก็บ REST + 2s realtime snapshot 1 รอบแล้วจบ |
| `--notify` | `False` | ส่งรายงานสถานะ Telegram ทันที (ถ้าวันนี้ยังไม่มีข้อมูลจะ fallback วันล่าสุดใน Turso; **ไม่เขียน `intraday_telegram_log`**) |
| `--clean` | `False` | ลบข้อมูล **ทุกแถว** จาก **5 ตาราง** (`options_snapshots`, `futures_snapshots`, `spot_snapshots`, `intraday_tick_errors`, `intraday_telegram_log`) — ต้องส่งคู่กับ `--confirm-clean` เท่านั้น |
| `--confirm-clean` | `False` | ยืนยันการล้างข้อมูลคู่กับ `--clean` (`clean_mode_guard`) |
| `--force` | `False` | ข้าม weekend / holiday / trading-hour / concurrency guard (ถ้าอยู่นอกเวลาจะรัน ad-hoc `10` นาที; ถ้าอยู่ในเวลาวันทำการจะยังหยุดตาม cutoff ปกติ) |
| `--workers INT` | `8` | จำนวน REST worker (ต้อง `>= 1`; ใน `--session` refresh ถูก cap ที่ `5`) |
| `--max-rps FLOAT` | `45.0` | อัตราคำขอ REST/วินาที (ต้อง finite `> 0`; ใน `--session` refresh ถูก cap ที่ `30.0`) |

### ตัวอย่างคำสั่ง

```bash
# 1. รันเก็บข้อมูลตลอด session (ค่าเริ่มต้น)
python collector.py --session

# 2. ทดสอบเก็บข้อมูล 1 รอบพร้อมจำกัด RPS
python collector.py --once --workers 4 --max-rps 20

# 3. ทดสอบนอกเวลาทำการ (รัน ad-hoc 10 นาที)
python collector.py --session --force

# 4. ส่งรายงานสถานะ Telegram แบบ manual
python collector.py --notify

# 5. ล้างข้อมูลทั้ง 5 ตาราง (อันตราย — ต้องยืนยันด้วย --confirm-clean)
python collector.py --clean --confirm-clean
```

### ตาราง Exit Codes

| Code | ความหมาย |
|---|---|
| `0` | จบงานปกติ หรือหยุดอย่างปลอดภัยจาก guard (เสาร์-อาทิตย์, `SET_HOLIDAYS`, นอกเวลาทำการ, หรือมี worker อื่นทำงานอยู่) |
| `1` | ขาด env var ที่จำเป็น, Settrade auth ล้มเหลว, `--notify` ส่งไม่สำเร็จ, หรือ unhandled exception |
| `2` | `--workers < 1`, `--max-rps` ไม่ถูกต้อง, `--clean` โดยไม่ใส่ `--confirm-clean`, หรือ argparse error |
| `3` | **Market Inactive:** ผ่านไป 10 นาทีหลังเปิดตลาด (`09:55`/`13:55 ICT`) แล้วยังไม่มีแท่ง 1 นาทีของ session ปัจจุบัน (บ่ายต้อง `>= 13:45`) และ cross-check `SET50` ยืนยันตลาดไม่เคลื่อนไหว |

---

## 📢 Guards, Alerts, ความปลอดภัย & CI

- **Concurrency Guard (`is_worker_already_active`):** ตรวจทั้งก่อนเริ่มและหลัง standby — จะ exit `0` หากพบ `>= 2` timestamp ที่ต่างกันใน `futures_snapshots` วันนี้ภายใน `180s` (รองรับ clock skew `-30s`)
- **Holiday Early Exit (`check_holiday_early_exit`):** cross-check `SET50` ก่อน exit `3` (หาก `SET50` error ชั่วคราวจะไม่ด่วน exit `3`)
- **Telegram Checkpoints:** `MORNING_OPEN` (`09:45`), `MIDDAY_CLOSE` (`12:30` หลัง final flush), `AFTERNOON_OPEN` (`13:45`), `EVENING_CLOSE` (`16:55` หลัง final flush); รายงาน `spot_count` เต็มวัน + staleness badge (`<=5m` เขียว, `>5m` เหลือง, ไม่มีข้อมูล ขาว) และประมาณจำนวน `fut_count`/`opt_count` จาก indexed `max_id - min_id + 1`
- **Lifecycle & Critical Alerts:** รอบที่จบปกติจะ **เงียบ** (ไม่ส่ง start/finish spam); เมื่อ exit != `0` หรือ crash จะส่ง `tfex_common.lifecycle.run_failed()` พร้อม redact secret; Critical alert (cooldown `15` นาที / `900s`) ทำงานเมื่อ CDC flush พลาด `>= 3` รอบติดหรือ watchdog reconnect ล้มเหลว
- **Security Hardening:** `_redact_secrets()` ซ่อน token/JWT/URL/secret ในทุก log และ `intraday_tick_errors`; parameterized SQL; HTML escape บน Telegram; ใน `.github/workflows/collect_tfex.yml` ใช้ SHA-pinned Actions, `persist-credentials: false`, `permissions: contents: read`, `concurrency: collect-tfex-intraday`, `timeout-minutes: 240`, เฉพาะโหมด `session`/`once`/`notify` (ไม่มี `clean`), และ runner-failure Telegram fallback via `curl -K -`

### การรัน Unit Tests (CI `tests.yml` — Python 3.11)

```bash
pip install -r requirements-dev.txt
python -m pytest -q   # 101 tests (test_cdc_collector.py: 96, test_lifecycle_wiring.py: 5)
```
