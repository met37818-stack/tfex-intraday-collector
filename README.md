# TFEX Intraday Market Data Collector (Persistent Session Worker)

โปรเจกต์ Python สถาปัตยกรรม **Persistent Session Worker** สำหรับดึงข้อมูลตลาดอนุพันธ์ **TFEX** (SET50 Index, S50 Futures และ SET50 Options) ราย 1 นาที จาก **Settrade Open API (v2)** เพื่อรันบน **GitHub Actions** ต่อเนื่องยาวตลอดช่วงการซื้อขายรอบเช้าและรอบบ่าย และบันทึกข้อมูลแบบ Batch ลงใน **Turso Cloud SQLite** ผ่าน HTTP Pipeline API (`/v2/pipeline`)

---

## 📁 โครงสร้างโปรเจกต์ (Project Structure)

```text
.
├── .github/
│   └── workflows/
│       └── collect_tfex.yml   # GitHub Actions Workflow (ปลุกรัน 2 รอบ/วัน + Persistent Session + manual dispatch)
├── .env.example               # ตัวอย่าง Environment Variables สำหรับรันทดสอบในเครื่อง
├── .gitignore                 # ป้องกันการ Commit secret หรือ cache
├── collector.py               # สคริปต์ Persistent Session Worker Loop และ Snapshot Collector
├── requirements.txt           # เฉพาะ settrade_v2, requests, pytz (ไร้ Library หนัก)
└── README.md                  # เอกสารแนะนำการติดตั้งและตั้งค่า
```

---

## ⚙️ คุณสมบัติเด่นทางเทคนิค (Key Architectural Highlights)

1. **Lightweight & High-Speed Build**:
   - `requirements.txt` มีเฉพาะ `settrade_v2`, `requests`, และ `pytz`
   - ปราศจาก `pandas`, `numpy`, `scipy` หรือคอมไพเลอร์ C ของ `libsql-experimental` ทำให้ GitHub Actions ดาวน์โหลดและติดตั้งเสร็จภายในไม่กี่วินาที
2. **High-Throughput 60 req/s Market Data Optimization**:
   - ปรับแต่ง Rate Limit ตามสเปกจริงของ Settrade Open API กลุ่มข้อมูล **Market Data ซึ่งรองรับสูงสุด 60 Requests/วินาที** (ปลดล็อกข้อจำกัด 60 req/min ของ Order API ออกอย่างสิ้นเชิง)
   - ใช้ **HTTP Keep-Alive Connection Pooling** (`requests.Session` + Connection Pool 25 Sockets) ทำให้ดึงข้อมูลสัญลักษณ์ทั้งหมดกว่า 250–300 สัญญาเสร็จสิ้นภายใน **1–2.5 วินาที** (ผ่านเกณฑ์ < 10 วินาทีอย่างขาดลอย)
3. **Comprehensive Quarterly All-Strike Options Scanner**:
   - คัดเลือกเฉพาะ **Quarterly Series (`H`, `M`, `U`, `Z`)** สำหรับ SET50 Options ตามกฎกระดาน TFEX โดยตัดเดือนย่อย (Serial Months) ออกอย่างสิ้นเชิง
   - คำนวณหา **Front Series** และ **Next Series** อิงตามวันทำการรองสุดท้าย (Last Trading Day) ของไตรมาสนั้น เช่น ณ เดือนพฤศจิกายน 2026 จะได้ `Z26` (Front) และ `H27` (Next)
   - สแกนครอบคลุมทุก Strike Price ที่เปิดซื้อขายจริงบนกระดาน TFEX ขั้นละ 10 จุด ตั้งแต่ `750 ถึง 1350` และ `ATM ± 250 จุด` ครบทั้ง Call และ Put
   - สัญญาที่ยังไม่เปิดซื้อขาย (API ตอบกลับ 404 / `SettradeError`) สคริปต์จะข้ามอย่างนุ่มนวล (Graceful Fallback) โดยไม่หยุดการทำงาน
4. **Rollover-Proof Quarterly Futures Discovery**:
   - ค้นหาสัญญา **S50 Futures** เฉพาะรอบไตรมาส 4 สัญญาที่เปิดซื้อขายอยู่บนกระดานจริง (`H`, `M`, `U`, `Z`) โดยไม่ Hardcode ชื่อ Series
   - ตัดเดือนย่อย (Serial Months) ออกทั้งหมด และมีระบบ Rollover อัตโนมัติเมื่อถึงวันทำการรองสุดท้ายของแต่ละไตรมาส
5. **Trading Hours & Dual-Layer Holiday Guards**:
   - **ด่านที่ 1 (Static Calendar Holidays)**: บรรจุวันหยุดทำการประจำปี 2026–2028 ของตลาดหลักทรัพย์แห่งประเทศไทย (SET/TFEX) จาก `tfex_common.calendar` หากตรงกับวันหยุดจะพิมพ์ Log และ `sys.exit(0)` ทันทีโดยไม่แตะ API
   - **ด่านที่ 2 (Ad-hoc / Emergency Holiday Guard)**: เมื่อเวลาปัจจุบันหลัง 09:55 น. / 13:55 น. (เวลาไทย) สคริปต์จะดึงแท่งเทียน 1 นาทีของ Front Series Futures และตรวจสอบเทียบกับ SET50 หากวันที่ของแท่งเทียนล่าสุดไม่ใช่วันนี้จะ `sys.exit(3)` ทันที
   - **การตรวจสอบช่วงเวลาทำการปกติ**: ตรวจสอบเวลาไทย (`Asia/Bangkok`) เฉพาะวันจันทร์–ศุกร์ ช่วงเช้า `09:45 - 12:30` (166 แท่ง) และช่วงบ่าย `13:45 - 16:55` (191 แท่ง) รวมเต็มวัน 357 แท่ง
   - **`--force` Flag**: ข้ามด่านตรวจเวลาและวันหยุดทั้งหมดเพื่อใช้ทดสอบระบบได้ทุกเมื่อ
6. **Stateless HTTP Pipeline API Batch Write**:
   - บันทึกข้อมูลลง **Turso Cloud SQLite** ผ่าน endpoint `/v2/pipeline` ด้วย `requests` ใน HTTP Request เดียว (สร้างตารางอัตโนมัติหากยังไม่มี)
   - ปลอดภัย 100% ไม่มีการเปิดเผย Secret หรือ Token ออกมาใน Log

---

## 🗄️ โครงสร้างฐานข้อมูลบน Turso (Database Schemas)

สคริปต์จะสร้างตาราง 5 ตารางอัตโนมัติ (`CREATE TABLE IF NOT EXISTS`):

### 1. `spot_snapshots` (SET50 Spot Index)
| Column | Type | Description |
| :--- | :--- | :--- |
| `id` | INTEGER PRIMARY KEY AUTOINCREMENT | ลำดับข้อมูล |
| `captured_at_bkk` | TEXT | วันที่และเวลาประเทศไทย (เช่น `2026-11-16 10:30:00`) |
| `symbol` | TEXT | สัญลักษณ์ (`SET50`) |
| `last` | REAL | ดัชนีล่าสุด |
| `volume` | REAL | ปริมาณการซื้อขายรวม |
| `value` | REAL | มูลค่าการซื้อขายรวม (บาท) |

### 2. `futures_snapshots` (S50 Futures Active Series)
| Column | Type | Description |
| :--- | :--- | :--- |
| `id` | INTEGER PRIMARY KEY AUTOINCREMENT | ลำดับข้อมูล |
| `captured_at_bkk` | TEXT | วันที่และเวลาประเทศไทย |
| `symbol` | TEXT | สัญลักษณ์สัญญา (เช่น `S50Z26`, `S50H27`) |
| `bid` | REAL | ราคาเสนอซื้อดีที่สุด (Best Bid) |
| `ask` | REAL | ราคาเสนอขายดีที่สุด (Best Ask) |
| `bid_vol` | REAL | ปริมาณเสนอซื้อดีที่สุด |
| `ask_vol` | REAL | ปริมาณเสนอขายดีที่สุด |
| `last` | REAL | ราคาซื้อขายล่าสุด |
| `volume` | REAL | ปริมาณสัญญาซื้อขายรวม |
| `open_interest` | REAL | สถานะคงค้าง (Open Interest) |

### 3. `options_snapshots` (SET50 Options All Active Strikes: Front & Next Series)
| Column | Type | Description |
| :--- | :--- | :--- |
| `id` | INTEGER PRIMARY KEY AUTOINCREMENT | ลำดับข้อมูล |
| `captured_at_bkk` | TEXT | วันที่และเวลาประเทศไทย |
| `symbol` | TEXT | สัญลักษณ์ออปชัน (เช่น `S50Z26C950`, `S50Z26P950`) |
| `series` | TEXT | รหัสซีรีส์ (เช่น `Z26`, `H27`) |
| `strike` | REAL | ราคาใช้สิทธิ (Strike Price) |
| `option_type` | TEXT | ประเภทสัญญา (`C` = Call, `P` = Put) |
| `bid` | REAL | ราคาเสนอซื้อดีที่สุด |
| `ask` | REAL | ราคาเสนอขายดีที่สุด |
| `bid_vol` | REAL | ปริมาณเสนอซื้อดีที่สุด |
| `ask_vol` | REAL | ปริมาณเสนอขายดีที่สุด |
| `last` | REAL | ราคาล่าสุด |
| `volume` | REAL | ปริมาณสัญญาซื้อขายรวม |
| `open_interest` | REAL | สถานะคงค้าง (Open Interest) |

### 4. `intraday_telegram_log` (De-duplication Log for Telegram Alerts)
| Column | Type | Description |
| :--- | :--- | :--- |
| `trade_date` | TEXT | วันที่ทำการซื้อขาย (`YYYY-MM-DD`) |
| `checkpoint` | TEXT | รหัสจุดตรวจ (`MORNING_OPEN`, `MIDDAY_CLOSE`, `AFTERNOON_OPEN`, `EVENING_CLOSE`) |
| `notified_at_bkk` | TEXT | วันที่และเวลาที่ส่งรายงานแจ้งเตือนสำเร็จ |
*(PRIMARY KEY: `trade_date`, `checkpoint` เพื่อป้องกันการส่งซ้ำในวันเดียวกัน 100%)*

### 5. `intraday_tick_errors` (Per-tick / Partial-chain Error Log)
| Column | Type | Description |
| :--- | :--- | :--- |
| `id` | INTEGER PRIMARY KEY | ลำดับข้อมูล |
| `trade_date` | TEXT | วันที่ทำการซื้อขาย (`YYYY-MM-DD`) |
| `captured_at_bkk` | TEXT | เวลาที่เกิด error |
| `session_name` | TEXT | ช่วง/โหมดที่เกิด error |
| `error_type` | TEXT | ประเภท error |
| `error_message` | TEXT | รายละเอียด error (redacted & truncated) |

---

## 📢 ระบบรายงานสถานะผ่าน Telegram (4 Daily Checkpoints)

ระบบส่งสรุปรายงานความสมบูรณ์ของข้อมูล Intraday เข้า Telegram Channel/Chat **วันละ 4 รอบ** เฉพาะวันที่ตลาดเปิดทำการจริง:

1. **`MORNING_OPEN` (10:00 – 12:29 น.):**
   - รายงานการเปิดตลาดรอบเช้า สถานะการดึงข้อมูล จำนวนแท่งเทียนที่บันทึกได้ และราคา Spot / Front Futures ล่าสุด
2. **`MIDDAY_CLOSE` (12:30 – 13:44 น.):**
   - รายงานสรุปจบภาคเช้า ช่วงเวลาบันทึก (Span) จำนวนแท่งเทียนรอบเช้า (เทียบเป้า 166 แท่ง) และประเมินความสมบูรณ์
3. **`AFTERNOON_OPEN` (14:00 – 16:54 น.):**
   - รายงานเปิดตลาดรอบบ่าย (15 นาทีหลังเปิดบ่าย 13:45 น.) จำนวนแท่งที่ดึงได้หลัง 13:45 น. พร้อมแจ้งเตือนพิเศษหากไม่มีข้อมูลบันทึกเข้ามา
4. **`EVENING_CLOSE` (16:55 – 18:30 น.):**
   - รายงานสรุปปิดตลาดเต็มวัน จำนวนแท่งเทียนรวมทั้งวัน (เทียบเป้า 357 แท่ง), อัตราความสมบูรณ์ (Completeness %), ขนาดฐานข้อมูล Turso (MB/KB) และบทวิเคราะห์ความสมบูรณ์ (Integrity Verdict)

> [!NOTE]
> **Market-Open Data Guard:** หากวันดังกล่าวไม่มีข้อมูลบันทึกในตาราง Intraday เลย (เช่น วันหยุดราชการ/วันหยุดนักขัตฤกษ์) ระบบจะข้ามการส่งแจ้งเตือนโดยอัตโนมัติ เพื่อไม่ให้มีข้อความรบกวน

---

## 🔐 การตั้งค่า Secrets บน GitHub Repository

ไปที่ GitHub Repository ของคุณ -> **Settings** -> **Secrets and variables** -> **Actions** -> กด **New repository secret** แล้วเพิ่มรายการต่อไปนี้:

| Secret Name | คำอธิบาย | ตัวอย่างค่า |
| :--- | :--- | :--- |
| `SETTRADE_APP_ID` | App ID จาก Settrade Open API | `abc123xxxx` |
| `SETTRADE_APP_SECRET` | App Secret จาก Settrade Open API | `xyz789xxxx` |
| `SETTRADE_BROKER_ID` | รหัสโบรกเกอร์ (หรือ `SANDBOX` / `098`) | `098` หรือ `SANDBOX` |
| `SETTRADE_APP_CODE` | รหัส App Code (ค่าเริ่มต้น: `ALGO`) | `ALGO` |
| `SETTRADE_IS_SANDBOX` | กำหนดว่าใช้ Sandbox หรือไม่ | `false` (หรือ `true` หากทดสอบบน UAT) |
| `TURSO_DATABASE_URL` | URL ของ Turso Database | `libsql://your-db-org.turso.io` |
| `TURSO_AUTH_TOKEN` | Auth Token ของ Turso Database | `eyJhbGciOi...` |
| `TELEGRAM_BOT_TOKEN` | Bot Token สำหรับแจ้งเตือนสถานะ | `123456789:YOUR_BOT_TOKEN` |
| `TELEGRAM_CHAT_ID` | Chat ID ปลายทางที่รับการแจ้งเตือน | `YOUR_CHAT_ID` |

---

## 🚀 วิธีการทดสอบในเครื่อง (Local Testing)

1. **Clone repository หรือเข้าโฟลเดอร์โปรเจกต์:**
   ```bash
   cd tfex-intraday-collector
   ```

2. **สร้าง Virtual Environment และติดตั้ง Dependencies:**
   ```bash
   python -m venv venv
   # บน Windows:
   venv\Scripts\activate
   # บน macOS/Linux:
   source venv/bin/activate

   pip install -r requirements.txt
   ```

3. **เตรียม Environment Variables:**
   คัดลอก `.env.example` เป็น `.env` และกรอกค่าจริง:
   ```bash
   cp .env.example .env
   ```

4. **รันทดสอบ:**
   - **รันโหมด Persistent Session Worker (ค่าเริ่มต้น):**
     ```bash
     python collector.py --session
     ```
     *(หากเริ่มก่อนตลาดเปิด เช่น 09:15 น. หรือ 13:15 น. สคริปต์จะเข้าสู่โหมด Pre-Market Standby รอจนถึงเวลาเปิดตลาด แล้ววนลูปเก็บข้อมูลทุก 1 นาทีเป๊ะจนกระทั่งจบเซสชัน)*

   - **รันดึงข้อมูล 1 ครั้งแล้วจบ (Single Snapshot):**
     ```bash
     python collector.py --once
     ```

   - **บังคับรันทันที (Bypass Trading Hours & Holiday Guards):**
     ```bash
     python collector.py --once --force
     ```

   - **ทดสอบส่งรายงานสถานะเข้า Telegram ทันที (Manual Test):**
     ```bash
     python collector.py --notify
     ```
     *(ระบบจะดึงข้อมูลล่าสุดจาก Turso มาสรุปส่งเข้า Telegram ทันที โดยไม่บันทึกตัดสิทธิ์รอบจริงในตาราง `intraday_telegram_log`)*

   - **กำหนดจำนวน Worker Concurrency (ค่าเริ่มต้น: 8):**
     ```bash
     python collector.py --session --workers 8 --max-rps 45
     ```

---

## ⚡ การทำงานบน GitHub Actions

- **ตารางรันอัตโนมัติ (External Scheduler → GitHub Actions):**
  > workflow นี้ **ไม่มี native `schedule:`** — ใช้ **cron-job.org** เป็นตัว trigger ภายนอก (เรียก `workflow_dispatch` ผ่าน API) ถ้าจะแก้เวลา/เพิ่มรอบ ต้องแก้ที่ cron-job.org ด้วย ไม่ใช่แค่ในไฟล์ workflow
  - ปลุกรันวันละ 2 รอบล่วงหน้าก่อนตลาดเปิด 30 นาที (วันจันทร์–ศุกร์) เพื่อขจัดข้อจำกัด Cron 5 นาทีของ GitHub และรองรับคิวดีเลย์:
    - **รอบเช้า:** `15 2 * * 1-5` UTC (**09:15 น.** เวลาไทย) รันต่อเนื่องจนถึง **12:30 น.**
    - **รอบบ่าย:** `15 6 * * 1-5` UTC (**13:15 น.** เวลาไทย) รันต่อเนื่องจนถึง **16:55 น.**
  - ภายใน Job กำหนด `timeout-minutes: 240` (จำกัดสูงสุด 4 ชม. ต่อรอบ)
  - สั่งรัน `python collector.py --session`
  - **Exit codes ที่ cron ควรแจ้งเตือน:** `1` = config/auth ผิด, `2` = `--clean` ไม่มี `--confirm-clean`, `3` = ตลาดไม่เคลื่อนไหว 10 นาทีหลังเปิด (วันหยุดนอกปฏิทิน หรือ data outage)
- **สั่งรันด้วยมือ (Manual Dispatch):**
  - ไปที่แท็บ **Actions** บน GitHub -> เลือก **Collect TFEX 1-Minute Data** -> กด **Run workflow**
  - เลือกโหมด `mode`: `session`, `once`, `notify`
  - ติ๊ก `force`: ข้ามด่านตรวจเวลาและวันหยุดเพื่อทดสอบทันทีได้ตามต้องการ
  - ⚠️ `--clean` ถูกถอดออกจาก GitHub Actions workflow แล้วเพื่อป้องกันการลบข้อมูลพลาด; หากต้องการล้างข้อมูลต้องรันผ่าน CLI พร้อม `--confirm-clean` เท่านั้น

### 📦 Daily `options_snapshots` Parquet Archive (Zero Turso `rows_read`)

- Workflow กำหนด `OPTIONS_ARCHIVE_DIR` (local JSONL spool ใน `$RUNNER_TEMP`) และแยก `OPTIONS_ARCHIVE_SESSION_PART` เป็น `AM` (ก่อน 13:00 น. ICT) / `PM` (13:00 น. ICT เป็นต้นไป) อัตโนมัติ โดย **ไม่มีการ `SELECT` จาก Turso** (`turso_rows_read = 0`)
- Secrets เสริม (ไม่บังคับ — หากไม่ได้ตั้งไว้ workflow จะรัน `--dry-run` แล้วข้ามการอัปโหลดอย่างปลอดภัย):
  - `OPTIONS_ARCHIVE_DRIVE_FOLDER_ID`: ID โฟลเดอร์ปลายทางบน Google Drive
  - `DRIVE_SERVICE_ACCOUNT_JSON`: Service Account JSON (ข้อความ JSON เต็มหรือ path ไฟล์) ที่มีสิทธิ์เขียนโฟลเดอร์ปลายทาง
- ทดสอบ `--dry-run` บนเครื่องก่อนเปิดอัปโหลดจริง (ไม่เขียนไฟล์ ไม่อัปโหลด ไม่ลบข้อมูล):
  ```bash
  python collector.py --archive-only --dry-run --session-part AM --archive-date 2027-01-04 --spool-dir ./archive_spool
  ```
- Retention gate (`14d` บน `options_snapshots`) เป็น **fail-closed**: จะลบข้อมูลวันนั้นได้เฉพาะเมื่อมี manifest ที่ `verified: true` ครบทั้ง `AM` และ `PM` (หรือไฟล์เต็มวัน) เท่านั้น
