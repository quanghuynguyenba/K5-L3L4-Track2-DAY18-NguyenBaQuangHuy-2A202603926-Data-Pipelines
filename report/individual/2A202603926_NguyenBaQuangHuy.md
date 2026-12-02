# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Bá Quang Huy
- MSSV: 2A202603926
- Lớp: K5 · L3L4 · Track 2 · Day 18 (Data Pipelines)
- Repo bài nộp: https://github.com/quanghuynguyenba/K5-L3L4-Track2-DAY18-NguyenBaQuangHuy-2A202603926-Data-Pipelines
- Commit được nộp: commit chứa `lab/src/template.py` (M1–M5) + báo cáo này + `lab/results/pytest-core.txt` / `pytest-edge.txt` trên `main` (xem `git log -1` sau khi push).
- Python, hệ điều hành và phiên bản dependency thực tế:
  - Python 3.12.10 trên Windows 10 (win32 10.0.26300)
  - `pytest==8.4.2` (theo `lab/config/requirements.txt`)
  - `python lab/tools/check_frozen.py` → **FROZEN OK: 17/17**

## 2. Tóm tắt cách làm

Luồng Lab 18 (Zero-Key, mô phỏng cục bộ):

1. **Source CDC (M1, M4):** `SourceDatabase` (SQLite + WAL giả lập) ghi insert/update/hard-delete; replication slot đọc CDC (`op`, `before`/`after`, tombstone `value=None`) và đo lag khi connector pause.
2. **Transactional Outbox (M2):** ghi `cod_shipments` + `outbox_events` trong một `db.transaction()`; router SMT map topic `logix.outbox.event.{aggregatetype}`, key = `aggregateid`.
3. **Consumer → Sink (M3):** nạp `logix_cod_events.jsonl` vào `LocalKafkaBroker`, `consume_batch_with_sink` áp dụng at-least-once (ghi sink trước, commit offset sau). Bốn lượt đối chứng: Golden merge → Merge crash/replay → Append baseline → Append crash/replay.
4. **Schema Registry (M5):** kiểm tương thích BACKWARD trước khi `register_raw`.

**Giới hạn mô phỏng:** không chạy Postgres/Kafka/Debezium thật; WAL/slot/heartbeat/noise là API trong `pipeline_engine.py`. Đủ để chứng minh hành vi batch vs CDC, dual-write, crash/replay và schema rules, nhưng không thay chứng nhận production (Docker/dbt chỉ tham khảo).

**Checkpoint đã hoàn thành:** CP1–CP5 (M1–M5) — core `10 passed`, edge/frozen `18 passed`.

## 3. Kết quả và bằng chứng

Code: [`../../lab/src/template.py`](../../lab/src/template.py)  
Log: [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt), [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)

Lệnh tổng:

```powershell
python lab/tools/check_frozen.py
python lab/tools/test_lab.py lab/tests/autograder -q  2>&1 | Tee-Object -FilePath lab/results/pytest-core.txt
python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q 2>&1 | Tee-Object -FilePath lab/results/pytest-edge.txt
```

Kết quả chạy thật (02/12/2026): core **10 passed**; edge+frozen **18 passed**.

### M1 — Delete Visibility

- **Hành vi:** Nightly batch không còn `LX-DEL-001` và không còn status trung gian `DELIVERY_FAILED` của `LX-HOP-001` (chỉ còn `COD_COLLECTED`). CDC có 1 delete (`op='d'`), 1 tombstone (`value=None`), hop statuses theo LSN: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.
- **Quan sát số liệu:** `batch_saw_delete=False`, `batch_saw_intermediate_failed=False`, `len(cdc_delete_events)=1`, `len(tombstone_events)=1`.
- **Lệnh:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` → 2/2 PASSED.
- **Code:** `run_delete_visibility_drill` — tạo slot `logix_m1_slot` **trước** insert (tránh CDC rỗng).
- **Log:** `lab/results/pytest-core.txt`.

### M2 — Transactional Outbox

- **Hành vi:** Commit atomic → cả `cod_shipments` và `outbox_events` có dữ liệu. `fail_after_order=True` → `RuntimeError`, cả hai bảng rỗng (rollback). Router: topic `logix.outbox.event.Shipment`, key = `aggregateid`, cùng partition cho cùng shipment, headers `event_id`/`event_type`; payload JSON string được `json.loads`.
- **Lệnh:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` → 3/3 PASSED.
- **Code:** `write_order_and_outbox_atomic`, `route_outbox_event`.
- **Log:** `lab/results/pytest-core.txt`.

### M3 — Crash-and-Replay Proof

Bốn lượt đối chứng (cùng workload `logix_cod_events.jsonl`):

| Lượt | Sink | Crash | Kết quả quan sát |
|------|------|-------|------------------|
| 1 Golden | merge | không | `golden_count=5`, `golden_total_cod_vnd=2650000`, SHA-256 chuẩn |
| 2 Merge crash/replay | merge | sau 4 msg, rồi replay | `merge_*` khớp golden → `merge_matches_golden=True` |
| 3 Append baseline | append | không | `append_baseline_count=12` (giữ mọi update, ignore delete) |
| 4 Append crash/replay | append | sau 4 msg, rồi replay | `append_count=16`, `replay_extra_rows=4`, `append_corrupted=True` |

Phân biệt: lệch append so với merge (12 vs 5) là do chiến lược append; thêm 4 dòng (`16−12`) là do replay 4 message chưa commit offset — không gộp cả hai vào một “lỗi replay”.

- **Lệnh:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` → 2/2 PASSED.
- **Code:** `consume_batch_with_sink` (không `commit_offset` trong `finally`), `run_crash_and_replay_proof`, helper `_load_cod_events_broker`.
- **Log:** `lab/results/pytest-core.txt`.

### M4 — Replication Slot Hygiene

- **Hành vi:** Pause + 12 noise × 4096 B → `lag_while_paused_bytes=50918` (> 32768) → `alert_triggered=True`. Resume + heartbeat → `lag_after_heartbeat_bytes=0`. Drop slot + reclaim → `retained_wal_after_drop_bytes=0` (dùng `total_retained_wal_bytes()`, không gọi lag sau khi slot đã xóa).
- **Lệnh:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` → 1/1 PASSED.
- **Code:** `run_slot_hygiene_drill`.
- **Log:** `lab/results/pytest-core.txt`.

### M5 — Schema Evolution BACKWARD

- **Hành vi:** `v1_baseline` và `v2_additive_with_default` → `compatible=True` (đăng ký ver 1, 2). `v3` (required `customs_clearance_code` không có key `"default"`) và `v4` (đổi type `cod_amount_vnd`) → `compatible=False`, `registered_version=None`; breaking fields gồm `customs_clearance_code` và `cod_amount_vnd`. So với **latest đã register** (sau reject v3, latest vẫn v2 khi check v4).
- **Lệnh:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` → 2/2 PASSED.
- **Code:** `check_schema_evolution_backward` — kiểm `"default" not in field` (thiếu key), không chỉ `default is None`.
- **Log:** `lab/results/pytest-core.txt`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Đã đọc `docs/references/docker/`:

- **docker-compose.yml:** Postgres 18 với `wal_level=logical`, `max_slot_wal_keep_size=2GB`; Kafka 4.x KRaft (không ZooKeeper); Debezium Connect 3.7 — tương ứng slot/WAL hygiene của M4 nhưng trên stack thật.
- **debezium-postgres-connector.json:** `plugin.name=pgoutput`, `slot.name=logix_cod_slot`, `tombstones.on.delete=true` (khớp M1 tombstone), heartbeat + `signal.data.collection`, SMT `EventRouter` route theo `aggregatetype` / key `aggregateid` (khớp M2).
- **dbt_fct_cod_settlement.sql:** `incremental_strategy='merge'`, `unique_key='shipment_id'`, `on_schema_change='append_new_columns'` (an toàn khi thêm cột có default như M5 v2); `where op is not null` bỏ tombstone; `row_number()` theo LSN để lấy bản mới nhất — cùng ý idempotent merge + LSN của M3 merge sink.

Không chạy Docker/pytest stretch; không có log stretch.

## 4. Quyết định kỹ thuật

**Quyết định:** at-least-once consumer — ghi sink **trước**, `commit_offset` **chỉ sau** khi batch xong; crash bằng `SimulatedCrashError` **không** nằm trong `finally` commit.

- **Đầu vào:** message CDC (kể cả tombstone `value=None`) từ broker, `crash_after_n`.
- **Đầu ra:** merge sink idempotent theo `shipment_id` + LSN → sau replay vẫn khớp golden SHA-256; append sink INSERT mù → nhân bản khi replay (`replay_extra_rows=4`).
- **Đánh đổi:** at-least-once chấp nhận trùng xử lý để không mất sự kiện; cần sink idempotent (merge) mới an toàn. Exactly-once phức tạp hơn (transactional produce/consume) — ngoài phạm vi engine mô phỏng.
- **Production vs lab:** Debezium/Kafka consumer thật có offset store, idempotent writer/dbt merge; lab chỉ mô phỏng đủ để đo corrupt append vs merge.

## 5. Khó khăn và cách xử lý

1. **PowerShell ExecutionPolicy** chặn `.venv\Scripts\Activate.ps1` → dùng `Set-ExecutionPolicy RemoteSigned -Scope CurrentUser` hoặc gọi thẳng `.\.venv\Scripts\python.exe`.
2. **CDC rỗng (M1)** nếu tạo slot sau insert → tạo `logix_m1_slot` với `start_lsn=0` **trước** seed (hint guide).
3. **Tombstone `value=None`** làm crash nếu đọc `["op"]` sớm → luôn `isinstance(value, dict)` / `msg.value is None` trước khi đọc field.
4. **M3 commit trong finally** sẽ làm replay bỏ 4 message đầu → chỉ commit khi không crash; kiểm lại bằng `merge_matches_golden` và `replay_extra_rows == 4`.
5. **M5 `"default" not in field`** khác với `default is None` — phải check thiếu key theo BACKWARD rule.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu [`docs/RUBRIC.md`](../../docs/RUBRIC.md):

| Tiêu chí | Điểm | Tự đánh giá |
|----------|-----:|-------------|
| CP1 / M1 | 15 | Đạt — batch miss delete/intermediate; CDC đủ delete + tombstone + hops |
| CP2 / M2 | 20 | Đạt — atomic commit/rollback + keyed routing |
| CP3 / M3 | 35 | Đạt — merge khớp golden 5 / 2.650.000 / SHA; append 12→16, +4 replay |
| CP4 / M4 | 15 | Đạt — alert lag, heartbeat 0, retained WAL 0 |
| CP5 / M5 | 15 | Đạt — v1/v2 accept; v3/v4 reject đúng field |
| **Tổng** | **100** | Mục tiêu đạt đủ 5 milestone; chưa thấy hạng mục chính còn thiếu |

Phần chưa đạt: không còn hạng mục core; cần đảm bảo đã push commit nộp lên remote trước deadline LMS.

**Sử dụng AI:** Cursor Agent hỗ trợ triển khai từng TODO theo student guide, gợi ý API `pipeline_engine`, và điền khung báo cáo. Tôi tự chạy pytest/FROZEN, đối chiếu số liệu M1–M5 với test, và kiểm logic (slot trước insert, không commit trong finally, BACKWARD `"default" not in field`). Không hard-code output để qua test; không sửa engine/test/raw-data.

## 7. Tài liệu tham khảo

- `docs/student_guide.md` — quy trình M1–M5 và lệnh kiểm chứng
- `docs/RUBRIC.md`, `docs/SUBMISSION.md`, `docs/RULES.md`
- `lab/src/pipeline_engine.py` — API SourceDatabase / Kafka / Sink / SchemaRegistry
- `lab/raw-data/logix_shipments_seed.json`, `logix_cod_events.jsonl`, `schema_versions.json`
- `docs/references/docker/docker-compose.yml`, `debezium-postgres-connector.json`, `dbt_fct_cod_settlement.sql` (stretch đọc hiểu)
- Không dùng tài liệu ngoài repo đề bài cho phần core.
