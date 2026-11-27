# Review: thu gọn bảng fact `fct_job_snapshot` (51 → 39 cột) — 27/11/2026

## 1. Mục tiêu và nguyên tắc
- **Mục tiêu:** bỏ 12 cột không mang thông tin riêng khỏi bảng fact.
- **Ràng buộc:** không mất dữ liệu; mọi view, dashboard và quyền truy cập giữ nguyên.
- **Ý tưởng chính:** *bảng vật lý gọn, nhưng “hợp đồng” đầu ra giữ nguyên.* Superset đọc **view**, không đọc bảng. Vì vậy chỉ cần một view dựng lại đúng 51 cột cũ, mọi thứ phía sau sẽ không nhận ra sự thay đổi.

## 2. 12 cột đã bỏ và nơi lấy lại giá trị
| Cột | Vì sao thừa | Nay lấy từ đâu (view `market_dw.job_snapshot_full`) |
|---|---|---|
| `canonical_job_url`, `job_title`, `job_level` | Giống hệt `dim_job_posting` (lệch 0/806 dòng) | JOIN `dim_job_posting` qua `posting_key` |
| `experience_bucket` | Giống hệt `experience_key` và `dim_experience` | JOIN `dim_experience` |
| `posted_date_label`, `deadline_date_label` | Chỉ là ngày dạng chữ của `*_date_key` | JOIN `dim_date`; key = -1 thì trả “Chưa công bố” |
| `posting_count` | Luôn = 1 | Hằng số `1` |
| `is_new`, `is_continuing`, `is_reappeared` | Code gán cứng `false` | Hằng số `false` |
| `lifecycle_status` | Code gán cứng `'unknown'` | Hằng số `'unknown'` |
| `content_changed_flag` | **Lỗi:** luôn `false` vì bước làm sạch không tính | Tính thật: `content_hash` khác lần quan sát trước của cùng tin (dùng hàm cửa sổ `lag`) |

**Các cột cố ý giữ lại:**
- `posting_key`: khoá ngoại tới `dim_job_posting`. Bỏ cột này thì ERD mất đường quan hệ.
- `source_job_id`, `snapshot_date`: view `observed_listings` dùng để tính “listing chưa có detail”.
- `job_description`, `job_requirements`, `benefits`: fact giữ nội dung theo **từng lần crawl**, còn dim chỉ giữ bản mới nhất (có 3–5 tin khác nhau). Bỏ đi sẽ mất lịch sử.
- Các cờ `*_known`, `salary_*_flag`: thuộc thiết kế “không NULL” và có ràng buộc CHECK đi kèm.

> Lịch sử title/level/URL/kinh nghiệm/ngày theo **từng lần crawl** vẫn còn đủ trong `staging.job_observations_clean` (mỗi `raw_job_id` một dòng).

## 3. Các file đã sửa
| File | Thay đổi | Vì sao |
|---|---|---|
| `sql/migrations/20261127_slim_fct_job_snapshot.sql` | **Mới.** Tạo view `job_snapshot_full`; cho `jobs`, `published_jobs` đọc từ view đó; `DROP COLUMN` 12 cột (không dùng CASCADE) | Thay đổi cấu trúc trên DB đang chạy |
| `scripts/migrate_slim_fact.py` | **Mới.** Chạy migration trong 1 transaction, chụp “trước/sau”, chỉ COMMIT khi khớp | Chứng minh không mất dữ liệu |
| `sql/market_pipeline.sql` | Bảng fact còn 39 cột; xoá các lệnh `ADD COLUMN` của cột đã bỏ; thêm view `job_snapshot_full`; `jobs` đọc từ view | Để DB **tạo mới** cũng ra đúng cấu trúc |
| `sql/market_data_readiness.sql` | `published_jobs` đọc từ `job_snapshot_full` | File này chạy lại mỗi lần `initialize`; nếu vẫn `SELECT f.*` từ bảng gọn thì sẽ lỗi |
| `src/market_pipeline/warehouse.py` | `fact_record()` chỉ trả về 39 cột; thêm `posting_dimension_record()` cho `dim_job_posting`; giữ kiểm tra “title không được NULL” | Code INSERT phải khớp với bảng mới |
| `config/market_dw_schema_contract.json` | Bỏ 12 cột khỏi danh sách cột của fact | `verify_schema_contract()` chặn refresh nếu bảng thật khác contract |
| `tests/test_release_safety.py`, `tests/test_fixture_to_fact_contract.py` | Kiểm tra fact có 39 cột và view vẫn trả `'unknown'`/`false` | Test phản ánh thiết kế mới |
| `docs/data_warehouse/README.md` | Cập nhật mô tả cột | Tài liệu đúng với thực tế |

## 4. Quy trình an toàn đã làm (áp dụng được cho mọi lần đổi schema)
1. **Đo trước khi sửa:** chứng minh bằng SQL rằng cột thật sự thừa (đếm số dòng lệch = 0), rồi tìm mọi nơi dùng cột: view (`pg_views`), code (`grep`), dashboard (dataset Superset).
2. **Lấy mốc test:** 747 test, 8 failures và 168 errors có sẵn từ trước. Lưu danh sách để sau này so sánh.
3. **Backup:** `python -m scripts.backup_databases --out .backups/before_slim_fact_20261127`. Script tự kiểm tra bản dump đọc lại được.
4. **Chạy thử (dry-run):** làm toàn bộ migration rồi ROLLBACK. Thử thêm một “negative check” để chắc phép so sánh thật sự bắt được khác biệt.
5. **Sửa code + SQL tạo mới + contract + test**, rồi thử DDL tạo mới trong một schema “bóng” và ROLLBACK.
6. **Áp dụng thật:** `--apply`. Chạy lại lần 2 thì script báo `ALREADY_MIGRATED`.
7. **Kiểm tra sau:** schema contract, không có NULL, quality PASS, quyền `market_reader`; chạy refresh thật (141 dòng mới); chụp dashboard (13/13 chart).

### Ba kỹ thuật PostgreSQL cần nhớ
- **`CREATE OR REPLACE VIEW`** chỉ được phép khi view mới có **cùng tên, thứ tự và kiểu cột** (được thêm cột ở cuối). Giữ đúng điều này thì không phải `DROP VIEW`, nên GRANT và các view phụ thuộc được giữ nguyên.
- **`DROP COLUMN` không có CASCADE** sẽ báo lỗi nếu còn view nào dùng cột đó. Đây là lưới an toàn: phải chuyển view sang nguồn mới *trước*, rồi mới xoá cột.
- **DDL trong PostgreSQL có transaction:** `CREATE VIEW` và `ALTER TABLE` đều ROLLBACK được. Nhờ đó có thể “làm thật, kiểm tra, rồi mới quyết định COMMIT”.

## 5. Kết quả đối chiếu (output của `--apply`)
- `job_snapshot_full` == bảng fact cũ: khớp 806/806 dòng, đủ 51 cột.
- 39 cột còn lại của fact: giá trị giữ nguyên.
- 16 view cũ: kết quả giống hệt (ngoại lệ duy nhất là `content_changed_flag`).
- 9 bảng dimension/bridge: không đổi.
- `content_changed_flag`: 8 dòng chuyển thành `true`. Đây là sửa lỗi; dashboard không dùng cột này.

## 6. Cách khôi phục nếu cần
```powershell
# Khôi phục DW từ backup (ghi đè DW hiện tại, chỉ làm khi thật sự cần)
& "C:\Program Files\PostgreSQL\18\bin\pg_restore.exe" -h 127.0.0.1 -p 5432 -U topcv_local_pipeline `
  -d topcv_data_warehouse --clean --if-exists ".backups\before_slim_fact_20261127\<thư mục thời gian>\topcv_data_warehouse.dump"
```
Sau đó dùng `git` để trả các file code về phiên bản trước.

## 7. Cách tự xem kết quả
```sql
-- Bảng fact gọn (39 cột)
SELECT count(*) FROM information_schema.columns
WHERE table_schema='market_dw' AND table_name='fct_job_snapshot';
-- View dựng lại đủ 51 cột
SELECT * FROM market_dw.job_snapshot_full LIMIT 5;
-- Những tin có nội dung thay đổi giữa các lần crawl
SELECT raw_job_id, posting_natural_key, scraped_at FROM market_dw.job_snapshot_full WHERE content_changed_flag;
```
