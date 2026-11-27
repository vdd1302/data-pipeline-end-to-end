# Chống crawl detail lặp và nối listing tự động với detail thủ công — 27/11/2026

## 1. Vấn đề trước khi sửa
| # | Vấn đề | Hậu quả |
|---|---|---|
| 1 | Mỗi ngày listing được crawl lại, và **mọi** tin trong listing quay lại hàng đợi `detail_pending`, kể cả tin đã có detail hôm qua | Mỗi ngày khoảng 660 tin phải crawl tay, trong đó 77–86% là lặp lại. 26% bản detail trong Raw là bản chụp lặp |
| 2 | Airflow chỉ lấy listing. Lấy xong listing thì scope bị đánh dấu `complete` và `work_remaining = false` | `crawl_uc.ps1 -DetailOnly` chỉ nhận scope `work_remaining = true`, nên detail của các batch Airflow **không bao giờ được crawl**. Batch 17–21/11 còn tồn 636–682 tin mỗi batch |
| 3 | Crawler ưu tiên batch **cũ nhất** còn việc | Sau khi sửa lỗi #2, crawler sẽ quay về làm tồn của batch 17/11, gần như toàn bộ là lặp hoặc tin đã hết hạn |
| 4 | Cả 3 DAG bị tạm dừng (paused) từ 22/11. Hai run bị treo ở `running` | Từ 23/11 không có batch mới, và 16 scope của batch 22/11 không có listing |

## 2. Quy tắc mới
- **Listing**: Airflow vẫn crawl mỗi ngày lúc 19:00. Listing là bằng chứng tin còn đăng, và là cách duy nhất để phát hiện tin mới.
- **Detail**: một tin trong listing hôm nay **chỉ cần crawl detail** khi:
  1. tin **chưa từng có** detail đầy đủ (`detail_ok`), hoặc
  2. **thẻ listing khác** lần crawl detail gần nhất. So các trường tiêu đề, công ty, lương, kinh nghiệm, địa điểm.
- Các tin còn lại được đánh dấu **`detail_reused`**. Hàng đợi trỏ tới bản detail cũ trong Raw (`raw_observation_id`), không mở trang và không tạo dòng mới trong DW.
- Khi có batch mới, phần tồn của batch cũ chuyển sang **`superseded`**. Tin nào còn đăng sẽ xuất hiện lại trong listing hôm nay và được xét lại theo quy tắc trên.

### Chi tiết quan trọng: tránh "thay đổi giả"
- Không so dòng "Cập nhật 2 giờ trước", thứ hạng trong kết quả, hay URL có mã theo dõi `u_sr_id`. Các trường này đổi mỗi ngày.
- **Địa điểm**: TopCV đặt thành phố đang tìm lên đầu, ví dụ `Hà Nội, Hồ Chí Minh` so với `Hồ Chí Minh, Hà Nội`, hay `Hà Nội & 2 nơi khác` so với `Hồ Chí Minh & 2 nơi khác`. Vì vậy hệ thống so **tập hợp thành phố**, hoặc chỉ so **số địa điểm** khi thẻ ghi tắt.
  - Trước khi chuẩn hoá, có 20 "thay đổi" ở batch 21/11.
  - Sau khi chuẩn hoá còn 5, đều là thay đổi thật: 4 tin đổi tiêu đề, 1 tin đổi kinh nghiệm.
- Chỉ so với lần crawl **thật** gần nhất (`detail_ok`), không so với bản `detail_reused`. Nhờ vậy, nếu thẻ đổi vào hôm không có ai crawl detail, hôm sau vẫn phát hiện ra.

## 3. File đã sửa
| File | Thay đổi |
|---|---|
| `src/market_pipeline/job_queue.py` | Thêm `listing_card_hash()`, `_location_key()`, `reuse_previous_detail()`. `enqueue_discoveries()` quyết định "crawl hay dùng lại" một lần cho mỗi tin trong mỗi batch. Các hàm đếm coi `detail_reused` là đã xong |
| `src/market_pipeline/coordination.py` | `select_batch(priority=...)` **chỉ phục vụ batch mới nhất**. Chế độ `detail_only`/`detail_first` được **nhận lại scope `complete`** còn detail chờ, chỉ ở batch mới nhất. Thêm `supersede_older_batches()`, được gọi khi tạo batch |
| `src/market_pipeline/crawl.py` | Truyền chế độ crawl vào `select_batch`. Mỗi lần worker khởi động đều đóng tồn của batch cũ. Báo cáo của chế độ detail tính cả số detail còn chờ vào `work_remaining`, để `crawl_uc.ps1` không dừng sớm |
| `sql/market_crawl_coordination.sql` | Thêm trạng thái `detail_reused`, `superseded` vào CHECK (khối `DO` chạy lặp lại an toàn) và thêm index tra cứu theo job |
| `scripts/migrate_detail_dedup.py` | **Mới.** Áp dụng lên DB đang chạy, đối chiếu trước/sau, có mô phỏng |
| `tests/test_detail_reuse_policy.py` | **Mới.** 8 test cho mã băm thẻ, quyết định dùng lại, đóng batch cũ, chỉ phục vụ batch mới nhất |
| `docs/bao_cao/03_job_chua_crawl.sql` | Thêm cột đếm `detail_reused` |

## 4. Kết quả
- **Mô phỏng trên batch 21/11** (661 tin): chỉ **159** tin cần crawl detail (154 tin chưa từng có detail, 5 tin có thẻ thay đổi). **502** tin được dùng lại. Khối lượng crawl tay giảm khoảng **76%**.
- **Chạy thật** (lượt `scopes_recovery` lúc 23:40 ngày 27/11): một trang listing đưa 43 tin vào hàng đợi, trong đó **27 tin `detail_reused`** và 16 tin cần crawl.
- **Migration**: 2.683 tin tồn ở các batch 13–21/11 chuyển sang `superseded`. Chỉ các cột trạng thái thay đổi. Batch mới nhất giữ nguyên. 11 bảng `market_dw` và `staging` không bị đụng tới.
- **Test**: 758 test. Không có lỗi mới. **2 lỗi có từ trước đã hết**: 2 test mô tả chính chức năng nhận lại scope `complete`.
- **Airflow**: bỏ pause 3 DAG. Hai run treo từ 22/11 tự hoàn tất. Batch 27/11 đã được tạo.

## 4b. Dashboard chuyển sang "tin đang tuyển"
**Định nghĩa** (`sql/market_data_readiness.sql`):
- `market_dw.active_published_jobs`: bản mới nhất của mỗi tin có **hạn ứng tuyển ≥ hôm nay** (giờ Việt Nam). Tin không rõ hạn (`-1`) vẫn được tính.
- `market_dw.active_listings`: listing xuất hiện trong **7 ngày gần nhất** và chưa quá hạn (nếu biết hạn từ detail).
  - Cột `listing_only` ở view này nghĩa là **chưa có detail nào**.
  - View gốc `observed_listings` so theo cùng ngày. Cách so đó không còn đúng khi detail được dùng lại giữa các ngày.
- `collection_overview` có thêm 6 cột **ở cuối**: `active_listing_jobs`, `active_jobs`, `active_salary_known_count`, `active_posted_date_verified_count`, `active_listing_only_fraction`, `expired_jobs`. Các cột cũ giữ nguyên, nên `health.py` và báo cáo vẫn chạy như cũ.

**Áp dụng an toàn:** `scripts/migrate_active_dashboard.py` chạy thử rồi mới áp dụng thật. Kết quả đối chiếu: 17 view cũ trả kết quả giống hệt, 34 bảng không đổi, `market_reader` đọc được view mới.

**Superset** (`scripts/market_superset_payload.py`):
- 9 chart được **đổi tên tại chỗ**, giữ nguyên id. Bảng `renamed` trong code ánh xạ tên mới sang tên cũ, nên không sinh chart trùng.
- Thêm ô "Tin đã hết hạn".
- Tổng cộng 14 chart, đều qua kiểm tra dữ liệu.

| Chỉ số (28/11) | Trước (tin từng thấy) | Sau (tin đang tuyển) |
|---|---|---|
| Tin listing | 840 | **567** |
| Tin có detail | 698 | **505** |
| Mẫu lương VND/tháng | 282 | **202** |
| Tin có ngày đăng | 658 | **470** |
| Tỷ lệ chưa có detail | 78% (so cùng ngày, sai nghĩa) | **13,7%** |
| Tin đã hết hạn | — | 193 |

Các chart "Chất lượng detail đã phát hành", "Độ phủ thực tế của batch" và "Độ mới dữ liệu" vẫn hiển thị **toàn bộ lịch sử**, vì đây là chỉ số vận hành.

## 4c. Dashboard chính "TopCV IT Jobs – Market" (slug `topcv-it-overview`)
Dashboard này được dựng tay trong Superset. Nó đọc 2 **dataset SQL** (`jobs_enriched`, `jobs_by_city_date`) từ `market_dw.latest_jobs`, và dataset `top_skills`.

| Thay đổi | Cách làm |
|---|---|
| View mới `market_dw.active_latest_jobs`, `active_top_skills` | Cùng quy tắc hạn ứng tuyển ≥ hôm nay. View `latest_jobs` và `top_skills` cũ giữ nguyên |
| 2 dataset SQL | Đổi đúng một chỗ: `FROM market_dw.latest_jobs j` thành `FROM market_dw.active_latest_jobs j` |
| Chart "Top 15 kỹ năng" | Trỏ sang dataset mới `active_top_skills`. Dataset `top_skills` cũ giữ lại vì chart 29 còn dùng |
| Tên chart | "Tổng số job" đổi thành "Tổng số job đang tuyển" |

- **Script:** `scripts/update_main_dashboard_active.py`. Mặc định chạy thử (ROLLBACK); thêm `--apply` để chạy thật.
- **Kiểm tra:** gọi API dữ liệu của Superset cho cả 11 chart, chỉ lưu khi tất cả đều trả dữ liệu.
- **Backup cấu hình cũ:** `.backups/superset_main_dashboard_before_active_*.json`. File này chứa SQL cũ, cấu hình chart kỹ năng và bố cục dashboard.
- **Kết quả (28/11):** Tổng số job đang tuyển **505** (trước là 698), số công ty **313**, lương trung bình **23,3 triệu**.

Script chụp màn hình có thêm tham số `--slug`: `python -m scripts.capture_market_dashboard --slug topcv-it-overview`.

## 5. Vận hành hằng ngày
1. **19:00**: Airflow tạo batch của ngày và crawl listing 20 scope. DAG `scopes_recovery` (phút :10 và :40) làm tiếp phần còn dở.
2. Bạn kiểm tra số tin cần crawl bằng câu 1.3 trong `docs/bao_cao/03_job_chua_crawl.sql`, cột `chua_crawl`.
3. Chạy `.\crawl_uc.ps1 -DetailOnly -Sessions 10 -ScopesPerSession 1 -PauseSeconds 90`.
4. DAG `warehouse_recovery` (phút :20 và :50) tự làm sạch và nạp vào DW, sau đó dashboard cập nhật.

## 6. Cách tự kiểm tra
```sql
-- Batch mới nhất: bao nhiêu tin cần crawl, bao nhiêu dùng lại
SELECT status, count(*) FROM market_ops.crawl_job_queue
WHERE batch_id=(SELECT batch_id FROM market_ops.crawl_batches ORDER BY batch_date DESC LIMIT 1)
GROUP BY status ORDER BY 2 DESC;

-- Tin được dùng lại đang trỏ tới bản detail nào trong Raw
SELECT source_job_id, raw_observation_id, capture_at FROM market_ops.crawl_job_queue
WHERE status='detail_reused' ORDER BY capture_at DESC LIMIT 10;
```

## 7. Khôi phục nếu cần
Backup trước khi sửa nằm ở `.backups/before_detail_dedup_20261127/`. Dùng `pg_restore` như mục 6 của `04_review_thu_gon_fact.md`, sau đó dùng `git` để trả các file code về bản trước.
