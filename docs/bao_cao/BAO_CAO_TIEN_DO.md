# Báo cáo tiến độ — Pipeline ETL E2E thị trường việc làm IT (TopCV)

**Người thực hiện:** Vũ Đình Đông · **Số liệu chốt lúc:** 27/11/2026 (truy vấn trực tiếp từ Raw DB, DW và Airflow)

**Mục tiêu:** một luồng ETL end-to-end **tự động hoàn chỉnh**: crawl TopCV (10 vị trí × 2 thành phố = 20 scope) → lưu Raw → làm sạch → nạp Data Warehouse (star schema) → dashboard. Toàn bộ do Airflow lập lịch chạy hằng ngày lúc 19:00.

```
TopCV ──Selenium/undetected-chrome──▶ RAW (topcv_raw_storage.raw)
      ──cleaning (src/cleaning)────▶ STAGING (45 cột chuẩn hoá)
      ──load tăng dần + checkpoint─▶ DW market_dw (1 fact + 7 dim + 2 bridge) + 16 view
      ──────────────────────────────▶ Superset dashboard (13 chart)
Airflow 3.1.8 (Docker): topcv_market_pipeline 19:00 · topcv_scopes_recovery 30' · topcv_warehouse_recovery 30'
```

---

## 1. Tóm tắt

| Tầng | Trạng thái | Bằng chứng |
|---|---|---|
| Crawl (Extract) | ✅ Chạy được, ⚠️ chưa ổn định | 20/20 scope đã có listing; detail hay bị TopCV chặn (403/challenge) |
| Raw storage | ✅ Hoàn thành | 6 bảng + 2 view, 5.859 listing, 911 detail, 108 lỗi được ghi lại |
| Làm sạch (Transform) | ✅ Hoàn thành, ⚠️ còn lỗi chuẩn hoá kỹ năng | 806 dòng staging, 0 lỗi mapping |
| Data Warehouse (Load) | ✅ Hoàn thành | 806 fact, 657 tin, 383 công ty; 0 trùng grain, 0 fact mồ côi |
| Điều phối (Airflow) | ✅ Đã chạy E2E tự động, ⚠️ hiện đang tạm dừng | DAG chính chạy đủ 7/7 task thành công ngày 18/11 và 21/11 |
| Dashboard (Superset) | ✅ Hoạt động | 13/13 chart hiển thị (đã sửa 2 chart lỗi ngày 27/11) |
| Kiểm thử | ✅ Offline | 406 test, 0 lỗi, 13 bỏ qua (test tích hợp PostgreSQL) |

**Kết luận:** tất cả các tầng của luồng E2E đã được xây dựng và **đã chạy tự động trọn vẹn qua Airflow ít nhất 2 lần**. Hệ thống **chưa đạt mức “tự động hoàn chỉnh”**: phần crawl detail vẫn phụ thuộc thao tác thủ công vì TopCV chống bot, DAG đang tạm dừng, và dữ liệu DW đang trễ khoảng 2 ngày so với Raw.

---

## 2. Những phần đã làm được

### 2.1 Crawl (Extract)
- Crawler Selenium + chế độ `undetected-chromedriver` (tùy chọn), parser riêng cho trang listing và trang chi tiết.
- Cấu hình 20 scope (10 vị trí × Hà Nội / TP.HCM), hàng đợi scope và job (`market_ops.crawl_scope_queue`, `crawl_job_queue`) cho phép **chạy tiếp từ checkpoint** sau khi bị gián đoạn.
- Cổng truy cập host: khi gặp 403/429/captcha thì hệ thống **dừng, ghi lỗi và đặt thời gian chờ**, không bịa dữ liệu (`market_ops.host_access`, `host_backoff`).
- Số liệu: 165 lượt crawl; **163/163 trang listing tải thành công**; **20/20 scope đều có dữ liệu listing**.

### 2.2 Raw storage — `topcv_raw_storage.raw`
- 6 bảng chính: `crawl_runs`, `search_tasks`, `search_pages`, `job_discoveries`, `job_observations`, `crawl_errors` (thêm `job_search_matches` và 2 view phục vụ làm sạch).
- Lưu payload dạng **JSONB** kèm provenance (run, trang, thứ hạng, thời điểm chụp, `content_hash`, `capture_source`), chỉ ghi thêm (append-only) nên giữ được lịch sử.
- Số liệu: **5.859 dòng listing (834 tin duy nhất)**; **911 trang chi tiết (684 tin duy nhất, đạt 82% số tin listing)**; 108 lỗi crawl được ghi nhận theo loại.

### 2.3 Làm sạch — `staging.job_observations_clean` (45 cột)
- Các bộ làm sạch: lương (chuyển sang số VND/tháng, phân biệt thoả thuận / khoảng hở / ngoại tệ), kinh nghiệm (số năm + bucket), địa điểm (thành phố/quận, tin nhiều địa điểm), ngày đăng/hạn nộp, kỹ năng, phân loại vị trí, công ty.
- Giá trị không biết giữ là unknown/`-1` kèm cờ `*_known` và `quality_flags`, không tự suy đoán.
- Số liệu: **806 dòng, `cleaning_status = success` 100%, 0 lỗi mapping**.

### 2.4 Data Warehouse — `topcv_data_warehouse.market_dw`
- Star schema: **`fct_job_snapshot`** + 7 dimension (`dim_job_posting`, `dim_company`, `dim_position`, `dim_location`, `dim_skill`, `dim_experience`, `dim_date`) + 2 bridge (`bridge_job_location`, `bridge_job_skill`) cho quan hệ nhiều-nhiều.
- Grain của fact: 1 tin × 1 lần crawl `(posting_natural_key, crawl_run_id)`.
- Nạp tăng dần theo `raw_job_id`, mỗi batch chạy trong 1 transaction cùng `market_ops.refresh_checkpoint`, nên crash giữa chừng sẽ được rollback an toàn. Có kiểm tra schema contract.
- 16 view phục vụ BI (`overview`, `by_position`, `by_city`, `top_skills`, `coverage_freshness`, …).
- Số liệu: 806 fact · 657 tin · 383 công ty · 1.983 kỹ năng · 8.320 liên kết tin–kỹ năng · 881 liên kết tin–địa điểm. Kiểm tra chất lượng: **0 trùng grain, 0 fact thiếu dimension, 0 dòng staging chưa vào fact**.

### 2.5 Điều phối — Airflow 3.1.8 trên Docker
- DAG chính `topcv_market_pipeline` (19:00 Asia/Ho_Chi_Minh) gồm 7 task: `create_daily_batch → crawl_scopes → evaluate_data_readiness → refresh_warehouse → evaluate_quality → evaluate_pipeline_status → health_check`.
- 2 DAG phục hồi: `topcv_scopes_recovery` (crawl lại các scope đến hạn, 30 phút/lần) và `topcv_warehouse_recovery` (chỉ refresh DW).
- **Bằng chứng chạy tự động:** lượt chạy theo lịch ngày 18/11 và 21/11 hoàn thành đủ 7/7 task. Các batch ngày 14, 17, 18, 20, 21/11 đạt `COMPLETE` 20/20 scope. DAG phục hồi đã chạy hơn 80 lượt tự động.

### 2.6 Dashboard — Apache Superset (http://localhost:8090)
- Dashboard **“TopCV · Mẫu tin IT đã quan sát”** gồm 13 chart: số tin listing/detail, mẫu lương, tin có ngày đăng xác minh, phân bố theo vị trí và thành phố, độ phủ batch, độ mới dữ liệu, bảng chi tiết.
- Superset dùng user `market_reader` chỉ có quyền SELECT.
- Ngày 27/11: sửa lỗi 2 chart bar (“Duplicate column/metric labels”, sửa trong `scripts/market_superset_payload.py`). Sau khi sửa: 13/13 chart render, 0 lỗi trình duyệt.

---

## 3. Những phần chưa làm được / còn tồn đọng

| # | Vấn đề | Hiện trạng đo được | Ảnh hưởng tới mục tiêu “tự động hoàn chỉnh” |
|---|---|---|---|
| 1 | **Crawl detail chưa tự động ổn định** | TopCV trả 403/challenge (47 lỗi chặn/challenge). Từ 15/11 có 32 lượt crawl phải chạy tay bằng `crawl_uc.ps1` với `--allow-manual-verification` | Đây là nút thắt lớn nhất, vì Airflow chưa tự lấy đủ detail mỗi ngày |
| 2 | **Airflow đang tạm dừng** | Cả 3 DAG `is_paused = True`. Lượt 22/11 bị kẹt ở trạng thái `running` (2 task cuối chưa chạy) | Hiện không có lượt chạy tự động nào |
| 3 | **DW trễ so với Raw** | Raw có 106 detail mới (22–23/11, `raw_job_id` 1459–1564) chưa được nạp; checkpoint DW = 1458; `latest_snapshot` = 21/11 | Dashboard chưa có dữ liệu mới nhất |
| 4 | **Độ sâu crawl mỗi ngày còn nông** | Batch “COMPLETE” chỉ có 28 trang listing cho 20 scope (khoảng trang 1, do giới hạn `--max-navigations 4`). Số detail mỗi ngày từ 0 đến 25 (riêng 14/11 có 647) | “COMPLETE” nghĩa là đã thử đủ 20 scope, **không** có nghĩa là lấy hết tin |
| 5 | **Chuẩn hoá kỹ năng còn lỗi** | 220/1.983 kỹ năng bị tách sai tại dấu phẩy trong ngoặc, ví dụ `"Exception Handling)"`, `"PLC)"` | Top skills bị nhiễu nhẹ |
| 6 | **Phân loại vị trí chưa phủ hết** | 130/657 tin (20%) `unclassified`; 175 tin listing có vị trí NULL trên chart; Data Scientist chỉ có 2 tin | Phân tích theo vị trí bị thiếu |
| 7 | **Lương công khai thấp** | Chỉ 40,5% tin có mức lương đã biết (266/657), phần lớn ghi “Thoả thuận” | Do bản chất nguồn dữ liệu, không phải lỗi |
| 8 | **Raw: trạng thái run không được đóng** | 162/165 `crawl_runs` vẫn ở trạng thái `running` | Khó theo dõi vận hành ở tầng Raw |
| 9 | **Lineage listing thiếu** | 364/5.859 dòng `job_discoveries` (6%) không gắn `task_id/page_id` | Khó truy ngược nguồn cho một phần nhỏ dữ liệu |
| 10 | **Giám sát và cảnh báo** | Có task `health_check` nhưng chưa gửi cảnh báo (email/Slack); chưa chạy test tích hợp PostgreSQL | Lỗi chỉ được thấy khi mở Airflow |

---

## 4. Hướng dẫn demo cho giáo viên

### 4.1 Kiểm tra listing trong Raw — `docs/bao_cao/01_kiem_tra_raw.sql`
```powershell
& "C:\Program Files\PostgreSQL\18\bin\psql.exe" -h 127.0.0.1 -p 5432 -U topcv_raw_app -d topcv_raw_storage -f docs/bao_cao/01_kiem_tra_raw.sql
```
| Câu | Chứng minh điều gì | Kết quả hiện tại |
|---|---|---|
| A1 | Có dữ liệu ở đủ 6 bảng raw | 165 run / 163 trang / 5.859 listing / 911 detail / 108 lỗi |
| A2 | Đủ 20 scope đều có trang listing và có tin | 20 dòng, mỗi scope từ 2 đến 226 tin |
| A3 | Trang listing tải thành công, parse đúng số thẻ tin | 100% `success`, trung bình khoảng 34 tin/trang |
| A4 | Mẫu listing đã parse đúng trường (tiêu đề, công ty, lương, địa điểm, kinh nghiệm, URL) | 10 dòng mới nhất |
| A5–A6 | Toàn vẹn: không thiếu ID/URL/tiêu đề, không trùng | 0 / 0 / 0, 0 dòng trùng |
| A7 | Phễu listing → detail | 834 → 684 tin (82%) |
| A8–A9 | Detail theo ngày, payload JSONB thô | |
| A10 | Bị chặn thì ghi lỗi, không bịa dữ liệu | 8 loại lỗi |

### 4.2 Dữ liệu đã làm sạch trong DW — `docs/bao_cao/02_kiem_tra_dw.sql`
```powershell
& "C:\Program Files\PostgreSQL\18\bin\psql.exe" -h 127.0.0.1 -p 5432 -U topcv_local_pipeline -d topcv_data_warehouse -f docs/bao_cao/02_kiem_tra_dw.sql
```
| Câu | Nội dung |
|---|---|
| B1 | Số dòng staging, fact, 7 dim, 2 bridge |
| B2 | Dữ liệu sau làm sạch: lương thành số VND, kinh nghiệm thành số năm + bucket, thành phố và kỹ năng đã chuẩn hoá, kèm `quality_flags` |
| B3 | Cách đối chiếu trước/sau: lấy `raw_job_id` từ B2 rồi tra trong Raw |
| B4 | Truy vấn star schema: fact JOIN dim + bridge, mỗi tin một dòng (vị trí, công ty, lương, ngày đăng, thành phố, kỹ năng) |
| B5 | Kiểm tra chất lượng, tất cả bằng 0 |
| B6–B7 | Phân bố chất lượng, checkpoint tải tăng dần, lịch sử refresh |
| B8 | Các view phục vụ dashboard |

*Gợi ý:* có thể mở file trong pgAdmin hoặc DBeaver rồi chạy từng câu (F5) để giáo viên xem kết quả dạng bảng.

### 4.3 Dashboard
1. Mở http://localhost:8090/superset/dashboard/topcv-market/ (container `topcv-superset` đang chạy).
2. Ảnh chụp dự phòng: `docs/bao_cao/dashboard_2026-11-27.png`.
3. Mở Airflow tại http://localhost:8096 để cho xem DAG `topcv_market_pipeline` và lượt chạy 7/7 task xanh ngày 21/11.

---

## 5. Kế hoạch tiếp theo (theo ưu tiên)
1. Nạp 106 detail còn tồn vào DW (`python -m scripts.run_market_pipeline refresh`), đóng lượt DAG kẹt ngày 22/11, rồi bật lại `topcv_market_pipeline` và `topcv_warehouse_recovery`.
2. Ổn định crawl detail tự động: giãn nhịp request, chạy detail-first theo lô nhỏ trong DAG, theo dõi tỷ lệ 403.
3. Sửa bộ tách kỹ năng (không tách tại dấu phẩy nằm trong ngoặc), rồi reprocess `dim_skill`.
4. Mở rộng từ khoá/luật phân loại vị trí để giảm 20% tin unclassified; xem lại route của Data Scientist.
5. Cập nhật `run_status/finished_at` cho `raw.crawl_runs`; gắn lineage cho listing từ luồng job-queue.
6. Gửi cảnh báo khi `health_check` thất bại; chạy test tích hợp PostgreSQL trên DB test riêng.
