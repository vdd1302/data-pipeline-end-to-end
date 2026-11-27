-- =====================================================================
-- KIỂM TRA SỐ JOB LISTING CHƯA ĐƯỢC CRAWL DETAIL
-- Phần 1 chạy trên DB: topcv_data_warehouse (schema market_ops = hàng đợi crawl)
-- Phần 2 chạy trên DB: topcv_raw_storage   (schema raw = dữ liệu đã lưu)
-- =====================================================================

-- ===================== PHẦN 1: topcv_data_warehouse =====================

-- 1.1 Batch (ngày crawl) mới nhất mà crawl_uc.ps1 đang làm tiếp
SELECT batch_id, batch_date, expected_scopes, status, updated_at
FROM market_ops.crawl_batches
ORDER BY batch_date DESC
LIMIT 3;

-- 1.2 Tình trạng job trong batch mới nhất
--     detail_pending + detail_retry = CHƯA crawl detail (crawl_uc.ps1 -DetailOnly sẽ lấy tiếp)
--     detail_ok      = đã crawl xong trong batch này
--     detail_reused  = tin đã có detail từ ngày trước và thẻ listing không đổi -> KHÔNG crawl lại
--     superseded     = (chỉ ở batch cũ) phần tồn đã được batch mới hơn thay thế
SELECT q.status, count(*) AS so_job
FROM market_ops.crawl_job_queue q
WHERE q.batch_id = (SELECT batch_id FROM market_ops.crawl_batches ORDER BY batch_date DESC LIMIT 1)
GROUP BY q.status
ORDER BY so_job DESC;

-- 1.3 Con số tổng: còn bao nhiêu job chưa crawl trong batch mới nhất
SELECT count(*) FILTER (WHERE status IN ('detail_pending','detail_retry')) AS chua_crawl,
       count(*) FILTER (WHERE status = 'detail_ok')                         AS da_crawl,
       count(*) FILTER (WHERE status = 'detail_reused')                     AS dung_lai_detail_cu,
       count(*)                                                             AS tong_job_listing
FROM market_ops.crawl_job_queue
WHERE batch_id = (SELECT batch_id FROM market_ops.crawl_batches ORDER BY batch_date DESC LIMIT 1);

-- 1.4 Job chưa crawl chia theo scope (vị trí x thành phố)
SELECT s.position_id, s.location_id, count(DISTINCT q.source_job_id) AS chua_crawl
FROM market_ops.crawl_job_queue q
JOIN market_ops.crawl_job_scopes s
  ON s.batch_id = q.batch_id AND s.source_job_id = q.source_job_id
WHERE q.batch_id = (SELECT batch_id FROM market_ops.crawl_batches ORDER BY batch_date DESC LIMIT 1)
  AND q.status IN ('detail_pending','detail_retry')
GROUP BY 1, 2
ORDER BY 3 DESC;

-- 1.5 Tình trạng 20 scope trong batch mới nhất (pending = scope chưa được lấy listing)
SELECT position_id, location_id, status, listing_cursor, details_committed, failure_count
FROM market_ops.crawl_scope_queue
WHERE batch_id = (SELECT batch_id FROM market_ops.crawl_batches ORDER BY batch_date DESC LIMIT 1)
ORDER BY scope_order;

-- ===================== PHẦN 2: topcv_raw_storage =====================
-- (Chạy riêng phần này khi kết nối vào DB topcv_raw_storage)

-- 2.1 Toàn bộ lịch sử: tin đã thấy ở listing nhưng CHƯA BAO GIỜ có detail trong Raw
-- SELECT count(DISTINCT d.source_job_id) AS listing_chua_co_detail
-- FROM raw.job_discoveries d
-- WHERE NOT EXISTS (SELECT 1 FROM raw.job_observations o WHERE o.source_job_id = d.source_job_id);
