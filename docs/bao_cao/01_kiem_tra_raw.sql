-- =====================================================================
-- PHẦN A — KIỂM TRA DỮ LIỆU LISTING ĐÃ VÀO RAW ĐÚNG CHƯA
-- Database: topcv_raw_storage (PostgreSQL local, cổng 5432) — schema raw
-- Chạy:  psql -h 127.0.0.1 -p 5432 -U topcv_raw_app -d topcv_raw_storage -f docs/bao_cao/01_kiem_tra_raw.sql
-- =====================================================================

-- A1. Tổng quan 6 bảng raw (số bản ghi mỗi tầng)
SELECT 'crawl_runs'       AS bang, count(*) AS so_dong FROM raw.crawl_runs
UNION ALL SELECT 'search_tasks',     count(*) FROM raw.search_tasks
UNION ALL SELECT 'search_pages',     count(*) FROM raw.search_pages
UNION ALL SELECT 'job_discoveries',  count(*) FROM raw.job_discoveries
UNION ALL SELECT 'job_observations', count(*) FROM raw.job_observations
UNION ALL SELECT 'crawl_errors',     count(*) FROM raw.crawl_errors;

-- A2. Độ phủ 20 scope (10 vị trí x 2 thành phố): mỗi scope đã có trang listing + bao nhiêu tin
SELECT t.position_id, t.location_id,
       count(DISTINCT t.crawl_run_id)  AS so_lan_crawl,
       count(DISTINCT p.page_id)       AS so_trang_listing,
       count(DISTINCT d.source_job_id) AS so_tin_listing_duy_nhat,
       max(p.fetched_at)               AS lan_lay_gan_nhat
FROM raw.search_tasks t
LEFT JOIN raw.search_pages    p ON p.task_id = t.task_id
LEFT JOIN raw.job_discoveries d ON d.task_id = t.task_id
GROUP BY 1, 2
ORDER BY 1, 2;

-- A3. Trang listing: trạng thái tải trang và số tin trên mỗi trang (kiểm tra parse đúng)
SELECT fetch_status, http_status, count(*) AS so_trang,
       round(avg(listing_count), 1) AS tb_tin_moi_trang,
       min(fetched_at) AS tu, max(fetched_at) AS den
FROM raw.search_pages
GROUP BY 1, 2;

-- A4. Xem mẫu 10 tin listing mới nhất (các trường đã parse từ thẻ tin)
SELECT d.discovery_id, d.source_job_id,
       d.query_category_raw AS vi_tri_tim, d.query_city_raw AS thanh_pho_tim,
       d.search_page_no AS trang,
       coalesce(d.result_position, (d.listing_payload->>'result_position')::int) AS thu_hang,
       d.listing_payload->>'job_title'        AS tieu_de,
       d.listing_payload->>'company_name'     AS cong_ty,
       d.listing_payload->>'salary_raw'       AS luong_tho,
       d.listing_payload->>'location_raw'     AS dia_diem_tho,
       d.listing_payload->>'experience_raw'   AS kinh_nghiem_tho,
       d.job_url, d.discovered_at
FROM raw.job_discoveries d
ORDER BY d.discovery_id DESC
LIMIT 10;

-- A5. Kiểm tra tính toàn vẹn của listing (kỳ vọng: 3 cột đầu = 0).
--     Lưu ý: khong_gan_trang hiện ~364 dòng — listing ghi qua luồng job-queue (không qua search_task),
--     đây là điểm lineage còn thiếu, đã ghi trong báo cáo.
SELECT
  count(*) FILTER (WHERE source_job_id IS NULL OR source_job_id = '')                 AS thieu_job_id,
  count(*) FILTER (WHERE job_url IS NULL OR job_url NOT LIKE 'https://www.topcv.vn/%') AS url_sai,
  count(*) FILTER (WHERE coalesce(listing_payload->>'job_title','') = '')             AS thieu_tieu_de,
  count(*) FILTER (WHERE page_id IS NULL)                                             AS khong_gan_trang
FROM raw.job_discoveries;

-- A6. Trùng lặp: cùng 1 tin trong cùng 1 run + task + trang chỉ được ghi 1 lần (kỳ vọng 0 dòng)
SELECT crawl_run_id, task_id, page_id, source_job_id, count(*)
FROM raw.job_discoveries
GROUP BY 1, 2, 3, 4
HAVING count(*) > 1;

-- A7. Phễu listing -> detail: bao nhiêu tin listing đã có trang chi tiết (job_observations)
SELECT count(DISTINCT d.source_job_id) AS tin_listing,
       count(DISTINCT o.source_job_id) AS tin_da_co_detail,
       round(100.0 * count(DISTINCT o.source_job_id) / nullif(count(DISTINCT d.source_job_id), 0), 1) AS pct_co_detail
FROM raw.job_discoveries d
LEFT JOIN raw.job_observations o ON o.source_job_id = d.source_job_id;

-- A8. Trang chi tiết (detail) theo ngày snapshot
SELECT snapshot_date, count(*) AS so_detail, count(DISTINCT source_job_id) AS tin_duy_nhat,
       count(*) FILTER (WHERE fetch_status = 'success') AS thanh_cong
FROM raw.job_observations
GROUP BY 1
ORDER BY 1 DESC;

-- A9. Mẫu 5 bản ghi detail (payload JSONB thô, chưa làm sạch)
SELECT raw_job_id, source_job_id, snapshot_date,
       raw_payload->>'job_title_raw'    AS tieu_de,
       raw_payload->>'company_name_raw' AS cong_ty,
       raw_payload->>'salary_raw'       AS luong,
       raw_payload->>'location_raw'     AS dia_diem,
       raw_payload->>'experience_raw'   AS kinh_nghiem,
       raw_payload->>'skill_tags_raw'   AS ky_nang,
       content_hash, capture_source
FROM raw.job_observations
ORDER BY raw_job_id DESC
LIMIT 5;

-- A10. Lỗi crawl được ghi lại (bị chặn 403/429/captcha thì ghi lỗi, không bịa dữ liệu)
SELECT error_kind, stage, count(*) AS so_loi, max(occurred_at) AS gan_nhat
FROM raw.crawl_errors
GROUP BY 1, 2
ORDER BY 3 DESC;
