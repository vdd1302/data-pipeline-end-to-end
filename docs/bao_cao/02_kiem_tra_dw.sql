-- =====================================================================
-- PHẦN B — DỮ LIỆU ĐÃ LÀM SẠCH TRONG DATA WAREHOUSE
-- Database: topcv_data_warehouse (PostgreSQL local, cổng 5432)
-- Luồng: staging (45 cột đã làm sạch) -> market_dw (1 fact + 7 dim + 2 bridge) -> view cho Superset
-- Chạy:  psql -h 127.0.0.1 -p 5432 -U topcv_local_pipeline -d topcv_data_warehouse -f docs/bao_cao/02_kiem_tra_dw.sql
-- =====================================================================

-- B1. Số dòng các bảng staging + star schema
SELECT 'staging.job_observations_clean' AS bang, count(*) AS so_dong FROM staging.job_observations_clean
UNION ALL SELECT 'fct_job_snapshot (FACT)',   count(*) FROM market_dw.fct_job_snapshot
UNION ALL SELECT 'dim_job_posting',           count(*) FROM market_dw.dim_job_posting
UNION ALL SELECT 'dim_company',               count(*) FROM market_dw.dim_company
UNION ALL SELECT 'dim_position',              count(*) FROM market_dw.dim_position
UNION ALL SELECT 'dim_location',              count(*) FROM market_dw.dim_location
UNION ALL SELECT 'dim_skill',                 count(*) FROM market_dw.dim_skill
UNION ALL SELECT 'dim_experience',            count(*) FROM market_dw.dim_experience
UNION ALL SELECT 'dim_date',                  count(*) FROM market_dw.dim_date
UNION ALL SELECT 'bridge_job_location',       count(*) FROM market_dw.bridge_job_location
UNION ALL SELECT 'bridge_job_skill',          count(*) FROM market_dw.bridge_job_skill
UNION ALL SELECT 'market_ops.mapping_errors', count(*) FROM market_ops.mapping_errors;

-- B2. Dữ liệu đã làm sạch ở staging: lương -> số VND/tháng, kinh nghiệm -> số năm + bucket,
--     thành phố chuẩn hoá, kỹ năng chuẩn hoá, cờ chất lượng
SELECT s.raw_job_id, s.job_title_clean, s.position_name, s.company_name_clean,
       s.city_clean, s.salary_min_vnd, s.salary_max_vnd, s.salary_midpoint_vnd,
       s.salary_negotiable_flag, s.experience_min_years, s.experience_max_years,
       s.experience_bucket, s.posted_date, s.deadline_date, s.skills_clean,
       s.cleaning_status, s.quality_flags
FROM staging.job_observations_clean s
ORDER BY s.raw_job_id DESC
LIMIT 10;

-- B3. Đối chiếu TRƯỚC (raw) và SAU (staging) làm sạch cho cùng 1 tin.
--     Raw nằm ở DB khác nên chạy riêng câu dưới trong topcv_raw_storage với cùng raw_job_id:
--     SELECT raw_job_id, raw_payload->>'salary_raw', raw_payload->>'experience_raw', raw_payload->>'location_raw'
--     FROM raw.job_observations WHERE raw_job_id = <raw_job_id lấy từ B2>;

-- B4. Truy vấn star schema: fact JOIN các dimension + bridge (một tin = một dòng)
SELECT f.raw_job_id, f.snapshot_date,
       p.position_name, p.role_family,
       c.company_name, c.company_size,
       e.experience_bucket,
       f.salary_label, f.salary_midpoint_vnd, f.salary_midpoint_known,
       dp.full_date AS ngay_dang, dl.full_date AS han_nop,
       (SELECT string_agg(DISTINCT l.city, ', ')
          FROM market_dw.bridge_job_location bl
          JOIN market_dw.dim_location l USING (location_key)
         WHERE bl.posting_natural_key = f.posting_natural_key AND bl.crawl_run_id = f.crawl_run_id) AS thanh_pho,
       (SELECT string_agg(sk.skill_name, ', ' ORDER BY sk.skill_name)
          FROM market_dw.bridge_job_skill bs
          JOIN market_dw.dim_skill sk USING (skill_key)
         WHERE bs.posting_natural_key = f.posting_natural_key AND bs.crawl_run_id = f.crawl_run_id) AS ky_nang
FROM market_dw.fct_job_snapshot f
JOIN market_dw.dim_position   p  ON p.position_id    = f.position_id
JOIN market_dw.dim_company    c  ON c.company_key    = f.company_key
JOIN market_dw.dim_experience e  ON e.experience_key = f.experience_key
LEFT JOIN market_dw.dim_date  dp ON dp.date_key      = f.posted_date_key
LEFT JOIN market_dw.dim_date  dl ON dl.date_key      = f.deadline_date_key
ORDER BY f.raw_job_id DESC
LIMIT 10;

-- B5. Kiểm tra chất lượng (kỳ vọng: tất cả = 0)
SELECT
  (SELECT count(*) FROM (SELECT posting_natural_key, crawl_run_id FROM market_dw.fct_job_snapshot
                         GROUP BY 1, 2 HAVING count(*) > 1) x)                                        AS trung_grain_fact,
  (SELECT count(*) FROM market_dw.fct_job_snapshot f
     LEFT JOIN market_dw.dim_company c ON c.company_key = f.company_key WHERE c.company_key IS NULL)    AS fact_thieu_company,
  (SELECT count(*) FROM market_dw.fct_job_snapshot f
     LEFT JOIN market_dw.dim_position p ON p.position_id = f.position_id WHERE p.position_id IS NULL)  AS fact_thieu_position,
  (SELECT count(*) FROM staging.job_observations_clean s
     LEFT JOIN market_dw.fct_job_snapshot f USING (raw_job_id) WHERE f.raw_job_id IS NULL)             AS staging_chua_vao_fact,
  (SELECT count(*) FROM market_ops.mapping_errors)                                                     AS loi_mapping;

-- B6. Phân bố chất lượng làm sạch (phân loại vị trí, trạng thái lương)
SELECT * FROM market_dw.data_quality ORDER BY job_count DESC;

-- B7. Tiến độ ETL: checkpoint tải tăng dần (raw_job_id cuối đã nạp) và các lần refresh gần nhất
SELECT * FROM market_ops.refresh_checkpoint;
SELECT * FROM market_ops.refresh_log ORDER BY refresh_id DESC LIMIT 5;

-- B8. Các view phục vụ dashboard Superset
SELECT * FROM market_dw.overview;
SELECT * FROM market_dw.by_position ORDER BY job_count DESC;
SELECT * FROM market_dw.by_city ORDER BY job_count DESC LIMIT 10;
SELECT * FROM market_dw.top_skills ORDER BY job_count DESC LIMIT 15;
SELECT batch_date, batch_state, attempted_scopes, complete_scopes, coverage_complete,
       listing_pages_committed, details_committed
FROM market_dw.coverage_freshness ORDER BY batch_date DESC LIMIT 7;
