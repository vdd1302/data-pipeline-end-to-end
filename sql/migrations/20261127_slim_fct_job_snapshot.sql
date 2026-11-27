-- =============================================================================
-- MIGRATION 2026-11-27: thu gọn bảng fact market_dw.fct_job_snapshot (51 -> 39 cột)
--
-- KHÔNG chạy file này trực tiếp bằng psql. Hãy chạy:
--     python -m scripts.migrate_slim_fact            (chạy thử, tự ROLLBACK)
--     python -m scripts.migrate_slim_fact --apply    (chạy thật, chỉ COMMIT khi đối chiếu khớp)
-- Script sẽ chụp dữ liệu mọi view trước/sau trong CÙNG một transaction và so sánh.
--
-- Bỏ 12 cột không mang thông tin riêng:
--   * 6 cột hằng số / chưa từng được tính:
--       posting_count (luôn 1), is_new, is_continuing, is_reappeared (luôn false),
--       lifecycle_status (luôn 'unknown'), content_changed_flag (luôn false - lỗi)
--   * 6 cột trùng với dimension (giá trị giống hệt 100%):
--       canonical_job_url, job_title, job_level   -> dim_job_posting (qua posting_key)
--       experience_bucket                         -> dim_experience  (qua experience_key)
--       posted_date_label, deadline_date_label    -> dim_date        (qua *_date_key)
--
-- Nguyên tắc "không đổi gì phía sau":
--   Các view là hợp đồng BI (Superset đọc view, không đọc bảng). View mới
--   market_dw.job_snapshot_full dựng lại ĐÚNG 51 cột cũ, cùng tên, cùng thứ tự,
--   cùng kiểu. Hai view jobs và published_jobs chỉ đổi nguồn FROM sang view này,
--   nên mọi view phụ thuộc (latest_jobs, overview, by_position, ...) và dashboard
--   giữ nguyên. CREATE OR REPLACE VIEW không xoá view nên quyền GRANT được giữ.
--
-- Lịch sử theo từng lần crawl của title/level/url/kinh nghiệm/ngày vẫn còn đủ ở
-- staging.job_observations_clean (một dòng cho mỗi raw_job_id).
-- =============================================================================

-- 1) View dựng lại đầy đủ 51 cột như bảng fact cũ (đúng thứ tự cột cũ).
CREATE OR REPLACE VIEW market_dw.job_snapshot_full AS
SELECT f.posting_natural_key, f.crawl_run_id, f.raw_job_id, f.source_job_id,
       jp.canonical_job_url,
       f.snapshot_date, f.scraped_at, f.posting_key, f.snapshot_date_key,
       f.posted_date_key, f.deadline_date_key, f.position_id, f.company_key, f.experience_key,
       f.position_status,
       jp.job_title, jp.job_level,
       f.job_description, f.job_requirements, f.benefits,
       1 AS posting_count,
       f.salary_min_vnd, f.salary_max_vnd, f.salary_midpoint_vnd,
       f.salary_min_known, f.salary_max_known, f.salary_midpoint_known,
       f.salary_disclosed_flag, f.salary_negotiable_flag, f.salary_status,
       f.salary_currency, f.salary_period, f.salary_label,
       f.experience_min_years, f.experience_max_years, f.experience_min_known, f.experience_max_known,
       e.experience_bucket,
       CASE WHEN f.posted_date_key = -1 THEN 'Chưa công bố'
            ELSE to_char(pd.full_date, 'YYYY-MM-DD') END AS posted_date_label,
       CASE WHEN f.deadline_date_key = -1 THEN 'Chưa công bố'
            ELSE to_char(dd.full_date, 'YYYY-MM-DD') END AS deadline_date_label,
       -- Một lần crawl không chứng minh tin mới/tiếp tục/xuất hiện lại.
       false AS is_new, false AS is_continuing, false AS is_reappeared,
       -- Nội dung đổi so với lần quan sát trước của cùng tin (trước đây luôn false do không được tính).
       COALESCE(f.content_hash <> lag(f.content_hash) OVER (
                    PARTITION BY f.posting_natural_key ORDER BY f.scraped_at, f.raw_job_id), false)
           AS content_changed_flag,
       f.observation_method, f.is_temporal_eligible, f.cleaning_status, f.quality_flags,
       f.content_hash, f.cleaning_version,
       'unknown'::text AS lifecycle_status
FROM market_dw.fct_job_snapshot f
JOIN market_dw.dim_job_posting jp ON jp.posting_key = f.posting_key
JOIN market_dw.dim_experience e   ON e.experience_key = f.experience_key
JOIN market_dw.dim_date pd        ON pd.date_key = f.posted_date_key
JOIN market_dw.dim_date dd        ON dd.date_key = f.deadline_date_key;

-- 2) jobs: giữ nguyên danh sách cột, chỉ đổi nguồn sang job_snapshot_full.
CREATE OR REPLACE VIEW market_dw.jobs AS
SELECT f.posting_natural_key, f.crawl_run_id, f.raw_job_id, f.source_job_id, f.canonical_job_url, f.snapshot_date, f.scraped_at, f.posting_key, f.snapshot_date_key, f.posted_date_key, f.deadline_date_key, f.position_id, f.company_key, f.experience_key, f.position_status, f.job_title, f.job_level, f.job_description, f.job_requirements, f.benefits, f.posting_count, f.salary_min_vnd, f.salary_max_vnd, f.salary_midpoint_vnd, f.salary_min_known, f.salary_max_known, f.salary_midpoint_known, f.salary_disclosed_flag, f.salary_negotiable_flag, f.salary_status, f.salary_currency, f.salary_period, f.salary_label, f.experience_min_years, f.experience_max_years, f.experience_min_known, f.experience_max_known, f.experience_bucket, f.posted_date_label, f.deadline_date_label, f.is_new, f.is_continuing, f.is_reappeared, f.content_changed_flag, f.observation_method, f.is_temporal_eligible, f.cleaning_status, f.quality_flags, f.content_hash, f.cleaning_version, p.position_name, p.in_scope, c.company_name, c.company_size, c.industry,
       COALESCE(l.cities,'Chưa xác định') AS cities,
       COALESCE(l.locations,'Chưa xác định') AS locations,
       COALESCE(s.skills,'Chưa công bố') AS skills,
       f.lifecycle_status
FROM market_dw.job_snapshot_full f
JOIN market_dw.dim_position p USING (position_id)
JOIN market_dw.dim_company c USING (company_key)
LEFT JOIN LATERAL (
    SELECT string_agg(DISTINCT d.city, ', ' ORDER BY d.city) AS cities,
           string_agg(DISTINCT d.location_name, '; ' ORDER BY d.location_name) AS locations
    FROM market_dw.bridge_job_location b JOIN market_dw.dim_location d USING (location_key)
    WHERE b.posting_natural_key=f.posting_natural_key AND b.crawl_run_id=f.crawl_run_id
) l ON TRUE
LEFT JOIN LATERAL (
    SELECT string_agg(d.skill_name, ', ' ORDER BY d.skill_name) AS skills
    FROM market_dw.bridge_job_skill b JOIN market_dw.dim_skill d USING (skill_key)
    WHERE b.posting_natural_key=f.posting_natural_key AND b.crawl_run_id=f.crawl_run_id
) s ON TRUE;

-- 3) published_jobs: f.* bây giờ là 51 cột của job_snapshot_full (giống hệt trước).
CREATE OR REPLACE VIEW market_dw.published_jobs AS
SELECT f.*,a.record_level,'UNKNOWN'::text AS observed_lifecycle_status
FROM market_dw.job_snapshot_full f
JOIN market_ops.raw_ingest_accounting a ON a.raw_job_id=f.raw_job_id
    AND a.cleaning_version=f.cleaning_version AND a.disposition='LOADED' AND a.publication_ready
JOIN market_ops.publication_state p ON p.id=1 AND p.cleaning_version=a.cleaning_version;

DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM pg_roles WHERE rolname='market_reader') THEN
        GRANT SELECT ON market_dw.job_snapshot_full TO market_reader;
    END IF;
END $$;

-- 4) Bỏ cột. Không dùng CASCADE: nếu còn object nào phụ thuộc, PostgreSQL báo lỗi
--    và toàn bộ transaction được rollback (lưới an toàn).
ALTER TABLE market_dw.fct_job_snapshot
    DROP COLUMN posting_count,
    DROP COLUMN is_new,
    DROP COLUMN is_continuing,
    DROP COLUMN is_reappeared,
    DROP COLUMN lifecycle_status,
    DROP COLUMN content_changed_flag,
    DROP COLUMN canonical_job_url,
    DROP COLUMN job_title,
    DROP COLUMN job_level,
    DROP COLUMN experience_bucket,
    DROP COLUMN posted_date_label,
    DROP COLUMN deadline_date_label;
