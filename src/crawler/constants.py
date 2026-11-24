"""Chứa các hằng số của module crawler"""
from dataclasses import fields
from pathlib import Path
# lấy tên các trường của payload Raw để dựng RAW_PAYLOAD_FIELDS tự động
from src.raw_storage.contracts import RawJobPayload


# Đường dẫn``
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "crawl.yaml"

# Nguồn và công cụ
SOURCE_ID = "topcv"
SOURCE_METHOD = "selenium_ui"
BROWSER_NAME = "chrome"
QUERY_STRATEGY = "cross_product"
TOPCV_HOSTS = frozenset({"topcv.vn", "www.topcv.vn"})
COLLECTION_STAGES = frozenset({"listing", "detail"})

# Cách xử lý sự cố & antibot
CHALLENGE_ACTIONS = frozenset({"stop_and_log", "pause_for_manual_verification"})
STOP_ACTIONS = frozenset({"stop_and_log", "checkpoint_and_stop"})
RETRY_REASONS = frozenset({"navigation_timeout", "transient_navigation_error"})
LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})

# Trạng thái & giai đoạn lỗi
RUN_TERMINAL_STATUSES = frozenset({"success", "partial", "failed", "blocked", "interrupted"})
TASK_TERMINAL_STATUSES = RUN_TERMINAL_STATUSES | {"skipped"}
PAGE_FETCH_STATUSES = frozenset({"success", "failed", "blocked"})
ERROR_STAGES = frozenset({
    "discovery", "fetch", "parse", "load", "navigate_search", "parse_listing",
    "open_detail", "parse_detail", "persist", "checkpoint", "scheduler",
})

# Hợp đồng dữ liệu hiện tại; không tạo thêm một bản sao của RawJobPayload.
IDENTITY_FIELDS = ("source_job_id", "job_url")
RAW_PAYLOAD_FIELDS = frozenset(field.name for field in fields(RawJobPayload))
REQUIRED_DETAIL_FIELDS = frozenset({
    "job_title_raw", "company_name_raw", "location_raw",
    "job_description_raw", "job_requirements_raw",
})

# Nhận metadata mà RawIngestion thực sự sinh/lưu ngoài raw_payload.
GENERATED_FIELDS = frozenset({
    "source_code", "crawl_run_id", "snapshot_date", "scraped_at",
    "content_hash", "fetch_status", "parser_version",
})
