"""Thu gọn market_dw.fct_job_snapshot (51 -> 39 cột) với kiểm chứng không mất dữ liệu.

    python -m scripts.migrate_slim_fact            # chạy thử: làm hết rồi ROLLBACK
    python -m scripts.migrate_slim_fact --apply    # chạy thật: chỉ COMMIT khi mọi đối chiếu khớp

Mọi bước nằm trong MỘT transaction:
  1. Khoá cùng advisory lock với refresh -> không có refresh nào chạy song song.
  2. Chụp "trước": từng dòng của bảng fact và của mọi view trong market_dw (băm md5).
  3. Chạy sql/migrations/20261127_slim_fct_job_snapshot.sql.
  4. Chụp "sau" và đối chiếu:
       a. view job_snapshot_full == bảng fact cũ (đủ 51 cột) cho từng dòng;
       b. 39 cột còn lại của fact giữ nguyên giá trị;
       c. mọi view cũ trả về đúng các dòng như trước;
       d. các bảng dimension/bridge không đổi.
     Ngoại lệ duy nhất được phép: content_changed_flag (trước luôn false vì chưa từng
     được tính, nay được tính từ content_hash) -> chỉ báo cáo số dòng thay đổi.
  5. Lệch bất kỳ điều gì -> raise -> PostgreSQL ROLLBACK, DB y như cũ.
"""
import argparse
import json
import sys
from collections import Counter

from psycopg import sql

from src.raw_storage.db import PROJECT_ROOT
from src.market_pipeline.warehouse import target_connection

MIGRATION = PROJECT_ROOT / 'sql/migrations/20261127_slim_fct_job_snapshot.sql'
DROPPED = ('posting_count', 'is_new', 'is_continuing', 'is_reappeared', 'lifecycle_status',
           'content_changed_flag', 'canonical_job_url', 'job_title', 'job_level',
           'experience_bucket', 'posted_date_label', 'deadline_date_label')
UNCHANGED_TABLES = ('dim_job_posting', 'dim_date', 'dim_position', 'dim_company', 'dim_experience',
                    'dim_location', 'dim_skill', 'bridge_job_location', 'bridge_job_skill')
REFRESH_LOCK = 72042701  # cùng khoá với warehouse.refresh()


class DryRun(Exception):
    """Ném ra ở cuối chế độ chạy thử để transaction tự ROLLBACK."""


def row_hashes(conn, relation, minus=()):
    """Multiset md5 của từng dòng (bỏ các cột trong `minus`), không phụ thuộc thứ tự dòng."""
    expr = sql.SQL('to_jsonb(t)')
    for column in minus:
        expr = sql.SQL('({} - {})').format(expr, sql.Literal(column))
    query = sql.SQL('SELECT md5(({})::text) AS h FROM market_dw.{} t').format(expr, sql.Identifier(relation))
    return Counter(r['h'] for r in conn.execute(query))


def fact_columns(conn):
    return [r['column_name'] for r in conn.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema='market_dw' "
        "AND table_name='fct_job_snapshot' ORDER BY ordinal_position")]


def views(conn):
    return sorted(r['viewname'] for r in conn.execute(
        "SELECT viewname FROM pg_views WHERE schemaname='market_dw'"))


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--apply', action='store_true', help='COMMIT khi mọi đối chiếu khớp (mặc định: chạy thử)')
    args = parser.parse_args()
    report = {'mode': 'apply' if args.apply else 'dry-run'}
    conn = target_connection()
    try:
        if conn.info.dbname not in ('topcv_data_warehouse', 'market', 'market_integration_test'):
            raise SystemExit('Từ chối chạy trên database lạ: ' + conn.info.dbname)
        with conn.transaction():
            conn.execute('SELECT pg_advisory_xact_lock(%s)', (REFRESH_LOCK,))
            before_cols = fact_columns(conn)
            if 'posting_count' not in before_cols:
                report['status'] = 'ALREADY_MIGRATED'
                report['fact_columns'] = len(before_cols)
                print(json.dumps(report, ensure_ascii=False, indent=2))
                return 0
            if set(DROPPED) - set(before_cols):
                raise RuntimeError('Schema fact không như mong đợi, thiếu: ' + str(set(DROPPED) - set(before_cols)))

            # ---- 2. Chụp TRƯỚC ----
            old_views = views(conn)
            before = {
                'fact_full': row_hashes(conn, 'fct_job_snapshot', ['content_changed_flag']),
                'fact_kept': row_hashes(conn, 'fct_job_snapshot', DROPPED),
                'views': {v: row_hashes(conn, v, ['content_changed_flag']) for v in old_views},
                'tables': {t: row_hashes(conn, t) for t in UNCHANGED_TABLES},
            }
            report['before'] = {'fact_rows': sum(before['fact_full'].values()), 'fact_columns': len(before_cols),
                                'views_checked': len(old_views)}

            # ---- 3. Migration ----
            conn.execute(MIGRATION.read_text(encoding='utf-8'))

            # ---- 4. Chụp SAU và đối chiếu ----
            after_cols = fact_columns(conn)
            problems = []
            if row_hashes(conn, 'job_snapshot_full', ['content_changed_flag']) != before['fact_full']:
                problems.append('job_snapshot_full KHÔNG tái tạo đúng bảng fact cũ')
            if row_hashes(conn, 'fct_job_snapshot') != before['fact_kept']:
                problems.append('Giá trị các cột còn lại của fact bị thay đổi')
            for view in old_views:
                if row_hashes(conn, view, ['content_changed_flag']) != before['views'][view]:
                    problems.append('View thay đổi kết quả: ' + view)
            for table in UNCHANGED_TABLES:
                if row_hashes(conn, table) != before['tables'][table]:
                    problems.append('Bảng thay đổi: ' + table)
            if problems:
                raise RuntimeError('Đối chiếu thất bại, ROLLBACK: ' + '; '.join(problems))

            changed = conn.execute('SELECT count(*) AS n FROM market_dw.job_snapshot_full '
                                   'WHERE content_changed_flag').fetchone()['n']
            report['after'] = {'fact_rows': conn.execute('SELECT count(*) AS n FROM market_dw.fct_job_snapshot').fetchone()['n'],
                               'fact_columns': len(after_cols), 'dropped_columns': list(DROPPED),
                               'new_view': 'market_dw.job_snapshot_full'}
            report['verification'] = {
                'job_snapshot_full_equals_old_fact': True,
                'kept_fact_values_identical': True,
                'old_views_identical': len(old_views),
                'dimension_and_bridge_tables_identical': len(UNCHANGED_TABLES),
                'content_changed_flag_now_true_rows': changed,
            }
            if not args.apply:
                report['status'] = 'DRY_RUN_OK_ROLLED_BACK'
                raise DryRun()
            report['status'] = 'APPLIED'
    except DryRun:
        pass
    finally:
        conn.close()
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
