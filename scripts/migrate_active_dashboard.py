"""Thêm lớp "tin đang tuyển" cho dashboard, có kiểm chứng không ảnh hưởng thứ khác.

    python -m scripts.migrate_active_dashboard            # chạy thử: làm hết rồi ROLLBACK
    python -m scripts.migrate_active_dashboard --apply    # chạy thật: chỉ COMMIT khi mọi đối chiếu khớp

Trong MỘT transaction (giữ khoá refresh):
  1. Chụp "trước": kết quả từng view của market_dw và từng bảng market_dw/market_ops.
  2. Chạy lại sql/market_data_readiness.sql (idempotent): tạo view active_published_jobs,
     active_listings và thêm 6 cột vào CUỐI collection_overview.
  3. Đối chiếu: mọi view cũ trả về đúng như trước (collection_overview so các cột cũ),
     không bảng nào đổi, market_reader đọc được view mới. Lệch -> ROLLBACK.
  4. In các con số "tin đang tuyển" để đối chiếu với dashboard.
"""
import argparse
import json
import sys
from collections import Counter

from psycopg import sql

from src.raw_storage.db import PROJECT_ROOT
from src.market_pipeline.warehouse import target_connection

REFRESH_LOCK = 72042701
NEW_VIEWS = ('active_published_jobs', 'active_listings', 'active_latest_jobs', 'active_top_skills')
NEW_OVERVIEW_COLUMNS = ('active_listing_jobs', 'active_jobs', 'active_salary_known_count',
                        'active_posted_date_verified_count', 'active_listing_only_fraction', 'expired_jobs')


class DryRun(Exception):
    """Ném ra ở cuối chế độ chạy thử để transaction tự ROLLBACK."""


def hashes(conn, schema, relation, minus=()):
    expr = sql.SQL('to_jsonb(t)')
    for column in minus:
        expr = sql.SQL('({} - {})').format(expr, sql.Literal(column))
    return Counter(r['h'] for r in conn.execute(sql.SQL('SELECT md5(({})::text) AS h FROM {}.{} t').format(
        expr, sql.Identifier(schema), sql.Identifier(relation))))


def relations(conn, kind):
    query = ("SELECT schemaname AS s, viewname AS n FROM pg_views WHERE schemaname='market_dw'" if kind == 'view' else
             "SELECT table_schema AS s, table_name AS n FROM information_schema.tables "
             "WHERE table_schema IN ('market_dw','market_ops') AND table_type='BASE TABLE'")
    return sorted((r['s'], r['n']) for r in conn.execute(query))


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
            old_views = [v for v in relations(conn, 'view') if v[1] not in NEW_VIEWS]
            tables = relations(conn, 'table')
            before_views = {v: hashes(conn, *v, minus=NEW_OVERVIEW_COLUMNS) for v in old_views}
            before_tables = {t: hashes(conn, *t) for t in tables}

            conn.execute((PROJECT_ROOT / 'sql/market_data_readiness.sql').read_text(encoding='utf-8'))

            problems = [f'View đổi kết quả: {v[1]}' for v in old_views
                        if hashes(conn, *v, minus=NEW_OVERVIEW_COLUMNS) != before_views[v]]
            problems += [f'Bảng thay đổi: {t[0]}.{t[1]}' for t in tables if hashes(conn, *t) != before_tables[t]]
            for view in NEW_VIEWS:
                if not conn.execute("SELECT has_table_privilege('market_reader', %s, 'SELECT') AS ok",
                                    ('market_dw.' + view,)).fetchone()['ok']:
                    problems.append('market_reader chưa đọc được ' + view)
            if problems:
                raise RuntimeError('Đối chiếu thất bại, ROLLBACK: ' + '; '.join(problems))

            overview = conn.execute('SELECT * FROM market_dw.collection_overview').fetchone()
            report['before_vs_active'] = {
                'tin_listing': [overview['observed_jobs'], overview['active_listing_jobs']],
                'tin_co_detail': [overview['unique_observed_postings'], overview['active_jobs']],
                'mau_luong': [overview['salary_known_count'], overview['active_salary_known_count']],
                'tin_co_ngay_dang': [overview['posted_date_verified_count'], overview['active_posted_date_verified_count']],
                'ty_le_listing_chua_co_detail': [round(float(overview['listing_only_fraction'] or 0), 4),
                                                 round(float(overview['active_listing_only_fraction'] or 0), 4)],
                'tin_het_han': overview['expired_jobs'],
            }
            report['verification'] = {'old_views_identical': len(old_views), 'tables_identical': len(tables),
                                      'market_reader_can_read_new_views': True}
            if not args.apply:
                report['status'] = 'DRY_RUN_OK_ROLLED_BACK'
                raise DryRun()
            report['status'] = 'APPLIED'
    except DryRun:
        pass
    finally:
        conn.close()
    print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
