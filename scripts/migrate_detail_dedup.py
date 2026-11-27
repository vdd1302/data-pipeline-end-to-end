"""Bật cơ chế chống crawl detail lặp giữa các ngày trên DB đang chạy, có kiểm chứng.

    python -m scripts.migrate_detail_dedup            # chạy thử: làm hết rồi ROLLBACK
    python -m scripts.migrate_detail_dedup --apply    # chạy thật: chỉ COMMIT khi mọi đối chiếu khớp

Mọi bước nằm trong MỘT transaction, giữ khoá crawl (không crawler nào chạy song song):
  1. Chụp "trước": từng dòng của crawl_job_queue / crawl_scope_queue / crawl_batches,
     và băm toàn bộ bảng market_dw + staging (để chứng minh DW không bị đụng tới).
  2. Chạy lại sql/market_crawl_coordination.sql: thêm trạng thái 'detail_reused',
     'superseded' vào CHECK (idempotent) và index tra cứu theo job.
  3. supersede_older_batches(ngày của batch mới nhất): job còn chờ detail và scope còn
     việc ở các batch CŨ -> 'superseded'.
  4. Đối chiếu: chỉ đúng các dòng đó đổi, chỉ đúng các cột trạng thái; batch mới nhất
     không đổi; DW + staging giống hệt. Lệch bất kỳ -> ROLLBACK.
  5. Mô phỏng (chỉ đọc): nếu quy tắc mới đã áp dụng cho batch 21/11 và 22/11 thì
     bao nhiêu job phải crawl detail, bao nhiêu được dùng lại.
"""
import argparse
import json
import sys
from collections import Counter

from psycopg import sql

from src.raw_storage.db import PROJECT_ROOT
from src.market_pipeline import coordination as C
from src.market_pipeline.job_queue import listing_card_hash
from src.market_pipeline.warehouse import target_connection

CRAWL_LOCK = 72042702  # cùng khoá với crawl.run_queue
JOB_STATUS_COLUMNS = {'status', 'last_error_class', 'updated_at'}
SCOPE_STATUS_COLUMNS = {'status', 'work_remaining', 'last_error_class', 'updated_at'}


class DryRun(Exception):
    """Ném ra ở cuối chế độ chạy thử để transaction tự ROLLBACK."""


def rows(conn, table, key):
    return {tuple(str(r[k]) for k in key): dict(r) for r in conn.execute(
        sql.SQL('SELECT * FROM market_ops.{}').format(sql.Identifier(table)))}


def table_hashes(conn):
    tables = [(r['table_schema'], r['table_name']) for r in conn.execute(
        "SELECT table_schema,table_name FROM information_schema.tables "
        "WHERE table_schema IN ('market_dw','staging') AND table_type='BASE TABLE' ORDER BY 1,2")]
    return {f'{s}.{t}': Counter(r['h'] for r in conn.execute(
        sql.SQL('SELECT md5(to_jsonb(x)::text) AS h FROM {}.{} x').format(sql.Identifier(s), sql.Identifier(t))))
        for s, t in tables}


def diff(before, after, allowed_columns):
    """Return {key: changed columns}; raise if rows appear/disappear."""
    if set(before) != set(after):
        raise RuntimeError('Số dòng hàng đợi thay đổi')
    changed = {}
    for key, old in before.items():
        cols = {c for c in old if old[c] != after[key][c]}
        if cols:
            changed[key] = cols
            if cols - allowed_columns:
                raise RuntimeError(f'Cột ngoài dự kiến bị đổi ở {key}: {sorted(cols - allowed_columns)}')
    return changed


def simulate(conn, batch_date):
    """How many jobs of that batch would need a detail under the new rule (read-only)."""
    batch = conn.execute('SELECT batch_id,created_at FROM market_ops.crawl_batches WHERE batch_date=%s',
                         (batch_date,)).fetchone()
    if not batch:
        return None
    jobs = conn.execute('''SELECT DISTINCT ON(q.source_job_id) q.source_job_id,l.listing_payload
        FROM market_ops.crawl_job_queue q JOIN market_ops.crawl_job_scopes l USING(batch_id,source_job_id)
        WHERE q.batch_id=%s ORDER BY q.source_job_id,l.source_discovery_id''', (batch['batch_id'],)).fetchall()
    result = Counter()
    for job in jobs:
        previous = conn.execute('''SELECT l.listing_payload FROM market_ops.crawl_job_queue q
            JOIN market_ops.crawl_job_scopes l USING(batch_id,source_job_id)
            WHERE q.source_job_id=%s AND q.batch_id<>%s AND q.status='detail_ok' AND q.capture_at<%s
            ORDER BY q.capture_at DESC,l.source_discovery_id DESC LIMIT 1''',
            (job['source_job_id'], batch['batch_id'], batch['created_at'])).fetchone()
        if previous is None:
            result['crawl_new_job'] += 1
        elif listing_card_hash(previous['listing_payload']) != listing_card_hash(job['listing_payload']):
            result['crawl_card_changed'] += 1
        else:
            result['reuse_detail'] += 1
    return {'batch_date': str(batch_date), 'jobs_listed': len(jobs), **dict(result),
            'detail_to_crawl': result['crawl_new_job'] + result['crawl_card_changed']}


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
            if not conn.execute('SELECT pg_try_advisory_xact_lock(%s) AS ok', (CRAWL_LOCK,)).fetchone()['ok']:
                raise SystemExit('Đang có crawler chạy (khoá crawl bị giữ). Dừng crawl rồi chạy lại.')
            newest = conn.execute('SELECT batch_id,batch_date FROM market_ops.crawl_batches '
                                  'ORDER BY batch_date DESC LIMIT 1').fetchone()

            # ---- 1. Chụp TRƯỚC ----
            jobs_before = rows(conn, 'crawl_job_queue', ('batch_id', 'source_job_id'))
            scopes_before = rows(conn, 'crawl_scope_queue', ('batch_id', 'position_id', 'location_id'))
            batches_before = rows(conn, 'crawl_batches', ('batch_id',))
            dw_before = table_hashes(conn)

            # ---- 2-3. Áp dụng ----
            conn.execute((PROJECT_ROOT / 'sql/market_crawl_coordination.sql').read_text(encoding='utf-8'))
            superseded = C.supersede_older_batches(conn, newest['batch_date'])

            # ---- 4. Chụp SAU và đối chiếu ----
            job_changes = diff(jobs_before, rows(conn, 'crawl_job_queue', ('batch_id', 'source_job_id')),
                               JOB_STATUS_COLUMNS)
            scope_changes = diff(scopes_before, rows(conn, 'crawl_scope_queue', ('batch_id', 'position_id', 'location_id')),
                                 SCOPE_STATUS_COLUMNS)
            batch_changes = diff(batches_before, rows(conn, 'crawl_batches', ('batch_id',)), {'status', 'updated_at'})
            newest_id = str(newest['batch_id'])
            problems = []
            if any(key[0] == newest_id for key in [*job_changes, *scope_changes, *batch_changes]):
                problems.append('Batch mới nhất bị thay đổi')
            bad_jobs = [k for k in job_changes if jobs_before[k]['status'] not in ('detail_pending', 'detail_retry')]
            if bad_jobs:
                problems.append(f'{len(bad_jobs)} job không ở trạng thái chờ cũng bị đổi')
            if table_hashes(conn) != dw_before:
                problems.append('Bảng market_dw/staging bị thay đổi')
            checks = {r['conname']: r['d'] for r in conn.execute(
                "SELECT conname,pg_get_constraintdef(oid) AS d FROM pg_constraint WHERE conname IN "
                "('crawl_job_queue_status_check','crawl_scope_queue_status_check')")}
            if 'detail_reused' not in checks.get('crawl_job_queue_status_check', '') or \
               'superseded' not in checks.get('crawl_scope_queue_status_check', ''):
                problems.append('Ràng buộc trạng thái chưa được mở rộng')
            if problems:
                raise RuntimeError('Đối chiếu thất bại, ROLLBACK: ' + '; '.join(problems))

            by_batch = Counter()
            for key in job_changes:
                by_batch[str(batches_before[(key[0],)]['batch_date'])] += 1
            report['newest_batch'] = str(newest['batch_date'])
            report['superseded'] = {**superseded, 'jobs_by_batch': dict(sorted(by_batch.items())),
                                    'batches_marked_partial': len(batch_changes)}
            report['verification'] = {'only_status_columns_changed': True, 'newest_batch_untouched': True,
                                      'dw_and_staging_tables_identical': len(dw_before),
                                      'status_checks_widened': True}
            report['simulation_new_rule'] = [s for s in (simulate(conn, d) for d in
                                             sorted({b['batch_date'] for b in batches_before.values()})[-2:]) if s]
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
