"""Quy đổi lại lương USD -> VND (tỷ giá cố định USD_TO_VND) cho dữ liệu ĐÃ có trong DW.

    python -m scripts.backfill_usd_salary            # chạy thử: làm hết rồi ROLLBACK
    python -m scripts.backfill_usd_salary --apply    # chạy thật: chỉ COMMIT khi mọi đối chiếu khớp

Vì sao không dùng `run_market_pipeline refresh --reprocess`?
  Reprocess chạy lại TOÀN BỘ bản ghi và ghi lại cả các bảng dimension; dim_job_posting
  không có chốt "chỉ nhận bản mới hơn", nên chạy lại bản ghi cũ có thể ghi đè nội dung
  mới nhất. Script này chỉ chạm đúng các bản ghi có lương USD và chỉ các cột lương.

Mọi bước nằm trong MỘT transaction (cùng advisory lock với refresh):
  1. Chọn bản ghi staging còn cờ 'foreign_currency_requires_fx_policy'.
  2. Đọc lại bản ghi Raw và làm sạch bằng ĐÚNG code của pipeline (clean_detail + fact_record).
  3. Tự kiểm tra: ngoài các cột lương, kết quả làm sạch lại phải trùng với giá trị đang lưu.
  4. Ghi: staging qua upsert_staging_batch; fact chỉ UPDATE các cột lương + quality_flags.
  5. Đối chiếu trước/sau: các dòng khác giữ nguyên 100%, dimension/bridge/accounting không đổi,
     schema contract + không NULL + quality PASS. Lệch bất kỳ -> ROLLBACK.
"""
import argparse
import json
import sys
from collections import Counter

from psycopg import sql
from psycopg.types.json import Jsonb

from src.cleaning.salary_cleaner import USD_TO_VND
from src.cleaning.staging_repository import upsert_staging_batch
from src.market_pipeline.warehouse import (
    _DETAIL_SELECT, clean_detail, evaluate_quality, fact_record, target_connection,
    verify_nonnull, verify_schema_contract)
from src.raw_storage.db import get_connection

REFRESH_LOCK = 72042701
FACT_SALARY = ('salary_min_vnd', 'salary_max_vnd', 'salary_midpoint_vnd', 'salary_min_known',
               'salary_max_known', 'salary_midpoint_known', 'salary_disclosed_flag',
               'salary_negotiable_flag', 'salary_status', 'salary_currency', 'salary_period',
               'quality_flags')
STAGING_SALARY = ('salary_min_vnd', 'salary_max_vnd', 'salary_midpoint_vnd', 'salary_currency',
                  'salary_period', 'salary_negotiable_flag', 'salary_disclosed_flag',
                  'quality_flags', 'cleaned_at')
UNCHANGED_TABLES = ('market_dw.dim_job_posting', 'market_dw.dim_date', 'market_dw.dim_position',
                    'market_dw.dim_company', 'market_dw.dim_experience', 'market_dw.dim_location',
                    'market_dw.dim_skill', 'market_dw.bridge_job_location', 'market_dw.bridge_job_skill',
                    'market_ops.raw_ingest_accounting', 'market_ops.warehouse_listing_observations')
OLD_FLAG = 'foreign_currency_requires_fx_policy'


class DryRun(Exception):
    """Ném ra ở cuối chế độ chạy thử để transaction tự ROLLBACK."""


def hashes(conn, relation, minus=(), where=None, params=()):
    """Multiset md5 từng dòng (bỏ các cột `minus`), không phụ thuộc thứ tự."""
    expr = sql.SQL('to_jsonb(t)')
    for column in minus:
        expr = sql.SQL('({} - {})').format(expr, sql.Literal(column))
    schema, table = relation.split('.')
    query = sql.SQL('SELECT md5(({})::text) AS h FROM {}.{} t').format(
        expr, sql.Identifier(schema), sql.Identifier(table))
    if where:
        query = query + sql.SQL(' WHERE ' + where)
    return Counter(r['h'] for r in conn.execute(query, params))


def snapshot(conn, ids):
    return {
        'fact_other_columns': hashes(conn, 'market_dw.fct_job_snapshot', FACT_SALARY),
        'fact_other_rows': hashes(conn, 'market_dw.fct_job_snapshot', where='NOT (raw_job_id = ANY(%s))', params=(ids,)),
        'staging_other_columns': hashes(conn, 'staging.job_observations_clean', STAGING_SALARY),
        'staging_other_rows': hashes(conn, 'staging.job_observations_clean', where='NOT (raw_job_id = ANY(%s))', params=(ids,)),
        'tables': {t: hashes(conn, t) for t in UNCHANGED_TABLES},
    }


def salary_view(conn, ids):
    return {r['raw_job_id']: r for r in conn.execute(
        'SELECT raw_job_id, salary_label, salary_min_vnd, salary_max_vnd, salary_midpoint_vnd, salary_status '
        'FROM market_dw.fct_job_snapshot WHERE raw_job_id = ANY(%s) ORDER BY raw_job_id', (ids,))}


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--apply', action='store_true', help='COMMIT khi mọi đối chiếu khớp (mặc định: chạy thử)')
    args = parser.parse_args()
    report = {'mode': 'apply' if args.apply else 'dry-run', 'usd_to_vnd': USD_TO_VND}
    target = target_connection()
    try:
        if target.info.dbname not in ('topcv_data_warehouse', 'market', 'market_integration_test'):
            raise SystemExit('Từ chối chạy trên database lạ: ' + target.info.dbname)
        with get_connection(read_only=True, autocommit=True) as source, target.transaction():
            target.execute('SELECT pg_advisory_xact_lock(%s)', (REFRESH_LOCK,))
            ids = [r['raw_job_id'] for r in target.execute(
                'SELECT raw_job_id FROM staging.job_observations_clean '
                'WHERE quality_flags ? %s ORDER BY raw_job_id', (OLD_FLAG,))]
            if not ids:
                report['status'] = 'NOTHING_TO_DO'
                print(json.dumps(report, ensure_ascii=False, indent=2))
                return 0
            report['raw_job_ids'] = ids

            # ---- Chụp TRƯỚC ----
            before = snapshot(target, ids)
            old_salary = salary_view(target, ids)

            # ---- Làm sạch lại bằng đúng code pipeline ----
            rows = list(source.execute(_DETAIL_SELECT + ' WHERE o.raw_job_id = ANY(%s) ORDER BY o.raw_job_id', (ids,)))
            if [r['raw_job_id'] for r in rows] != ids:
                raise RuntimeError('Không đọc lại được đủ bản ghi Raw')
            cleaned_rows, facts = [], {}
            for row in rows:
                cleaned = clean_detail(row)
                cleaned_rows.append(cleaned)
                facts[row['raw_job_id']] = fact_record(cleaned, salary_raw=row['raw_payload'].get('salary_raw'))
            upsert_staging_batch(target, cleaned_rows)
            fact_updated = 0
            for raw_job_id, fact in facts.items():
                assignments = sql.SQL(', ').join(
                    sql.SQL('{} = {}').format(sql.Identifier(c), sql.Placeholder(c)) for c in FACT_SALARY)
                values = {c: fact[c] for c in FACT_SALARY}
                values['quality_flags'] = Jsonb(values['quality_flags'])
                values['raw_job_id'] = raw_job_id
                fact_updated += target.execute(
                    sql.SQL('UPDATE market_dw.fct_job_snapshot SET {} WHERE raw_job_id = %(raw_job_id)s')
                    .format(assignments), values).rowcount

            # ---- Chụp SAU và đối chiếu ----
            after = snapshot(target, ids)
            problems = [name for name in ('fact_other_columns', 'fact_other_rows',
                                          'staging_other_columns', 'staging_other_rows')
                        if after[name] != before[name]]
            problems += ['Bảng thay đổi: ' + t for t in UNCHANGED_TABLES if after['tables'][t] != before['tables'][t]]
            left = target.execute('SELECT count(*) AS n FROM staging.job_observations_clean '
                                  'WHERE quality_flags ? %s', (OLD_FLAG,)).fetchone()['n']
            if problems:
                raise RuntimeError('Đối chiếu thất bại, ROLLBACK: ' + '; '.join(problems))
            checks = {**verify_schema_contract(target), **verify_nonnull(target)}
            quality = evaluate_quality(target, source=source)

            new_salary = salary_view(target, ids)
            report['changes'] = [{
                'raw_job_id': i, 'salary_label': new_salary[i]['salary_label'],
                'before': [old_salary[i]['salary_min_vnd'], old_salary[i]['salary_max_vnd'],
                           old_salary[i]['salary_midpoint_vnd'], old_salary[i]['salary_status']],
                'after': [new_salary[i]['salary_min_vnd'], new_salary[i]['salary_max_vnd'],
                          new_salary[i]['salary_midpoint_vnd'], new_salary[i]['salary_status']],
            } for i in ids if i in new_salary]
            report['verification'] = {
                'staging_rows_reprocessed': len(cleaned_rows), 'fact_rows_updated': fact_updated,
                'rows_still_unconverted': left,
                'other_fact_rows_identical': True, 'other_fact_columns_identical': True,
                'other_staging_rows_identical': True, 'other_staging_columns_identical': True,
                'tables_identical': len(UNCHANGED_TABLES),
                'null_values': checks['null_values'], 'quality_status': quality['quality_status'],
            }
            if not args.apply:
                report['status'] = 'DRY_RUN_OK_ROLLED_BACK'
                raise DryRun()
            report['status'] = 'APPLIED'
    except DryRun:
        pass
    finally:
        target.close()
    print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
