"""Chuyển dashboard chính "TopCV IT Jobs – Market" (slug topcv-it-overview) sang "tin đang tuyển".

    python -m scripts.update_main_dashboard_active            # chạy thử: sửa trong Superset rồi ROLLBACK
    python -m scripts.update_main_dashboard_active --apply    # chạy thật

Dashboard này được dựng tay trong Superset, đọc 2 dataset SQL (jobs_enriched,
jobs_by_city_date) từ market_dw.latest_jobs và dataset top_skills. Script:
  1. Lưu cấu hình cũ (SQL dataset, datasource/params của chart kỹ năng) vào .backups/.
  2. Đổi FROM market_dw.latest_jobs -> market_dw.active_latest_jobs trong 2 dataset SQL.
  3. Tạo dataset market_dw.active_top_skills và trỏ chart "Top 15 kỹ năng" sang đó
     (dataset top_skills cũ giữ nguyên vì còn chart khác dùng).
  4. Đổi tên chart "Tổng số job" -> "Tổng số job đang tuyển".
  5. Gọi API chart-data của Superset cho cả 11 chart; chỉ COMMIT khi tất cả trả dữ liệu.
"""
import argparse
import json
import subprocess
import sys
from datetime import datetime, timezone

from src.raw_storage.db import PROJECT_ROOT

PAYLOAD = r'''
import json, logging
logging.getLogger().setLevel(logging.ERROR)
from superset.app import create_app
app = create_app()
app.config['WTF_CSRF_ENABLED'] = False
APPLY = __APPLY__
OLD, NEW = 'FROM market_dw.latest_jobs j', 'FROM market_dw.active_latest_jobs j'
with app.app_context():
    from superset import db, security_manager
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.dashboard import Dashboard
    admin = security_manager.find_user(username='admin')
    dash = db.session.query(Dashboard).filter_by(slug='topcv-it-overview').one()
    charts = {s.id: s for s in dash.slices}
    by_name = {s.slice_name.strip(): s for s in dash.slices}
    skills_chart = by_name['Top 15 kỹ năng được yêu cầu']
    total_chart = by_name.get('Tổng số job') or by_name.get('Tổng số job đang tuyển')
    sql_datasets = {s.datasource.id: s.datasource for s in dash.slices if s.datasource.sql}
    backup = {'datasets': {ds.id: {'table_name': ds.table_name, 'sql': ds.sql} for ds in sql_datasets.values()},
              'skills_chart': {'id': skills_chart.id, 'datasource_id': skills_chart.datasource_id,
                               'params': skills_chart.params, 'query_context': skills_chart.query_context},
              'total_chart': {'id': total_chart.id, 'slice_name': total_chart.slice_name},
              'position_json': dash.position_json}
    changes = []
    for ds in sql_datasets.values():
        if NEW in ds.sql:
            continue
        if ds.sql.count(OLD) != 1:
            raise RuntimeError('Dataset %s: không tìm thấy đúng 1 lần "%s"' % (ds.table_name, OLD))
        ds.sql = ds.sql.replace(OLD, NEW)
        changes.append('dataset %s -> active_latest_jobs' % ds.table_name)
    database = skills_chart.datasource.database
    active = db.session.query(SqlaTable).filter_by(database_id=database.id, schema='market_dw',
                                                   table_name='active_top_skills').one_or_none()
    if active is None:
        active = SqlaTable(database=database, schema='market_dw', table_name='active_top_skills', owners=[admin],
                           cache_timeout=0, description='Kỹ năng của tin đang tuyển (hạn ứng tuyển chưa qua).')
        db.session.add(active)
        db.session.flush()
        active.fetch_metadata()
        for col in active.columns:
            if col.column_name == 'skill_name': col.verbose_name = 'Kỹ năng chuẩn'
            if col.column_name == 'job_count': col.verbose_name = 'Số tin'
        changes.append('dataset active_top_skills tạo mới')
    if skills_chart.datasource_id != active.id:
        params = json.loads(skills_chart.params or '{}')
        params['datasource'] = '%s__table' % active.id
        skills_chart.params = json.dumps(params, ensure_ascii=False)
        if skills_chart.query_context:
            qc = json.loads(skills_chart.query_context)
            qc['datasource'] = {'id': active.id, 'type': 'table'}
            if 'form_data' in qc: qc['form_data']['datasource'] = params['datasource']
            skills_chart.query_context = json.dumps(qc, ensure_ascii=False)
        skills_chart.datasource_id, skills_chart.datasource_name = active.id, active.table_name
        changes.append('chart kỹ năng -> active_top_skills')
    if total_chart.slice_name != 'Tổng số job đang tuyển':
        total_chart.slice_name = 'Tổng số job đang tuyển'
        layout = json.loads(dash.position_json)
        for node in layout.values():
            if isinstance(node, dict) and node.get('meta', {}).get('chartId') == total_chart.id:
                node['meta']['sliceName'] = total_chart.slice_name
        dash.position_json = json.dumps(layout, ensure_ascii=False)
        changes.append('đổi tên chart Tổng số job')
    db.session.flush()
    results = []
    with app.test_client() as client:
        with client.session_transaction() as session:
            session['_user_id'] = str(admin.id); session['_fresh'] = True
        for chart in dash.slices:
            if not chart.query_context:
                results.append({'id': chart.id, 'title': chart.slice_name, 'passed': None, 'note': 'no query_context'})
                continue
            qc = json.loads(chart.query_context); qc['force'] = True
            # Validate the flushed (uncommitted) state through the real chart-data endpoint.
            response = client.post('/api/v1/chart/data', json=qc)
            body = response.get_json() or {}
            items = body.get('result') or []
            data = items[0].get('data', []) if items else []
            results.append({'id': chart.id, 'title': chart.slice_name.strip(), 'http': response.status_code,
                            'rows': len(data), 'sample': data[:1],
                            'passed': response.status_code == 200 and bool(items) and not any(i.get('error') for i in items)})
    ok = all(r['passed'] is not False for r in results)
    if APPLY and ok:
        db.session.commit()
    else:
        db.session.rollback()
    print('MAIN_RESULT=' + json.dumps({'applied': APPLY and ok, 'changes': changes, 'charts': results,
                                       'backup': backup}, ensure_ascii=False, default=str))
'''


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--container', default='topcv-superset')
    args = parser.parse_args()
    code = PAYLOAD.replace('__APPLY__', repr(bool(args.apply)))
    run = subprocess.run(['docker', 'exec', '-i', args.container, 'python'], input=code, text=True,
                         encoding='utf-8', capture_output=True, timeout=300)
    line = next((l for l in run.stdout.splitlines() if l.startswith('MAIN_RESULT=')), None)
    if line is None:
        print(run.stdout[-3000:], run.stderr[-3000:])
        return 1
    result = json.loads(line.split('=', 1)[1])
    if result['applied']:
        out = PROJECT_ROOT / '.backups' / ('superset_main_dashboard_before_active_'
                                           + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '.json')
        out.parent.mkdir(exist_ok=True)
        out.write_text(json.dumps(result['backup'], ensure_ascii=False, indent=2), encoding='utf-8')
        result['backup_file'] = str(out)
    result.pop('backup')
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    return 0 if all(c['passed'] is not False for c in result['charts']) else 2


if __name__ == '__main__':
    raise SystemExit(main())
