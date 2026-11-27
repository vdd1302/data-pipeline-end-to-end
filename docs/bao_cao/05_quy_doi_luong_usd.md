# Quy đổi lương USD → VND (tỷ giá cố định 26.000) — 27/11/2026

## 1. Quy tắc mới
| Chuỗi gốc | min | max | trung bình | `salary_status` |
|---|---|---|---|---|
| `600 - 1,000 USD` | 15.600.000 | 26.000.000 | 20.800.000 | `disclosed_monthly_vnd` |
| `Tới 2,000 USD` | -1 | 52.000.000 | -1 | `open_bound_monthly_vnd` |
| `Từ 1,000 USD` | 26.000.000 | -1 | -1 | `open_bound_monthly_vnd` |
| `20 triệu hoặc 1000 USD`, `1000 USD/năm` | -1 | -1 | -1 | `foreign_currency` (không đoán) |

- Lương USD theo khoảng, "Tới …" và "Từ …" dùng **đúng quy tắc của VND**. Chỉ khác ở chỗ mỗi con số được nhân với `USD_TO_VND = 26000`.
- Tin đã quy đổi mang cờ `salary_converted_from_usd_at_26000` trong `quality_flags`. Cột `salary_label` vẫn giữ chuỗi gốc (ví dụ `600 - 1,000 USD`), nên luôn truy được nguồn gốc.
- `salary_currency` ghi `'VND'`, vì bảng fact chỉ nhận số lương có đơn vị VND/tháng (chốt chặn trong `warehouse.py`, hàm `fact_record`).

## 2. File đã sửa
| File | Thay đổi |
|---|---|
| `src/cleaning/salary_cleaner.py` | Thêm hằng số `USD_TO_VND` và `USD_CONVERTED_FLAG`. USD được nhân tỷ giá thay vì bị bỏ qua. Nếu không tách được số, kết quả giữ nhãn USD và không gắn cờ "đã quy đổi". |
| `src/market_pipeline/warehouse.py` | Tách hàm `clean_detail(row)` từ `_process_detail` để script backfill làm sạch **y hệt** pipeline. Logic không đổi. |
| `scripts/backfill_usd_salary.py` | **Mới.** Cập nhật lại các bản ghi USD đã có trong DW. |
| `tests/test_salary_cleaner.py`, `tests/test_market_pipeline.py` | Test cho dạng khoảng, dạng một đầu, `$1,500` và các trường hợp không được quy đổi. |

Dữ liệu crawl mới sẽ tự đi qua quy tắc mới khi refresh, không cần làm gì thêm.

## 3. Vì sao viết script backfill riêng mà không dùng `refresh --reprocess`
- `--reprocess` chạy lại **toàn bộ** 1.599 bản ghi và ghi lại cả các bảng dimension.
- `dim_job_posting` không có chốt "chỉ nhận bản mới hơn". Vì vậy chạy lại một bản ghi cũ có thể ghi đè nội dung mới nhất của tin.
- Script backfill chỉ chạm **10 bản ghi USD** và chỉ các cột lương.

Cách script đảm bảo an toàn:
1. Chạy trong một transaction duy nhất, dùng cùng khoá với refresh.
2. Làm sạch lại bằng đúng code của pipeline (`clean_detail` + `fact_record`).
3. Đối chiếu trước/sau. Chỉ COMMIT khi tất cả các điều sau đều đúng:
   - các dòng fact và staging khác **giống hệt** trước;
   - trong 10 dòng USD, chỉ các cột lương thay đổi;
   - 9 bảng dimension/bridge và 2 bảng `market_ops` không đổi;
   - schema contract đạt, không có NULL, quality PASS.
4. Mặc định chỉ chạy thử (ROLLBACK). Muốn chạy thật thì thêm `--apply`. Chạy lần 2 sẽ báo `NOTHING_TO_DO`.

## 4. Kết quả
- 10 dòng fact và 10 dòng staging được quy đổi: 6 dòng có khoảng lương đầy đủ, 4 dòng chỉ có max.
- Dashboard: số "Mẫu lương VND/tháng đã biết" tăng **từ 278 lên 282**, 13/13 chart không lỗi.
- Test: 750 test. Không có lỗi mới; các lỗi còn lại đều là lỗi có sẵn từ trước.
- Backup trước khi sửa nằm ở `.backups/before_usd_salary_20261127/`.

## 5. Tự kiểm tra
```sql
SELECT raw_job_id, salary_label, salary_min_vnd, salary_max_vnd, salary_midpoint_vnd, salary_status
FROM market_dw.fct_job_snapshot
WHERE quality_flags ? 'salary_converted_from_usd_at_26000'
ORDER BY raw_job_id;
```

## 6. Muốn đổi tỷ giá sau này
1. Sửa `USD_TO_VND` trong `salary_cleaner.py`. Tên cờ tự đổi theo, ví dụ `..._at_25500`.
2. Sửa con số trong test.
3. Sửa backfill để chọn các dòng có cờ tỷ giá cũ (hiện script chọn theo cờ `foreign_currency_requires_fx_policy`). Sau đó chạy thử, rồi `--apply`.
