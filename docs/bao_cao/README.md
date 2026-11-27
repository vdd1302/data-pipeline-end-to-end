# Báo cáo tiến độ: Pipeline ETL thị trường tuyển dụng IT trên TopCV

## 1. Mục tiêu và kiến trúc
- **Mục tiêu:** xây dựng luồng ETL tự động từ đầu đến cuối, thu thập tin tuyển dụng IT trên TopCV để phân tích thị trường (số tin, vị trí, lương, kỹ năng, công ty).
- **Phạm vi:** 10 vị trí × 2 thành phố (Hà Nội, TP.HCM), tổng cộng 20 scope.
- **Luồng dữ liệu:**
  1. Crawl listing và detail trên TopCV.
  2. Lưu vào **Raw**.
  3. Làm sạch vào **Staging**.
  4. Nạp vào **Data Warehouse** dạng star schema.
  5. Hiển thị trên **Dashboard Superset**.
- **Công nghệ:** Python, Selenium (undetected-chromedriver), PostgreSQL, Airflow (Docker), Superset.

## 2. Điều phối bằng Airflow: 3 DAG
| DAG | Lịch chạy | Chức năng |
|---|---|---|
| `topcv_market_pipeline` | 19:00 hằng ngày | Tạo batch của ngày (20 scope), crawl listing, sau đó làm sạch, nạp DW, kiểm tra chất lượng và kiểm tra tình trạng hệ thống |
| `topcv_scopes_recovery` | Mỗi 30 phút | Crawl tiếp phần listing còn dở. Mỗi lượt truy cập ít và cách nhau tối thiểu 15 phút để không gửi yêu cầu dồn dập tới TopCV |
| `topcv_warehouse_recovery` | Mỗi 30 phút | Không truy cập TopCV. Chỉ đưa dữ liệu Raw mới (kể cả detail crawl tay) qua làm sạch, nạp DW và kiểm tra chất lượng |

**Ý chính:** Airflow tự động phần listing, làm sạch, nạp DW và kiểm tra chất lượng. Riêng crawl detail chạy tay, vì TopCV có cơ chế chống bot và đôi khi yêu cầu xác minh.

## 3. Dữ liệu Raw: lưu nguyên bản
- Lưu **nguyên bản và không sửa**: nội dung thẻ listing, trang detail kèm toàn bộ HTML, và thông tin nguồn gốc (lượt crawl, trang, thời điểm).
- Nhờ giữ nguyên bản, khi thay đổi quy tắc làm sạch chỉ cần **làm sạch lại**, không phải crawl lại.
- **Số liệu hiện tại:** khoảng 870 tin thấy ở listing, 946 bản detail của 698 tin.

## 4. Làm sạch và Data Warehouse
- **Các bước làm sạch chính:**
  - **Lương:** chuỗi chữ như "20 - 25 triệu" được tách thành số VND/tháng (min, max, trung bình).
    - Lương chỉ có một đầu ("Tới 30 triệu", "Từ 20 triệu") chỉ giữ phần đã biết.
    - Lương USD quy đổi theo tỷ giá cố định 26.000.
    - "Thoả thuận" được ghi rõ là không công bố.
  - **Kinh nghiệm:** chuẩn hoá thành các nhóm (dưới 1 năm, 1–3, 3–5, từ 5 năm).
  - **Các trường khác:** chuẩn hoá địa điểm theo thành phố, đổi ngày từ chuỗi chữ sang kiểu ngày, phân loại vị trí theo tiêu đề, tách và chuẩn hoá kỹ năng.
- **Star schema:**
  - 1 bảng fact, mỗi dòng là một tin trong một lần crawl.
  - 7 dimension: tin, công ty, vị trí, địa điểm, kỹ năng, kinh nghiệm, ngày.
  - 2 bridge cho quan hệ nhiều–nhiều: tin–địa điểm và tin–kỹ năng.
- **Thiết kế "không NULL":** giá trị chưa biết được ghi -1 kèm cờ cho biết giá trị đó là "chưa biết". Hệ thống không đoán và không bịa số liệu.
- **Bảng fact đã được thu gọn từ 51 xuống 39 cột:** bỏ các cột trùng với dimension. Không mất dữ liệu, có đối chiếu trước và sau.

## 5. Kiểm soát chất lượng và an toàn dữ liệu
- **Kiểm tra cấu trúc:** cấu trúc DW được đối chiếu với một file "hợp đồng" (contract). Nếu lệch, quá trình nạp tự dừng.
- **Kiểm tra dữ liệu:** không có giá trị NULL; mọi bản ghi Raw đều được đối chiếu qua staging và fact. Bản ghi lỗi được đưa vào quarantine, không làm hỏng các bản ghi khác.
- **Kết quả hiện tại:** 946/946 bản ghi Raw đã nạp vào DW, 0 bản ghi bị quarantine, kiểm tra chất lượng đạt (PASS).
- **Quy trình thay đổi:** mọi thay đổi trên database đều có backup, chạy thử rồi mới áp dụng, và có tài liệu review riêng.

## 6. Chống dư thừa dữ liệu
- **Một tin xuất hiện ở nhiều scope** chỉ được crawl detail một lần.
- **Tin đã có detail và thẻ listing không đổi** (tiêu đề, công ty, lương, kinh nghiệm, địa điểm) được dùng lại detail cũ, không crawl lại.
  - Kết quả: khối lượng crawl detail giảm khoảng 70–75%. Ở batch gần nhất, khoảng 7/10 tin được dùng lại.
- **Batch mới thay thế phần tồn của batch cũ:** tin còn đăng sẽ xuất hiện lại trong listing hôm nay, nên không cần crawl phần tồn cũ.

## 7. Crawl detail (demo)
- Hệ thống cho biết batch hiện tại còn bao nhiêu tin cần crawl detail và đó là những tin nào.
- Chạy crawl detail mẫu vài tin. Trình duyệt lần lượt mở từng trang detail, có giãn cách giữa các lần truy cập.
- Detail mới được lưu vào Raw. Sau đó DAG `topcv_warehouse_recovery` làm sạch, nạp vào DW, và tin xuất hiện trên dashboard.

## 8. Dashboard "TopCV IT Jobs – Market"
- **Chỉ thể hiện tin đang tuyển,** tức tin còn hạn ứng tuyển. Hạn ứng tuyển là ngày đáng tin nhất mà TopCV công bố. Dữ liệu lịch sử vẫn được giữ trong DW.
- **Nội dung:**
  - các chỉ số chính: tổng số tin đang tuyển, số công ty, lương trung bình;
  - số tin và lương theo vị trí;
  - top kỹ năng được yêu cầu;
  - phân bố lương và lương theo kinh nghiệm;
  - tỷ lệ tin công khai lương;
  - top công ty tuyển nhiều;
  - số tin theo ngày đăng.
- **Số liệu hiện tại:** khoảng 500 tin đang tuyển, hơn 300 công ty, lương trung bình khoảng 23 triệu/tháng.
- Ngoài ra còn một dashboard vận hành để theo dõi độ phủ batch, độ mới dữ liệu và quarantine.

## 9. Đã làm được
- Luồng Raw → Staging → DW → Dashboard chạy thông suốt, có kiểm soát chất lượng.
- Airflow tự động crawl listing, làm sạch, nạp DW và kiểm tra tình trạng.
- Làm sạch đầy đủ các trường chính, gồm cả quy đổi lương USD.
- Star schema gọn, không NULL, có tài liệu và ERD.
- Có cơ chế chống crawl lặp và chống dư thừa dữ liệu.
- Dashboard phân tích tin đang tuyển.
- 758 unit test. Các thay đổi đều có backup và tài liệu review.

## 10. Chưa làm được và hạn chế
- **Crawl detail chưa tự động hoàn toàn:** vẫn chạy tay vì cơ chế chống bot của TopCV.
- **Độ phủ có giới hạn:** mỗi scope chỉ lấy tối đa 5 trang kết quả. Dữ liệu là **mẫu quan sát**, không phải toàn bộ thị trường.
- **Phân loại vị trí:** khoảng 20% tin chưa phân loại được, ví dụ "Nhân Viên Salesforce". Có trường hợp phân loại nhầm vì luật bắt từ khoá "lập trình". Ô tìm kiếm của TopCV còn trả về cả tin ngoài ngành IT.
- **Chưa theo dõi xu hướng theo thời gian:** TopCV không công bố ngày đăng gốc (ngày đăng thực chất là ngày làm mới tin), nên dashboard chỉ thể hiện trạng thái hiện tại.
- **Quy tắc "đang tuyển" chỉ dựa vào hạn ứng tuyển:**
  - tin bị gỡ sớm vẫn được tính tới khi hết hạn;
  - tin được gia hạn mà thẻ listing không đổi có thể bị loại sớm.
- **Lỗi nhỏ còn tồn:**
  - một số trang dạng `/brand/` crawler chưa đọc được;
  - tách kỹ năng còn sót ký tự thừa;
  - một số listing thiếu thông tin nguồn gốc.

## 11. Hướng tiếp theo
- Mở rộng bộ luật phân loại vị trí: AI, Java/.NET, Data, Security.
- Bổ sung kiểm tra "tin còn trong listing" vào định nghĩa tin đang tuyển.
- Hỗ trợ đọc các trang dạng `/brand/` và sửa lỗi tách kỹ năng.
- Tìm cách tự động hoá crawl detail trong giới hạn nguồn dữ liệu cho phép.
