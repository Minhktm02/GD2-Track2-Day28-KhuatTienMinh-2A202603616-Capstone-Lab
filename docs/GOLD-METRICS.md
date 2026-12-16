# Định nghĩa chỉ số Gold (`confirmed_total_vnd`)

Theo [docs/DATA-SPEC.md](DATA-SPEC.md), hệ thống thống nhất định nghĩa sau trên toàn bộ tầng Gold (`gold/account_facts`, `gold/region_summary`), bảng phục vụ (`serving.account_features`) và câu trả lời của Agent:

- **`confirmed_order_count`**: số lượng đơn hàng trong `silver/orders` của khách hàng có `status IN ('confirmed', 'paid')`.
- **`confirmed_total_vnd`**: tổng `amount_vnd` của các đơn hàng có `status IN ('confirmed', 'paid')` (không tính đơn `draft`).
- **`open_credit_requests`**: số lượng yêu cầu hạn mức trong `silver/credit_requests` của khách hàng có `status = 'submitted'`.
- **`gold_version`**: phiên bản Delta (`version`) mới nhất của bảng `gold/account_facts` đã được công bố vào `serving.account_features` và ghi trong `manifests/latest.json`.
