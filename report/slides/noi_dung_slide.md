# Nội dung slide bảo vệ BTL IT4931 (bản nháp để nhóm duyệt)

- **File slide:** `report/slides/slide.pptx` (template HUST, 4:3, 20 slide, khoảng 15 phút). File này là bản chữ của slide, để duyệt và sửa nội dung cho dễ.
- **Mạch trình bày:** bài toán → kiến trúc → từng tầng → kiểm thử → bài học → kết luận. Mỗi slide một ý, có một con số đo thật.
- **Số liệu:** chỉ lấy từ báo cáo (`report/chapters/01`–`05`), không thêm số mới.
- **Ghi chú thuyết trình:** mỗi slide trong pptx có phần notes ghi người trình bày và ý cần nói.
- **Ký hiệu:** **[CẦN BỔ SUNG]** (chữ vàng trên slide) là chỗ còn thiếu thông tin, nhờ người phụ trách điền.

| # | Slide | Người trình bày |
|---|---|---|
| 1 | Bìa | Nam |
| 2 | Mục lục | Nam |
| 3 | Bài toán | Hoàng |
| 4 | Vì sao là bài toán dữ liệu lớn | Hoàng |
| 5 | Kiến trúc và công nghệ | Hoàng |
| 6 | Thu thập dữ liệu | Hải Minh |
| 7 | Kafka | Hải Minh |
| 8 | Spark: Bronze, Silver, Gold trong một job | Nam |
| 9 | Chỉ báo tính trên đúng khung thời gian | Nam |
| 10 | Chạy lại batch mà không trùng, không mất | Nam |
| 11 | Lưu trữ và cảnh báo | Dương, Hoàng |
| 12 | Phân tích batch trên một năm dữ liệu | Nam |
| 13 | Tối ưu truy vấn trên Delta Lake | Nam |
| 14 | Kiểm thử: tính đúng | Nam |
| 15 | Kiểm thử: chịu lỗi | Nam |
| 16 | Kiểm thử: hiệu năng | Nam |
| 17 | Chạy trọn hệ thống với dữ liệu thật | Nam |
| 18 | Bài học kinh nghiệm | Cả nhóm |
| 19 | Kết luận và hướng phát triển | Hoàng |
| 20 | Xin cảm ơn | |

---

### 1. Bìa

- **Dòng trên tiêu đề:** Báo cáo bài tập lớn · IT4931 Lưu trữ và xử lý dữ liệu lớn
- **Tiêu đề:** HỆ THỐNG THU THẬP, XỬ LÝ VÀ PHÂN TÍCH DỮ LIỆU TIỀN MÃ HÓA THỜI GIAN THỰC TỪ BINANCE
- **GVHD:** TS. Nguyễn Thị Trang
- **Mã lớp:** 172927
- **Nhóm:** 5
- **Thành viên:**
  - Mai Tiến Hoàng (20235085), nhóm trưởng
  - Vũ Hải Minh (20235166)
  - Hoàng Ngọc Nam (20235172)
  - Nguyễn Thanh Dương (20235060)
- **Dòng cuối:** Hà Nội, 12/2026

### 2. Mục lục

1. **Bài toán:** vấn đề, mục tiêu, đặc trưng dữ liệu lớn
2. **Kiến trúc và triển khai:** thu thập, Kafka, Spark, lưu trữ, cảnh báo, batch
3. **Kiểm thử và đánh giá:** tính đúng, chịu lỗi, hiệu năng, chạy trọn hệ thống
4. **Bài học và kết luận:** điều rút ra, hạn chế, hướng phát triển

### 3. Bài toán

Chữ ở trái, ảnh Dashboard khung 1 giờ (`figures/dashboard_1h.png`) ở phải.

- Thị trường tiền mã hóa giao dịch 24/7, giá đổi từng giây.
- Người theo dõi cần biết giá, chỉ báo kỹ thuật, và được báo ngay khi giá chạm ngưỡng.
- **5 cặp theo dõi (so với USDT):** BTC, ETH, BNB, SOL, XRP.
- **Hệ thống làm được:**
  - Thu thập thời gian thực qua WebSocket, lấy bù qua REST khi mất kết nối.
  - Tính chỉ báo trên 6 khung, từ 1 phút đến 1 ngày.
  - Cảnh báo theo luật người dùng đặt, qua webhook hoặc email.
  - Phân tích batch trên 1 năm dữ liệu lịch sử.
  - Dashboard theo dõi giá, chỉ báo và kết quả phân tích.

### 4. Vì sao là bài toán dữ liệu lớn

Năm ô số lớn:

| V | Số lớn | Chi tiết |
|---|---|---|
| Volume | 2.200 message/giây trên toàn luồng WebSocket | ≈ 9 GB Kafka mỗi ngày; 2.628.000 nến lịch sử |
| Velocity | 133 s độ trễ trung vị Gold khung 5 phút | Nến cập nhật mỗi 1–2 giây |
| Variety | 3 loại message WebSocket (kline, trade, bookTicker) | Thêm REST; lưu ở Delta Lake và MongoDB |
| Veracity | 0 nến mất qua 3 sự cố mất kết nối | Silver 18.816 / 18.816 nến, 0 trùng |
| Value | 26/26 cảnh báo đến nơi, p95 5,3 giây | Chỉ báo trên 6 khung thời gian |

**Hộp dưới cùng:** quy mô hiện tại vừa một máy, nhưng thiết kế không phụ thuộc quy mô: Kafka tách nguồn khỏi xử lý, Spark thêm được worker, Delta Lake trên MinIO tách lưu trữ khỏi tính toán.

### 5. Kiến trúc và công nghệ

Sơ đồ ba luồng, vẽ lại theo mô tả ở chương 2 của báo cáo:

- **Thời gian thực:** Binance (WebSocket + REST) → Ingestion → Kafka `raw-ohlcv` → Spark Streaming (Bronze → Silver → Gold) → Delta Lake (MinIO), MongoDB → Dashboard
- **Cảnh báo:** alert-api (người dùng tạo luật) → Spark đánh giá luật trên Gold → Kafka `alert-events` → alert-consumer → webhook, email
- **Phân tích lịch sử:** data.binance.vision (file CSV, kiểm SHA-256) → Spark batch → Delta Lake, MongoDB `analytics_*` → trang Analytics
- **Công nghệ:** Python · Kafka 7.7.1 (KRaft) · Spark 3.5.2 · Delta Lake 3.2.0 · MinIO · MongoDB · Streamlit · FastAPI · Docker Compose

### 6. Thu thập dữ liệu

| Nguồn / Tác vụ thu thập | Thời điểm chạy |
|---|---|
| WebSocket: 15 stream (`kline_1m`, `trade`, `bookTicker` × 5 coin) | Liên tục (ping 20 s) |
| REST lấy bù (`/api/v3/klines`) từ nến cuối, trần 48 giờ | Khởi động & khi WS nối lại |
| REST đối soát ngày thiếu & kiểm tra topic (`APScheduler`) | 02:00 UTC/ngày · 1 giờ/lần |

1. **Chuẩn hóa dữ liệu:**
   - 18 trường OHLCV (ISO-8601 UTC), khớp 100% schema Bronze.
   - REST và WebSocket dùng chung cấu trúc JSON (khác nhãn `source`).
   - REST tính động `is_closed` theo giờ đóng, tránh gắn nhầm nến đang chạy.
2. **Kiểm tra hợp lệ:**
   - Dùng chung `validation.py` cho cả 4 hàm phân tích đầu vào.
   - Kiểm giá > 0, `high ≥ low`, `open/close ∈ [low, high]`, `bid ≤ ask`.
   - Trade thiếu `E` lấy thay bằng `T`; bản tin lỗi bị loại ngay, không ngắt WS.
3. **Chịu lỗi & lấy bù:**
   - Backoff mũ 1–60 giây, đặt lại về 1 giây ngay khi nối thành công.
   - `HeartbeatWriter` lưu mốc theo nến cuối nhận được thay vì đồng hồ máy.
   - Bỏ ngưỡng bỏ qua 2 phút; lấy bù REST chạy nền để không nghẽn WS.
- **Kiểm chứng:** **0 lỗi JSON / 500 mẫu** mỗi topic (100% khớp Bronze) · **56 / 56 unit test đạt** (`pytest tests/test_ingestion.py`) · **9 → 0 nến mất** qua 3 sự cố ngắt kết nối (21 nến/coin).

### 7. Kafka

| Topic (`kafka-init`) | Nguồn ghi → Đọc |
|---|---|
| `raw-ohlcv` | Ingestion → Spark Streaming |
| `raw-crypto-ticks` | Ingestion → (chưa có consumer) |
| `raw-orderbook` | Ingestion → (chưa có consumer) |
| `processed-signals` | Dự phòng → (chưa có consumer) |
| `alert-events` | Spark → alert-consumer |

- **Ô số:**
  - **5 partition** mỗi topic · Kafka 7.7.1 KRaft (512 MB heap).
  - **7 ngày** retention 168 giờ · >236.000 tin / 4 phút live.
  - **`acks=all`** idempotent, nén snappy, retry khi `BufferError`.
- **Key là `symbol` (UTF-8):** giữ đúng thứ tự thời gian trong từng coin. Thực tế có lệch phân vùng (P2 gộp BTC, BNB, XRP; P1, P4 trống) nhưng lưu lượng 5 coin chưa gây nghẽn.
- **Giới hạn hiện tại:**
  - Chỉ 1 broker (KRaft), replication factor = 1: điểm lỗi duy nhất (SPOF) của tầng hàng đợi.
  - Chưa gắn named volume: `docker compose down` làm mất toàn bộ message (`restart` vẫn giữ).
  - Hai topic `raw-crypto-ticks` và `raw-orderbook` đã nhận đủ dữ liệu nhưng chưa có consumer xử lý.

### 8. Spark: Bronze, Silver, Gold trong một job

**Dòng đầu:** `unified_streaming.py` · micro-batch 2 phút · ba tầng chạy tuần tự trong một foreachBatch · một checkpoint.

| | Bronze | Silver | Gold |
|---|---|---|---|
| Nội dung | Message thô, giữ cả nến chưa đóng và bản trùng | Nến 1 phút đã đóng, mỗi nến đúng 1 dòng | Khung 5m, 15m, 1h, 4h, 1d tổng hợp từ Silver |
| Cách tính | Kèm topic, partition, offset để truy vết | Đọc thêm 100 nến trước để tính chỉ báo, không ghi lại | Tính lại toàn bộ khung bị ảnh hưởng |
| Cách ghi | Ghi theo txnVersion: chạy lại không ghi trùng | MERGE theo khóa nến | MERGE vào Delta, upsert vào MongoDB |
| Kiểm chứng | 0 trùng trên 33.684 dòng | 18.816 / 18.816 nến khớp | 5.480 / 5.480 khung khớp |

### 9. Chỉ báo tính trên đúng khung thời gian

| Trước khi sửa | Sau khi sửa |
|---|---|
| MA7 khung 1 giờ = trung bình 7 phút | MA7 khung 1 giờ = trung bình 7 giờ |
| RSI = 100 ở nến đầu tiên | Chưa đủ số nến thì để trống |
| Gold ghi đè bằng một phần dữ liệu: 224 nến vô lý | Tính lại toàn bộ khung bị ảnh hưởng: 0 nến vô lý |

- **Ví dụ:** BTCUSDT khung 1 giờ, 17:00 ngày 11/11. MA7 đúng là 74.003,58; cách cũ cho 74.529,05.
- **Các chỉ báo:** MA7/25/99, Bollinger 20, ATR 14, RSI 14, MACD. RSI và MACD dùng SMA nên khác TradingView (EMA).
- **Kiểm chứng:** 13.603 / 13.603 khung Gold khớp phép tính một lần trên cả chuỗi.

### 10. Chạy lại batch mà không trùng, không mất

**Ý chính:** checkpoint chỉ bảo đảm ít nhất một lần, nên mọi bước ghi phải chịu được chạy lại.

- **5 bước:**
  1. Batch gặp lỗi.
  2. Truy vấn dừng, không bỏ qua batch.
  3. 30 giây sau tự khởi động lại.
  4. Chạy lại đúng batch đó từ checkpoint.
  5. Ghi idempotent, kết quả không đổi.
- **Trước khi sửa:** lỗi bị bắt rồi bỏ qua, checkpoint vẫn tiến lên. Delta có dữ liệu mà MongoDB thiếu; batch không bao giờ được chạy lại.
- **Sau 3 sự cố:** Silver 960/960, Gold 278/278, 0 lệch.
- **Cách ghi idempotent:**
  - Bronze: `txnAppId` + `txnVersion`.
  - Silver, Gold: MERGE theo khóa nến.
  - MongoDB: upsert theo khóa nến.

### 11. Lưu trữ và cảnh báo

- **Lưu trữ:**
  - Ảnh bucket `crypto-lake` trên MinIO (bronze, silver, gold).
  - Delta Lake trên MinIO: lưu trữ lâu dài, MERGE, time travel, OPTIMIZE.
  - MongoDB: Dashboard đọc nhanh, index duy nhất theo khóa nến.
- **Cảnh báo:**
  - Luồng: alert-api (người dùng tạo luật) → Spark đánh giá luật trên Gold → Kafka `alert-events` → alert-consumer, notification-service → webhook hoặc email.
  - Luật có điều kiện, AND/OR, cooldown.
  - Chỉ Spark ghi `alert_events` và `trigger_count`.
- **Luật mẫu:** BTCUSDT, khung 1h, `rsi_14 < 30` → BUY, cooldown 300 s, gửi email.

### 12. Phân tích batch trên một năm dữ liệu

Ảnh trang Analytics (`figures/dashboard_analytics.png`) ở trái, ba ô số ở phải.

- **2.628.000** nến 1 phút, 5 coin, 11/2025 – 10/2026.
- **132 s** nạp vào Delta (≈ 19.900 nến/giây), kiểm SHA-256 từng file.
- **0,89** tương quan lợi nhuận theo giờ BTC – ETH (thấp nhất BNB – XRP 0,75).
- Khối lượng BTC, ETH cao nhất lúc 21–22 giờ (giờ VN), mỗi giờ khoảng 7% cả ngày.
- Ba bảng kết quả khớp phép tính lại bằng pandas, sai lệch lớn nhất 10⁻¹⁵.

### 13. Tối ưu truy vấn trên Delta Lake

Biểu đồ cột (thang log), thời gian tính bằng giây:

| Truy vấn | A: nhiều file nhỏ | B: sau OPTIMIZE | C: theo coin + Z-order |
|---|---|---|---|
| Số file / dung lượng | 14.489 / 214 MB | 1.825 / 148 MB | 5 / 117 MB |
| 1 coin, 1 ngày | 0,41 | 0,29 | 0,36 |
| Tương quan 1 tháng | 4,4 | 1,2 | 0,64 |
| OHLC theo ngày, cả năm | 147,8 | 24,1 | 0,79 |
| Quét toàn bộ | 150,6 | 20,5 | 0,40 |

- **Ô số** (truy vấn quét cả năm): OPTIMIZE nhanh hơn 6–7 lần (A so với B); Z-order nhanh hơn nữa 30–50 lần (B so với C). Truy vấn tương quan 1 tháng được lợi ít hơn: khoảng 3,7 lần và 1,9 lần.
- **Truy vấn hẹp** nhanh ở cả ba cách nhờ bỏ qua partition và thống kê min/max của Delta.
- **Các bảng thật** hiện có file trung bình 17–139 KB, nên cần chạy OPTIMIZE định kỳ.

### 14. Kiểm thử: tính đúng

**Cách kiểm:** script độc lập tính lại Silver, Gold từ Bronze rồi so từng dòng; so thêm nến với API Binance.

| Tầng | Pipeline cũ | Sau khi sửa |
|---|---|---|
| Silver | 53.437 / 235.970 nến bị lặp | 18.816 / 18.816 nến khớp, 0 lệch |
| Bronze | 8.201 message ghi hai lần | 0 cặp partition/offset trùng |
| Gold | 224 nến vô lý | 5.480 / 5.480 khung, 0 vô lý |
| MongoDB | 3.268 khóa trùng | 5.480 document cho 5.480 khóa |

- **So với Binance:** 168 nến mỗi coin, thiếu 1, 0 sai giá trị.
- **Rút ra:** tính lại từ Bronze chỉ kiểm được logic xử lý; phải so với nguồn gốc mới thấy dữ liệu thiếu.

### 15. Kiểm thử: chịu lỗi

| Sự cố | Kết quả | Đánh giá |
|---|---|---|
| Tắt MongoDB, tắt MinIO, kill driver | Batch được chạy lại; Silver 960/960, Gold 278/278, 0 lệch | Đạt |
| Cụm 2 laptop: kill worker, ngắt Wi-Fi, kill driver | 13.500 / 13.500 message, 0 trùng; worker chết được phát hiện sau khoảng 2 giây | Đạt |
| Kill rồi bật lại Spark Master | Phải khởi động lại driver: Master không có recovery mode | Chưa tự phục hồi |

- **Sơ đồ cụm:** laptop 1 chạy Kafka, MinIO, MongoDB, Spark Master, Worker 1 và driver; laptop 2 chạy Worker 2; hai máy nối qua Wi-Fi.
- **Giới hạn:** laptop 1 vẫn là điểm lỗi duy nhất.

### 16. Kiểm thử: hiệu năng

Đo 22 batch, 300 message mỗi phút, cấu hình đúng `docker-compose.yml` (driver 512 MB, 1 worker 2 core).

| Chỉ số | Trước | Sau |
|---|---|---|
| Thời gian batch | Tăng dần đến 253 s | 25–33 s, ổn định |
| Heap driver sau GC | Đến 488 MB, có lần hết bộ nhớ | 134–210 MB |
| GC mỗi 2 phút | Đến 113 s | 1–2 s |

| Nguyên nhân | Cách sửa |
|---|---|
| Silver, Gold bị tính lại 3–4 lần mỗi batch (`cache()` chỉ nạp một phần) | Tính một lần, giữ bằng `localCheckpoint` |
| Heap driver tăng khoảng 20 MB mỗi phút | `gc.collect()` cuối mỗi batch |
| Giao diện Spark giữ lịch sử 1.000 job | Giảm còn 100 job |

### 17. Chạy trọn hệ thống với dữ liệu thật

Dữ liệu Binance thật, 5 coin, 2 giờ 50 phút, 4 sự cố theo lịch, cách nhau 30 phút.

- **Ô số:**
  - 133 s độ trễ trung vị Gold khung 5 phút.
  - 0 dòng lệch khi tính lại từ Bronze.
  - 26/26 cảnh báo đến nơi, p95 5,3 giây.
- **Dòng thời gian** (độ cũ lớn nhất của dữ liệu; cả bốn đều tự phục hồi):
  - F1, tắt Ingestion 5 phút: 236 s.
  - F2, restart Kafka: 145 s.
  - F3, kill Spark 60 giây: 248 s.
  - F4, dừng toàn bộ 60 giây: 314 s.
- **Lỗi tìm ra và đã sửa:**
  - Mất nến khi ngắt ngắn: 9 → 0 nến mất.
  - Cảnh báo bị đếm hai lần: 10 → 5 bản ghi.
  - Trang History lỗi do pyarrow: đã ghim pyarrow 14.0.2.

### 18. Bài học kinh nghiệm

1. **WebSocket không gửi lại dữ liệu cũ.** Lấy bù phải bám theo nến cuối cùng nhận được (9 → 0 nến mất).
2. **Checkpoint chỉ bảo đảm ít nhất một lần.** Mọi bước ghi phải idempotent (8.201 → 0 bản trùng).
3. **Thống nhất định nghĩa chỉ báo trước khi code.** Chỉ báo khung 1 giờ phải tính trên nến 1 giờ (13.603 / 13.603 khớp).
4. **Đo nhiều giờ, không chỉ vài batch đầu.** Lỗi chậm dần chỉ lộ ra sau hàng chục batch (253 → 33 s).
5. **Lỗi phải hiện ra để được chạy lại.** Không ghi log rồi bỏ qua batch (3 sự cố, 0 lệch).

### 19. Kết luận và hướng phát triển

| Đạt được | Hạn chế | Hướng phát triển |
|---|---|---|
| Pipeline chạy liên tục, 0 lệch, 0 trùng so với số tính lại | Kafka 1 broker; Spark Master không có recovery mode | Kafka nhiều broker, Master HA bằng ZooKeeper |
| Tự phục hồi qua 4 loại sự cố khi chạy trọn hệ thống | Nến đến muộn không làm tính lại chỉ báo các nến sau | OPTIMIZE định kỳ cho các bảng thật |
| Phân tích 1 năm dữ liệu; truy vấn quét cả năm nhanh hơn 30–50 lần với Z-order so với chỉ OPTIMIZE | Chưa xử lý luồng trade và orderbook | Xử lý trade, orderbook; đưa job batch vào lịch chạy |

### 20. Xin cảm ơn

---

## Cần nhóm xác nhận

1. Sơ đồ kiến trúc ở slide 5 được vẽ lại theo chương 2 của báo cáo; Hoàng xem giúp có đúng với code không.
2. Slide 11 dùng luật mẫu ở mục 3.6 của báo cáo; Dương và Hoàng xem lại nội dung lưu trữ và cảnh báo.
3. Thời lượng trình bày có đúng khoảng 15 phút không? Nếu ngắn hơn, gộp slide 6 với 7 và slide 12 với 13.
