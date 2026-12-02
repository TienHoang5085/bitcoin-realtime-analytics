# Kịch bản kiểm thử toàn hệ thống (dữ liệu Binance thật, 3 giờ)

Mục tiêu: chạy **cả chuỗi** Binance → Ingestion → Kafka → Spark → Delta Lake/MongoDB → Dashboard và chuỗi cảnh báo, với dữ liệu thật trong 3 giờ. Trong lúc chạy, cố tình gây 4 sự cố rồi đo:

| Đo gì | Cách đo |
|---|---|
| **Độ trễ**: từ lúc nến đóng đến lúc có trong MongoDB | `aggregated_at - window_end` của từng khung 5 phút trong Gold |
| **Đủ dữ liệu**: so với chính Binance | So nến 1 phút trong Silver với API `klines` của Binance: thiếu, thừa, sai giá trị |
| **Đúng dữ liệu** | Tính lại Silver và Gold từ Bronze rồi so (script `tests/fault_tolerance/verify.py`) |
| **Độ tươi theo thời gian, nhất là quanh sự cố** | Cứ 30 giây ghi lại khung 5 phút mới nhất trong MongoDB |
| **Chuỗi cảnh báo** | Số cảnh báo ở Kafka, MongoDB và webhook; độ trễ từ lúc kích hoạt đến lúc webhook nhận |
| **Thời gian batch Spark** | Log của job Spark |

## An toàn dữ liệu

- Job Spark ghi vào `s3a://crypto-lake/e2e/` và database `crypto_analytics_e2e`. **Bảng thật không bị ghi.** Nếu job không ở đường dẫn e2e, `e2e.sh` tự dừng nó ngay.
- **Không gửi email.** Luật cảnh báo tạo qua API, nếu không ghi kênh, mặc định **gửi email tới Gmail của một thành viên nhóm cũ** (`alert_engine/api/models.py`). Script `mongo-seed` cũng tạo luật gửi email. Vì vậy:
  - Chỉ tạo luật bằng `e2e.sh rule`. Luật này dùng webhook gửi vào container nội bộ `webhook-sink`.
  - **Không chạy `mongo-seed`.**
- **Không bao giờ tạo lại container `kafka`**, vì nó không có volume, tạo lại là mất hết message. Không dùng `docker compose down`. `e2e.sh` chỉ dùng `start`, `stop`, `restart` cho Kafka.

## Chuẩn bị (trước buổi chạy 30 phút)

1. **Máy:** cần khoảng **7 GB RAM trống**. Toàn bộ hệ thống giới hạn khoảng 6,5 GB. Đóng trình duyệt nặng, Steam, các cửa sổ VS Code khác.
2. **Internet** ổn định: Ingestion lấy dữ liệu từ Binance, `measure` gọi API của Binance.
3. Lấy code về: `git fetch && git checkout test/e2e-system`.
4. Có image Spark `crypto-analytics/spark:latest`. Nếu chưa có thì tải file Nam gửi về rồi chạy `docker load -i spark-image.tar.gz`.
5. Lần đầu, `e2e.sh up` phải build 5 image (Ingestion, Alert, Dashboard), mất khoảng 5–10 phút và cần internet.
6. Chạy mọi lệnh trong **Git Bash**, tại thư mục gốc của repo.
7. Đồng bộ giờ máy (PowerShell Admin): `net start w32time; w32tm /resync /force`.
8. Cắm sạc, tắt chế độ Sleep (Settings → System → **Power & battery** trên Windows 11, **Power & sleep** trên Windows 10; đặt Sleep là **Never**) và không gập máy trong suốt buổi chạy.

## Phân vai

Một người chạy được cả buổi. Mọi địa chỉ `localhost` và lệnh `docker` chỉ dùng được trên máy đang chạy hệ thống.

**Trong buổi chạy: Hoàng làm một mình**
- Chạy các lệnh theo lịch (nên đặt báo thức), ghi giờ thật vào bảng kết quả.
- Chụp ảnh theo mục "Ảnh cần chụp", **xong trước lệnh `finish`**.
- Sau mỗi sự cố, xem Dashboard (http://localhost:8501) vài phút. Nến không lên lại thì báo nhóm ngay.
- Cuối buổi chạy `measure`, rồi nén `tests/e2e/out/` cùng ảnh chụp gửi nhóm.

**Sau buổi chạy: đọc lại log trong `tests/e2e/out/`**

| Người | Việc |
|---|---|
| **Hải Minh** | Đọc `logs/crypto-ingestion-service.log`, nhất là quanh F1: WebSocket có kết nối lại không, backfill có bù chỗ trống không |
| **Nam** | Đọc `logs/crypto-spark-unified.log` và `spark-report.txt` (thời gian batch, lỗi, chạy lại sau F3); viết phần kết quả |
| **Dương** | Xem lại ảnh Dashboard và MinIO, đưa vào báo cáo |

## Lịch chạy (T = lúc chạy `up`)

| Thời điểm | Lệnh (Git Bash, thư mục repo) | Theo dõi gì |
|---|---|---|
| T+0 | `tests/e2e/e2e.sh up` | Lần đầu, Spark xử lý dữ liệu cũ còn trong Kafka và dữ liệu backfill trước, nên vài batch đầu sẽ lâu |
| T+0 | Mở **terminal thứ hai**: `tests/e2e/e2e.sh probe`, để chạy suốt buổi | File `tests/e2e/out/probe.csv` tăng thêm dòng mỗi 30 giây |
| T+10 | `tests/e2e/e2e.sh rule` | In ra `e2e rules: 1`. Khoảng 5–10 phút sau, `tests/e2e/out/webhook.jsonl` có dòng đầu tiên |
| T+10 → T+30 | Không làm gì (mốc so sánh). Chụp Dashboard, Spark Master UI có worker, MinIO | Dashboard: chọn BTCUSDT, khung 5m, thấy nến mới |
| **T+30** | `tests/e2e/e2e.sh fault ingestion 300` (lệnh chờ 5 phút rồi tự bật lại) | Lúc bật lại, Dashboard có nến mới trở lại (log Ingestion đọc sau) |
| **T+60** | `tests/e2e/e2e.sh fault kafka` | Ingestion và Spark có tự kết nối lại không, có lỗi kéo dài không |
| **T+90** | `tests/e2e/e2e.sh fault spark` | Spark chạy lại từ checkpoint |
| **T+120** | `tests/e2e/e2e.sh fault all` (dừng hết 60 giây, rồi bật lại theo thứ tự) | Tất cả phục hồi mà không ai phải can thiệp |
| T+120 → T+170 | Không làm gì | Độ tươi trở về bình thường |
| T+170 | Ctrl+C ở terminal `probe`, rồi chạy `tests/e2e/e2e.sh finish` (khoảng 5 phút) | Lệnh này lưu log của mọi container vào `tests/e2e/out/logs/` |
| T+180 | `tests/e2e/e2e.sh measure` (khoảng 5–10 phút) | Kết quả nằm trong `tests/e2e/out/measure.txt` và `spark-report.txt` |
| Cuối buổi | `tests/e2e/e2e.sh down` | |

Mọi sự cố đều được ghi giờ vào `tests/e2e/out/events.log`. Nếu sự cố nào làm lệch lịch thì cứ chạy tiếp; `measure` tự đọc giờ từ file này.

## Kỳ vọng và tiêu chí đạt

| Hạng mục | Đạt khi | Ghi chú |
|---|---|---|
| Độ trễ Gold 5 phút (p95) | Dưới 3 phút khi không có sự cố | Chu kỳ trigger 2 phút cộng thời gian batch khoảng 30 giây |
| Đủ dữ liệu so với Binance | Thiếu 0 nến | Nếu có nến thiếu, `MISSING` cho biết Bronze có bản đã đóng không. Không có tức là lỗi ở Ingestion |
| Sai giá trị so với Binance | 0 | |
| `verify.py` | Mọi dòng `mismatch`, `missing`, `duplicated` bằng 0 | |
| F1 Ingestion | Sau khi bật lại, khoảng trống 5 phút được backfill bù | Đây là chỗ từng thiếu nến ngày 25/11 |
| F2 Kafka | Mọi thành phần tự kết nối lại | |
| F3 Spark | Chạy lại từ checkpoint, không trùng dữ liệu | Đã thử riêng trước đây (L10) |
| F4 Cả hệ thống | Tự phục hồi | |
| Cảnh báo | Webhook nhận đều đặn khoảng 5 phút một lần (theo cooldown); độ trễ p95 dưới 30 giây | Luật "close > 0" luôn đúng, chỉ để chứng minh chuỗi chạy được |

### Những điểm đã biết trước, cần ghi lại nếu xảy ra
- Mỗi cảnh báo được ghi **hai lần** vào `alert_events` của MongoDB: một lần từ Spark, một lần từ `alert-api`. `measure` tách riêng hai nguồn này.
- `trigger_count` có thể bị cộng hai lần, vì cả Spark và `alert-api` đều cập nhật.
- Nếu Spark dừng đúng lúc đang gửi cảnh báo, cảnh báo có thể lặp.

## Kết quả buổi chạy 2026-12-02 23:14 → 2026-12-03 02:04 (giờ VN)

Chạy trên máy Nam (15,2 GB RAM), một worker. Các mốc dưới là giờ UTC.

| Hạng mục | Kết quả | Đạt |
|---|---|---|
| Thời gian | 2 giờ 50 phút (16:14 → 19:04), 4 sự cố đúng lịch | ✅ |
| Độ trễ Gold 5m khi không sự cố | p50 133 giây, lớn nhất 140 giây | ✅ (dưới 3 phút) |
| Độ trễ Gold 5m kể cả lúc sự cố | p95 209 giây, lớn nhất 317 giây (khung 16:40, trong F1) | |
| Nến 1 phút so với Binance | 168 nến mỗi coin, **thiếu 1 (18:14)**, 0 thừa, 0 giá trị sai | ❌ 1 nến |
| Gold 5m so với Binance | 33 khung mỗi coin, **1 khung sai (18:10)** do thiếu nến 18:14 | ❌ |
| `verify.py` (tính lại từ Bronze) | Silver 34.056, Gold 9.890, MongoDB 9.890: 0 dòng lệch, 0 bản trùng ở Bronze | ✅ |
| Thời gian batch Spark | 85 batch, trung bình 50 giây, lớn nhất 104 giây | ✅ (dưới 2 phút) |
| F1 kill Ingestion 5 phút | Độ cũ lớn nhất 236 giây; backfill bù đủ 30 nến | ✅ |
| F2 khởi động lại Kafka | Không ảnh hưởng đáng kể (độ cũ lớn nhất 145 giây) | ✅ |
| F3 kill job Spark 60 giây | Độ cũ lớn nhất 248 giây, tự phục hồi | ✅ |
| F4 dừng toàn bộ | Độ cũ lớn nhất 314 giây, tự phục hồi, **mất nến 18:14** | ⚠️ |
| Cảnh báo | 26 ở Kafka, 26 webhook nhận được; độ trễ p50 3,9 giây, p95 5,3 giây | ✅ |
| Dữ liệu thật | Không đổi | ✅ |

**Lỗi tìm được**
1. **Ngắt dưới 2 phút thì mất nến.** `ingestion/startup_backfill.py` bỏ qua backfill nếu khoảng ngắt dưới 120 giây, vì cho rằng WebSocket sẽ lo. Ở F4, log ghi "Gap is only 101 seconds (< 2 min). No backfill needed", nhưng WebSocket không gửi lại nến đã đóng. Kết quả là mất nến 18:14 của cả 5 coin. Nguyên nhân này **chưa giải thích được** các khoảng thiếu dài của ngày 25/11 (ví dụ 09:02–09:10).
2. **Thiếu một nến làm Gold sai mà không ai báo.** Khung 18:10 có `close`, `volume`, `trade_count` sai ở cả 5 coin. `verify.py` không thấy vì nó tính lại từ chính Bronze; chỉ so với Binance mới lộ.
3. **Cảnh báo đếm hai lần.** `trigger_count` = 52 cho 26 cảnh báo, `alert_events` có 52 bản (26 từ Spark, 26 từ `alert-api`).
4. **Trang History của Dashboard bị crash** (`pyarrow requires NumPy 2.0`) khi có cảnh báo.
5. `Ingestion` ghi lỗi vô hại khi tắt: `scheduler.shutdown` bị gọi hai lần.

**Cách đọc số đo:** độ trễ tính đến lúc Spark tính xong Gold (`aggregated_at`), chưa gồm vài giây ghi vào MongoDB. Chu kỳ trigger 2 phút là phần lớn của độ trễ.

## Ảnh cần chụp cho báo cáo
Chụp **trước lệnh `finish`**, vì lệnh này tắt Dashboard và Spark. Bộ ảnh đầu chụp ở T+10 → T+30.

- Dashboard (BTCUSDT 5m, có chỉ báo). Chụp thêm một ảnh sau F4 để thấy hệ thống đã phục hồi.
- Spark Master UI có worker và ứng dụng đang chạy.
- Spark UI: trang Structured Streaming (http://localhost:4040 nếu cổng đó đang mở).
- MinIO Console, thư mục `crypto-lake/e2e/lakehouse`.
- Một dòng trong `webhook.jsonl`.

## Sau buổi chạy
- Dữ liệu e2e được giữ lại để làm bằng chứng. Thư mục `tests/e2e/out/` không commit; nên nén lại rồi gửi nhóm.
- Lần sau, nếu chạy `docker compose up` **không kèm** `docker-compose.e2e.yml`, Compose sẽ tạo lại `spark-unified-job`, `alert-api` và `dashboard` với cấu hình thật, tức là ghi vào bảng thật. Chỉ làm vậy khi thật sự muốn.
