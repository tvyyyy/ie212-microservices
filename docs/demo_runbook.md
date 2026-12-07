# Kịch bản Demo Trực tiếp và Hướng dẫn Bảo vệ Đồ án (`T37, T38, T44`)

- **Học phần:** IE212 — Công nghệ Dữ liệu lớn (Trường Đại học Công nghệ Thông tin, ĐHQG-HCM)
- **Nhóm thực hiện:** Trần Ngọc Gia Huy (`24520703`) và Nguyễn Thúy Vy (`24522071`)
- **Ngày bảo vệ cuối kỳ:** `17/12/2026`
- **Phạm vi dữ liệu trình diễn:** Lượt chạy toàn vẹn 12 giờ (`full_12h_production`) trên tập dữ liệu Alibaba `cluster-trace-microservices-v2021` (38 gói telemetry OSS + 200 phân vùng `CASPER Shuffled v2021`), mã định danh huấn luyện `train_a6972331392645269fd8d4ad8a73a761`.

---

## 1. Chuẩn bị Môi trường Ngoại tuyến trước Giờ Bảo vệ

Ứng dụng `dashboard/app.py` được thiết kế để vận hành hoàn toàn ngoại tuyến (offline) trên máy thuyết trình `8 GB RAM`, không yêu cầu khởi động Docker, MinIO hay PySpark. Toàn bộ số liệu, biểu đồ và đường dự báo tập Test được nạp trực tiếp từ thư mục `reports/` và gói kết quả gọn `artifacts/full12h/` (trong đó lát cắt `artifacts/full12h/models/predictions_test_only.parquet` nặng `25,54 MiB` chứa `1.730.764` dòng dự báo tập Test được truy vấn theo từng dịch vụ bằng `DuckDB` in-memory).

### 1.1 Kiểm tra nhanh trạng thái dữ liệu và cổng kiểm toán `T45c`

Từ thư mục gốc workspace điều phối, xác nhận cổng hậu kiểm `T45c` đạt `PASS` (`0` lỗi, đủ `13` báo cáo nền, `18` bảng và `12` hình hậu 12h):

```powershell
python tools\verify_t45c_post_12h.py
```

Kiểm tra sự hiện diện của lát dự báo tập Test phục vụ biểu đồ tương tác ở Tab 3 (đứng tại thư mục gốc repository `ie212-microservices`):

```powershell
Test-Path artifacts\full12h\models\predictions_test_only.parquet
```

### 1.2 Khởi động ứng dụng Streamlit

Mở PowerShell tại thư mục gốc repository `ie212-microservices` (bắt buộc đứng đúng thư mục này để đường dẫn mặc định `artifacts` và `reports` tự động phân giải sang `artifacts\full12h` và `reports`):

```powershell
.\.venv\Scripts\streamlit.exe run dashboard/app.py --server.port 8501 --browser.gatherUsageStats false
```

- Địa chỉ trình duyệt cục bộ: `http://127.0.0.1:8501`
- Mức tiêu thụ bộ nhớ thực đo trên máy `8 GB RAM` khi duyệt qua cả 4 tab và đổi dịch vụ tương tác: `Current RSS` dao động `166–216 MB`, `Peak Working Set` toàn cây tiến trình Streamlit đạt `252,34 MB` (dưới `3,2%` tổng RAM hệ thống), thời gian phản hồi mỗi thao tác dưới `1–2` giây.
- Nếu cổng `8501` đang bận trên máy phòng bảo vệ, thay bằng `--server.port 8502`.

### 1.3 Dọn tiến trình sau khi kết thúc demo

Nhấn `Ctrl+C` tại cửa sổ PowerShell chạy Streamlit và kiểm tra xác nhận cổng `8501` đã giải phóng:

```powershell
Get-NetTCPConnection -LocalPort 8501 -State Listen -ErrorAction SilentlyContinue
```

---

## 2. Kịch bản Demo Trực tiếp 6 Phút (Khung chuẩn 5–7 Phút)

| Phân đoạn | Thời lượng | Khu vực giao diện | Thao tác chính và thông điệp cốt lõi |
|---|---|---|---|
| **Mở đầu & Tab 1** | `0:00 – 1:15` (75 giây) | Sidebar + `1. Overview & Data Quality` | Xác nhận `full_12h_production`, đối chiếu kiểm toán dữ liệu `T06/T10`, phễu `Common Cohort` (`1.303` dịch vụ metric -> `1.203` dịch vụ cohort) và hai cổng chống rò rỉ `T45a/T45b`. |
| **Tab 2 (RQ1)** | `1:15 – 2:45` (90 giây) | `2. RQ1 Call-Graph Topology` | Trình bày cấu trúc đồ thị `12.647` dịch vụ, phân phối `Burr XII`, mức tập trung tải `Gini = 0,9690`, đổi tiêu chí xếp hạng `pagerank -> total_degree` và đối chiếu phi nhân quả `T36`. |
| **Tab 3 (RQ2)** | `2:45 – 4:30` (105 giây) | `3. RQ2 Latency Forecasting (A..C)` | Phân tích ablation 5 bậc `A -> C` trên `123.626` dòng Test, đổi dịch vụ trực tiếp từ `predictions_test_only.parquet` để vẽ quỹ đạo dự báo và nêu mở rộng `T39` trên `68` super-services. |
| **Tab 4 (RQ3)** | `4:30 – 6:00` (90 giây) | `4. RQ3 Engine Benchmarks` | Chỉ ra cổng đối soát checksum `Output Equivalence`, so sánh `DuckDB 2.0.1`, `PySpark 4.1.4` và `Pandas 2.3.3` về độ trễ, `Peak RSS` và mở rộng `1..8` lõi. |

---

### 2.1 Phút `0:00 – 1:15` | Sidebar và `Tab 1: 1. Overview & Data Quality`

1. **Thao tác trên giao diện:**
   - Chỉ vào khung `Data Roots` ở Sidebar bên trái và thanh trạng thái màu xanh ngay dưới tiêu đề chính.
   - Cuộn tuần tự qua 3 cụm nội dung của Tab 1: `Audited Sample Data Profiling (T06) & Silver Acceptance (T10)`, `Chronological Split Boundaries & Common Cohort Funnel` và `Anti-Leakage Stage Gates (T45a & T45b)`.
2. **Số liệu thực nghiệm cần nhấn mạnh:**
   - Sidebar hiển thị `Resolved artifacts root: artifacts\full12h` và thanh trạng thái xác nhận `Provenance Scope: full_12h_production` (toàn bộ dữ liệu trình diễn đến từ lượt chạy thực 12 giờ, không còn bất kỳ dữ liệu giả lập `SYNTHETIC` nào).
   - Ở cụm `T06 & T10`: nhóm đã kiểm toán các bẫy dữ liệu đặc thù của Alibaba trước khi mở rộng lên 12 giờ — cụ thể là gom chu kỳ `30s -> 60s` theo `floor(timestamp / 60000)` cho `Node` và `MSResource` với hệ số nhân dòng đúng bằng `1.0` (`0` dòng rơi vào quarantine, độ phủ khóa `MSRTQps -> MSResource` đạt `99,98%` và `MSResource -> Node` đạt `100%`), đồng thời gắn cờ `246.620` bản ghi `HTTP_MCR == HTTP_RT` (Alibaba Issue #120) và `45,66%` lời gọi `mq` có `RT < 0` trên mẫu kiểm định.
   - Ở cụm `Split Boundaries & Common Cohort`:
     - Cửa sổ 12 giờ gồm `721` mốc phút (`60.000` ms đến `43.260.000` ms), chia theo trình tự thời gian nghiêm ngặt `70/15/15` tương ứng `505` phút Train / `108` phút Validation / `108` phút Test; `180` phút đầu (`graph_warmup_end_minute = 10.800.000` ms) chỉ dùng để khởi động đồ thị trong tập Train.
     - Toàn tập 12 giờ ghi nhận `1.303` dịch vụ có telemetry (`total_service_count = 1303`, giao thoa `1.049` dịch vụ = `80,51%` với `12.662` dịch vụ xuất hiện trong `200` phân vùng CASPER `99.716.385` dòng thô / `70.367.228` `calls_canonical`). Sau khi lọc nhãn hợp lệ, bỏ vùng warmup và khóa giao nhau giữa các bậc đặc trưng `A..C`, tập `Common Cohort` giữ lại `627.414` dòng trên `1.203` dịch vụ (`378.492` Train / `125.296` Validation / `123.626` Test), với `0` dòng bị rớt thêm khi mở rộng từ `A` sang `B` và `C`.
   - Ở cụm `Stage Gates`: `T45a` đạt `PASS` tuyệt đối trên cả 6 hạng mục kiểm tra (`0` vi phạm, bao gồm khóa cấm biểu thức `node_cpu - sum(container_cpu)` theo Alibaba Issue #119); `T45b` đạt `PASS` trên toàn bộ `1.730.764` dòng dự báo Test (`14` cấu hình mô hình x `123.626` dòng), bảo đảm mọi phép so sánh mô hình đều tính trên cùng chỉ mục dịch vụ–phút.

---

### 2.2 Phút `1:15 – 2:45` | `Tab 2: 2. RQ1 Call-Graph Topology`

1. **Thao tác trên giao diện:**
   - Nhấp chọn `2. RQ1 Call-Graph Topology`.
   - Chỉ vào bảng `Gold call-graph topology & Luo et al. (2021) comparison` và bảng `Topology & Trace Completeness Sensitivity`.
   - Tại bảng xếp hạng dịch vụ trọng yếu, mở hộp chọn `Rank services by`, chuyển từ `pagerank` sang `total_degree` (có thể kết hợp kéo thanh trượt `Services to display` hoặc nhập chuỗi lọc vào `Filter by service ID` để minh họa truy vấn tương tác trên bảng `12.647` dịch vụ).
   - Cuộn xuống hai bảng `T36` (`Centrality Tiers vs. Telemetry Load / Latency`, `Spearman Rank Correlations`) và 5 biểu đồ RQ1 ở cuối trang.
2. **Số liệu thực nghiệm cần nhấn mạnh:**
   - Đồ thị phụ thuộc mô tả toàn cửa sổ 12 giờ (`descriptive_full_window`) gồm `12.647` nút dịch vụ (đã loại self-loop) và `34.847` cạnh có hướng (`35.259` cạnh trước khi loại self-loop), tổng hợp từ `2.082.546` trace.
   - **Khớp phân phối kích thước đồ thị lời gọi (`luo_fig3a_callgraph_size_burr_fit.png`):** trên `2.058.970` trace sau cắt đuôi rời rạc 99% (`cutoff = 72`), phân phối `Burr XII` (`c = 3,9388`, `k = 0,2782`, `lambda = 3,7908`) đạt `AIC = 13.015.464,7` và khoảng cách `discrete KS = 0,0255`, tốt hơn rõ rệt so với `LogNormal` (`KS = 0,0839`), `Exponential` (`KS = 0,1591`) và `Discrete Power-Law` (`KS = 0,2192`), phù hợp với nhận định của Luo et al. (SoCC 2021).
   - **Mức tập trung tải và kiểm định độ nhạy (`luo_fig4_degree_4curves.png`, `rq1_sensitivity.csv`):** phân phối lời gọi đến rất lệch với `Gini = 0,9690`; riêng `Top-1%` dịch vụ nhận `76,85%` và `Top-5%` nhận `92,75%` tổng lời gọi đến. Khi lọc chỉ giữ nhánh `stateless_only`, đồ thị co lại từ `12.647` xuống `3.177` dịch vụ (`11.397` cạnh) nhưng cấu trúc tập trung tải hầu như không đổi (`Gini = 0,9656`, `Top-5% = 90,96%`). Về chất lượng trace, chỉ `13,43%` trace (`279.747 / 2.082.546`) đầy đủ cấu trúc cây (kích thước trung bình `6,71`, độ sâu trung bình `4,63` so với `11,69` và `6,80` trên toàn bộ trace), còn kiểm định hội tụ theo `50 -> 100 -> 150 -> 200` phân vùng cho thấy kích thước trung bình ổn định quanh `11,69` ngay từ `25%` số phân vùng.
   - **Đối chiếu phi nhân quả Centrality – Telemetry (`T36`, `rq1_centrality_vs_latency_load.png`):** trên `1.047` dịch vụ khớp khóa, `PageRank` (`SinkHandling.DistributeSinks`) và `in_degree` tương quan thuận có ý nghĩa thống kê với tải thông lượng `mean_mcr` (`Spearman rho = 0,3924`, `p_holm = 7,07e-36` đối với `PageRank`; trung vị `MCR` nhóm `Top-10% PageRank` đạt `9.668,07` so với `150,72` ở nhóm `Bottom-50%`), trong khi tương quan với độ trễ trung bình `mean_rt_ms` rất yếu (`rho = -0,0926`, `p_holm = 0,0378`). Điều này cho thấy các nút trung tâm cấu trúc được đầu tư thông lượng phục vụ cao hơn nhưng không đồng nghĩa luôn có độ trễ trung bình cao hơn.

---

### 2.3 Phút `2:45 – 4:30` | `Tab 3: 3. RQ2 Latency Forecasting (A..C)`

1. **Thao tác trên giao diện:**
   - Nhấp chọn `3. RQ2 Latency Forecasting (A..C)`.
   - Chỉ vào bảng tổng hợp `rq2_metrics_summary` và bảng kiểm định cặp `Holm-Bonferroni Paired Wilcoxon & 15-min Moving-Block Bootstrap Contrasts`.
   - Nhấp mở hộp chọn `Inspect Test Service Forecast Trajectory` (`200` dịch vụ tập Test được nạp từ `predictions_test_only.parquet`), chọn sang một dịch vụ khác (ví dụ từ `002251d4...` sang `0023afa7...`) để biểu đồ đường cập nhật trực tiếp quỹ đạo `y_true` cùng 5 bậc dự báo `LightGBM (A, A_id, B, B_dynamic, C)`.
   - Cuộn xuống 3 biểu đồ RQ2 và khung JSON `Conditional Super-Service p95 & Hypothetical SLO Alert Extension`.
2. **Số liệu thực nghiệm cần nhấn mạnh:**
   - Thiết kế chống rò rỉ: khác với đồ thị toàn cửa sổ ở RQ1, bậc `B` (`60` đặc trưng, kế thừa `A_id`) tính centrality `NetworKit` trên các lát cắt đồ thị nhân quả tích lũy mỗi `60` phút trước thời điểm `t` (khóa trần tại `train_end_minute`), bậc `B_dynamic` (`67` đặc trưng) bổ sung tín hiệu lan truyền lân cận 1-hop tại đúng phút `t` (tải caller thượng nguồn và độ trễ callee hạ nguồn chuẩn hóa theo Train), và bậc `C` (`76` đặc trưng) bổ sung áp lực đồng trú vật lý `coloc_other_*` không vi phạm Issue #119.
   - **Kết quả dự báo trên `Common Cohort` (`123.626` dòng Test, `1.171` dịch vụ đủ `>= 20` mẫu Test):**
     - `Global LightGBM` (`log1p`) ở bậc đặc trưng tự thân `A` (`47` đặc trưng lag/rolling) đạt `pooled MAE = 4,3230 ms` (`sMAPE = 9,08%`, `macro MAE = 4,6464 ms`), vượt rõ baseline `persistence` (`pooled MAE = 4,9450 ms`, `macro MAE = 5,2954 ms`) và nhỉnh nhẹ hơn `moving_average_5m` (`pooled MAE = 4,3473 ms`, `macro MAE = 4,7697 ms`).
     - Các bậc mở rộng của `LightGBM` đạt `pooled MAE` lần lượt: `A_id = 4,4742 ms`, `B = 4,4932 ms`, `B_dynamic = 4,5102 ms`, `C = 4,4605 ms`. Ở chế độ đột biến `spike` (`11.133` dòng vượt ngưỡng P95 Validation), các đường trung bình trượt ngắn hạn (`persistence = 9,6060 ms`, `moving_average_5m = 9,6982 ms`) phản ứng bám đỉnh nhanh hơn mô hình cây toàn cục (`LightGBM A = 11,1014 ms`).
     - Việc bổ sung đồng trú từ `B_dynamic -> C` giúp `LightGBM` giảm nhẹ `pooled MAE` từ `4,5102 ms` xuống `4,4605 ms` (`pooled_delta_mae = +0,0497 ms`, `95% moving-block bootstrap CI = [+0,0299, +0,0674] ms`), tuy nhiên kiểm định cặp theo dịch vụ (`1.187` dịch vụ) cho `Wilcoxon p_holm = 0,0528` nên chưa đạt ngưỡng ý nghĩa `0,05`. Đây là kết quả thực nghiệm trung thực: ở bước dự báo ngắn `1 phút` trên độ trễ trung bình gộp theo phút, chuỗi tự hồi quy nội tại của chính dịch vụ đã nắm giữ phần lớn tín hiệu dự báo.
     - Mô hình tuyến tính `Ridge` trên không gian `log1p` có `pooled MAE` rất lớn (`5.910,42 ms` đến `64.926,93 ms`) do một số điểm ngoại lai tuyến tính khi biến đổi ngược qua hàm mũ `expm1` bị khuếch đại bậc mũ.
   - **Mở rộng có điều kiện `T39` (`super_service_extension`):** trên `68` super-services thỏa ngưỡng mật độ lời gọi tập Train (trung bình `175,34` lời gọi/dịch vụ-phút, bán kính khoảng tin cậy nhị thức P95 `0,0323`, `4.463` dòng Test), nhãn `P95` tính trực tiếp từ `callee_rt_ms` của lời gọi `rpc` đạt `MAE = 22,9643 ms` (`RMSE = 61,2633 ms`); tác vụ phát hiện vượt ngưỡng `hypothetical_slo_threshold` (đặt tại phân vị `0,90` tập Train, tỷ lệ dương tính thực tế `9,81%`) đạt `PR-AUC = 0,0791`. Cần nhấn mạnh `hypothetical_slo_threshold` là ngưỡng vượt độ trễ giả định phục vụ đánh giá thực nghiệm, không phải cam kết SLA thực tế của Alibaba.

---

### 2.4 Phút `4:30 – 6:00` | `Tab 4: 4. RQ3 Engine Benchmarks`

1. **Thao tác trên giao diện:**
   - Nhấp chọn `4. RQ3 Engine Benchmarks`.
   - Chỉ vào khung JSON `Output Equivalence Checksum Audit`, sau đó thao tác trên bảng `rq3_benchmark_summary` (nhấp nút `Search` trên thanh công cụ bảng để lọc nhanh theo `aggregate_edges` hoặc `join_metrics_resources_host`, hoặc nhấp `Show/hide columns` để cho hội đồng thấy đầy đủ các cột `t_init_sec`, `t_exec_median_sec`, `peak_rss_mb`, `spill_mb`, `speedup`).
   - Đối chiếu 3 biểu đồ tổng kết ở cuối trang (`rq3_latency_by_fraction.png`, `rq3_peak_rss_by_fraction.png`, `rq3_core_scaling_speedup.png`).
2. **Số liệu thực nghiệm cần nhấn mạnh:**
   - Toàn bộ phép đo RQ3 chạy trong tiến trình con cô lập (`subprocess`), lấy mẫu `Peak RSS` cây tiến trình mỗi `25 ms` và chỉ chấp nhận số đo thời gian sau khi vượt qua kiểm tra đối soát `row_count`/checksum (`equivalence_all_passed = true` trên cả 8 cặp đối chứng).
   - **So sánh theo quy mô dữ liệu (`size_scaling`, 4 lõi):**
     - Ở mức `10%`, `DuckDB 2.0.1` có chi phí khởi tạo không đáng kể (`t_init = 0,11–0,19 s` so với `11,67–12,90 s` khởi tạo JVM của `PySpark 4.1.4`) và thời gian thực thi trung vị nhanh hơn rõ rệt trên cả 3 tác vụ: `aggregate_metrics` (`14,45 s` so với `117,06 s`, `85.353` dòng), `join_metrics_resources_host` từ bảng 30s gốc (`18,54 s` so với `136,78 s`, `85.353` dòng) và `aggregate_edges` (`1,73 s` so với `6,46 s`, `19.539` dòng).
     - Ở mức `100%` trên tác vụ tổng hợp đồ thị `aggregate_edges` (`35.259` cạnh), `DuckDB` hoàn thành trong `25,71 s` với `Peak RSS = 336,30 MB`, so với `50,16 s` và `1.681,96 MB` của `PySpark`. Ở tác vụ ghép ba bảng lớn `join_metrics_resources_host` mức `50%` (`422.540` dòng), `DuckDB` hoàn thành trong `266,76 s` (`Peak RSS = 4.931,95 MB`), trong khi ở mức `100%` cả `PySpark` và `DuckDB` đều chạm ngưỡng `timeout` đặt trước cho một lượt chạy đơn máy.
     - `Pandas 2.3.3` chạm ngưỡng bảo vệ bộ nhớ `oom` (`Peak RSS ~ 5.889–5.930 MB`, vượt ngưỡng an toàn `1,15x` giới hạn `5 GB` dành cho công cụ in-memory) ngay từ quy mô `10%` trên cả 3 workload.
   - **Quét số lõi (`core_scaling` `1 -> 2 -> 4 -> 8` lõi ở mức `100% aggregate_edges`):** `PySpark 4.1.4` thể hiện khả năng mở rộng theo số lõi nhất quán từ `107,68 s` (1 lõi, `1.124,52 MB`) xuống `54,06 s` (2 lõi, `speedup = 1,992x`), `30,84 s` (4 lõi, `3,492x`) và `20,60 s` (8 lõi, `5,226x`, `2.377,33 MB`). `DuckDB` đạt tốc độ đơn lõi nhanh hơn (`72,09 s`, chỉ tốn `238,32 MB` RAM), nhưng dưới giới hạn bộ nhớ khắt khe của tiến trình con trên máy đơn đã phát sinh trạng thái `oom_or_failed` ở các điểm quét `2/4/8` lõi của lượt chạy này — cho thấy sự đánh đổi thực tế giữa tốc độ gọn nhẹ của công cụ OLAP nhúng và tính chịu tải phân mảnh ổn định của `PySpark`.

---

## 3. Hướng dẫn Trả lời Câu hỏi Phản biện Trọng tâm (Q&A Defense Guide)

### Câu 1: Ranh giới lưu trữ thực tế của kiến trúc Data Lakehouse trong đồ án là gì, có phải mọi bảng đều nằm trong Apache Iceberg không?

- **Trả lời trực diện:** Không phải mọi bảng đều nằm trong Iceberg; nhóm thiết kế và mô tả trung thực kiến trúc **Single-Host Hybrid Python Data Lakehouse** phù hợp tài nguyên máy đơn.
- **Chi tiết kỹ thuật:** `Apache Iceberg 1.11.0` thông qua `Iceberg REST Catalog` và `MinIO` (vận hành bằng `PySpark 4.1.4` với `S3FileIO`) quản lý chính xác **8 bảng telemetry tầng Silver** (`node`, `ms_resource`, `ms_rt_qps`, 3 bảng `*_quarantine`, `node_minute` và `ms_resource_minute`). Đối với dữ liệu lời gọi `200` phân vùng CASPER (`99,72` triệu dòng), `DuckDB` đảm nhận quét và sắp xếp phân vùng theo `traceid`, còn tầng `Python/PyArrow` (`silver/calls.py`, `silver/traces.py`) thực hiện chuẩn hóa 6 `rpctype`, ghép cặp hai phía caller–callee và kiểm định cây trace rồi xuất ra **ZSTD Parquet snapshot** (`calls_canonical`, `calls_ambiguous`, `trace_validation`). Tương tự, các bảng tầng Gold, đặc trưng RQ1/RQ2 và các tập con benchmark RQ3 đều đọc/ghi trên **ZSTD Parquet snapshot** đã kiểm chứng checksum để tách bạch chi phí tính toán khỏi chi phí mạng S3/REST cục bộ.

### Câu 2: Làm thế nào nhóm đảm bảo đặc trưng đồ thị ở RQ2 không bị rò rỉ thông tin tương lai (data leakage) từ đồ thị toàn cửa sổ 12 giờ của RQ1?

- **Trả lời trực diện:** Đồ thị `descriptive_full_window` của RQ1 bị cấm tuyệt đối không được nối vào bảng đặc trưng RQ2; hai luồng dữ liệu được tách rời từ thiết kế và kiểm soát tự động bằng hai cổng `T45a` và `T45b`.
- **Chi tiết kỹ thuật:** Ở RQ2, bậc `B` chỉ xây dựng các lát cắt đồ thị nhân quả tích lũy theo bước `60` phút từ các lời gọi có `timestamp_ms < cutoff_k <= t` và khóa trần cấu trúc tại `train_end_minute` (`30.300.000` ms, tổng cộng 10 snapshot từ `3.660.000` ms đến `30.300.000` ms); dịch vụ chưa xuất hiện trong đồ thị Train được gắn cờ tường minh `is_unseen_in_graph`. Bậc `B_dynamic` chỉ dùng thông lượng caller và độ trễ callee quan sát tại phút `t` (chuẩn hóa z-score bằng trung bình và độ lệch chuẩn của tập Train) để dự báo cho phút `t + 1`. Mọi thống kê định danh ở `A_id` (`train_service_mean_rt`, `p50`, `std`, `mean_mcr`) và ngưỡng `spike` / `super-services` đều chỉ khớp trên tập Train hoặc Validation, hoàn toàn không chạm tập Test.

### Câu 3: Vì sao ở RQ2, việc thêm đặc trưng đồ thị (`B`, `B_dynamic`) và đồng trú (`C`) không làm giảm `pooled MAE` của `Global LightGBM` xuống thấp hơn bậc đặc trưng tự thân `A` (`4,3230 ms`)?

- **Trả lời trực diện:** Ở bước dự báo rất ngắn `1 phút` trên độ trễ trung bình gộp theo dịch vụ–phút (`mean_rt(s, t+1)`), quán tính tự hồi quy nội tại (lag `1..15` phút và rolling `5/15/30` phút của chính dịch vụ đó trong bậc `A`) đã giải thích phần lớn phương sai ngắn hạn, trong khi việc ghép thêm hàng chục chiều đồ thị tĩnh/bán tĩnh và đồng trú làm tăng phương sai ước lượng cây trên các dịch vụ có phân phối tải không đồng nhất.
- **Chi tiết kỹ thuật:** Trên tập Validation, bậc `C` thực tế đạt `val_mae` thấp nhất trong 5 bậc LightGBM (`4,3396 ms` so với `4,3787 ms` của `A`), chứng tỏ quá trình chọn siêu tham số Validation-only hoạt động nhất quán; nhưng khi sang tập Test ở cuối cửa sổ 12 giờ (có dịch chuyển chế độ tải), bậc `A` tổng quát hóa gọn hơn (`4,3230 ms` so với `4,4605 ms` của `C`). Đáng chú ý, riêng bước bổ sung đồng trú vật lý `B_dynamic -> C` vẫn cải thiện nhẹ sai số gộp (`4,5102 -> 4,4605 ms`), gợi mở rằng tín hiệu đồng trú host hữu ích hơn khi xét tương tác với cấu trúc động thay vì đứng riêng lẻ.

### Câu 4: Vì sao mô hình tuyến tính `Ridge` lại có `MAE` lên tới hàng chục nghìn mili-giây trong bảng tổng hợp RQ2?

- **Trả lời trực diện:** Nguyên nhân đến từ sự kết hợp giữa mô hình tuyến tính toàn cục trên tập đặc trưng đa tỷ lệ (`1.203` dịch vụ khác biệt hàng nghìn lần về `MCR` và bậc đồ thị) với phép biến đổi mục tiêu `log1p`.
- **Chi tiết kỹ thuật:** Để giữ cùng một quy ước mục tiêu không âm với `LightGBM`, `Ridge` được khớp trên `z = log1p(y)` với hệ số điều chuẩn chọn trên tập Validation (`alpha = 100.0`), sau đó suy ngược về thang mili-giây bằng `y_hat = expm1(z_hat)`. Chỉ cần một tỷ lệ nhỏ dòng có tổ hợp tuyến tính đặc trưng ngoại lai làm `z_hat` vọt lên `12–16`, hàm mũ `expm1` sẽ phóng đại dự báo thành hàng trăm nghìn mili-giây, kéo `pooled MAE` và `RMSE` tăng mạnh (trong khi trung vị độ lệch tuyệt đối theo từng dịch vụ `median_service_delta_mae` giữa các bậc của `Ridge` chỉ ở mức `0,01–0,30 ms`). Kết quả này củng cố lý do lựa chọn mô hình cây phân hoạch ngưỡng (`LightGBM`) cho telemetry microservices đuôi nặng.

### Câu 5: Vì sao trong báo cáo chất lượng dữ liệu `data_quality_v1.md`, tỷ lệ `Clean Traces` bằng `0,00%` và `Structurally Complete Traces` chỉ đạt `13,43%`?

- **Trả lời trực diện:** Đây là đặc tính thực chứng của dữ liệu `Alibaba cluster-trace-microservices-v2021` (đã được Huye et al., ACM/SPEC ICPE 2024 hệ thống hóa), không phải lỗi của pipeline chuẩn hóa.
- **Chi tiết kỹ thuật:** Tiêu chuẩn `Clean Trace` trong bộ kiểm định `T14` đòi hỏi đồng thời ba điều kiện khắt khe: cây `rpcid` liên thông đầy đủ từ gốc `0`, không lệch định danh nút cha–con và **không chứa bất kỳ sentinel endpoint nào** (`(?)`, `USER`, rỗng). Trong thực tế, các lời gọi đi vào từ cổng biên người dùng hoặc gọi ra thành phần hạ tầng không gắn agent đều được Alibaba mã hóa bằng sentinel, khiến `93,53%` tổng số trace (`1.947.807 / 2.082.546`) chứa ít nhất một sentinel endpoint và `84,80%` trace thiếu nút cha (`missing_parent = 1.765.933`). Để đảm bảo kết luận RQ1 không bị sai lệch bởi trace khuyết, nhóm đã xuất bảng kiểm định độ nhạy `rq1_sensitivity.csv` đối chiếu riêng nhóm `all_traces` (`2.079.687` trace) và `structurally_complete` (`279.747` trace).

### Câu 6: Nhóm đối chiếu kết quả RQ1 với `Bakhtin et al. (2025)` và `Winchester et al. (2025)` theo phạm vi nào để tránh suy diễn quá mức?

- **Trả lời trực diện:** `Winchester et al. (2025)` dùng cùng họ dữ liệu vận hành Alibaba quy mô lớn nên đối chiếu trực tiếp về tính bất đối xứng bậc và tính bền vững của cấu trúc tập trung tải; còn `Bakhtin et al. (2025)` chỉ dùng làm khung tham chiếu khái niệm về phân tích centrality trong kiến trúc microservices.
- **Chi tiết kỹ thuật:** `Bakhtin et al. (IEEE ICSA 2025)` nghiên cứu **đồ thị kiến trúc tĩnh tái tạo từ mã nguồn** của `24` hệ thống OSS Java Spring bằng `11` thước đo trên `NetworkX`, hoàn toàn **không đánh giá `PageRank` hay `K-core`** và không có dữ liệu tải hay độ trễ runtime. Do đó, nhóm không chuyển giao trực tiếp kết luận thực nghiệm từ đồ thị tĩnh mã nguồn sang đồ thị lời gọi runtime của Alibaba.

### Câu 7: Nhãn `P95` và ngưỡng cảnh báo ở phần mở rộng `T39` được định nghĩa như thế nào?

- **Trả lời trực diện:** `P95` ở `T39` được tính trực tiếp từ phân phối độ trễ lời gọi `callee_rt_ms` của giao thức `rpc` trong bảng `calls_canonical` trên từng phút của nhóm `68` super-services, tuyệt đối không lấy phân vị trên các giá trị trung bình container–phút của bảng `MSRTQps`.
- **Chi tiết kỹ thuật:** Để tránh sai số lấy mẫu phân vị đuôi khi số lời gọi/phút quá ít, nhóm chỉ xét các super-services thỏa ngưỡng mật độ lời gọi trên tập Train (thực tế đạt trung bình `175,34` lời gọi/dịch vụ-phút, nửa độ rộng khoảng tin cậy nhị thức ở mức P95 chỉ `0,0323`). Ngưỡng cảnh báo được cố định tại phân vị `0,90` của độ trễ P95 trên tập Train và đặt tên tường minh là `hypothetical_slo_threshold` (ngưỡng vượt độ trễ / SLO giả định) nhằm tách biệt rõ với SLA thương mại nội bộ không công bố của Alibaba.

### Câu 8: Vì sao cột `spill_mb` trong bảng RQ3 ghi `NA` và một số ô ở mức `25%–100%` ghi nhận `oom`, `oom_or_failed` hoặc `timeout`?

- **Trả lời trực diện:** Mọi giá trị `NA`, `oom`, `oom_or_failed` và `timeout` đều được giữ nguyên trung thực từ bộ đo tự động thay vì nội suy hay gán `0`.
- **Chi tiết kỹ thuật:** Trên máy thực nghiệm đơn (`15,39 GiB` RAM khả dụng trong môi trường container Linux), mỗi lượt đo chạy trong `subprocess` độc lập có giới hạn thời gian và bộ nhớ xác định để một tác vụ tràn RAM không làm sập toàn bộ pipeline. `Pandas 2.3.3` buộc phải nạp toàn bộ bảng vào bộ nhớ nên vượt ngưỡng bảo vệ `1,15x` trần `5 GB` (`~5,9 GB Peak RSS`) ngay từ mức `10%`. Với `spill_mb`, khi công cụ không phơi bày bộ đếm byte tràn đĩa tin cậy ở cấp truy vấn hoặc lượt chạy dừng sớm do `oom`/`timeout`, hệ thống ghi `NA` đúng quy ước đo lường thực chứng của đồ án.

---

## 4. Phương án Dự phòng Kỹ thuật trong Phòng Bảo vệ

1. **Xung đột cổng mạng cục bộ:** Chạy lại lệnh khởi động với `--server.port 8502` và mở `http://127.0.0.1:8502`.
2. **Máy chiếu phòng bảo vệ không cho mở trình duyệt cục bộ:** Toàn bộ `18` bảng số liệu (`reports/tables/*.csv`, `*.tex`) và `12` biểu đồ (`reports/figures/*.png`) hiển thị trên 4 tab của Streamlit đã được nhúng đồng bộ vào báo cáo `docs/main.pdf` và bộ slide `docs/slides_ie212_final.pdf` / `docs/slides_ie212_final.pptx`; có thể chuyển ngay sang slide tương ứng mà không lệch bất kỳ con số nào.
