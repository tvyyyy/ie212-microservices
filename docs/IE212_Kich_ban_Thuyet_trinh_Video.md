# IE212.R12 · Kịch bản video bảo vệ đồ án cuối kỳ

Thời lượng dự kiến **16 phút** gồm chuyển slide và demo. Trần Ngọc Gia Huy (24520703) nói 480 giây ở slide 1–2 và 16–23. Nguyễn Thúy Vy (24522071) nói 480 giây ở slide 3–15. Các mốc là thời điểm cắt cảnh dự kiến. Chữ nghiêng là chỉ dẫn hình, không đọc. Phần phản biện nằm ngoài video.

*Trước khi quay, từ thư mục gốc chạy `streamlit run dashboard/app.py --theme.base light`. Trong sidebar đặt `Artifacts directory` thành đường dẫn tới `artifacts/full12h` chứa kết quả đã giải nén, giữ `Reports directory` là `reports`. Xác nhận phạm vi toàn kỳ, phễu kết thúc ở 627.414 dòng, danh sách Test có 200 dịch vụ để chọn, quỹ đạo tải được và RQ3 đạt 12/12. Nếu hiện `pending_production_run` hoặc danh sách trống, kiểm tra lại đường dẫn trước khi ghi hình.*

*Thu gọn sidebar. Chuẩn bị riêng từng tab trong các cửa sổ đã nạp dữ liệu, cắt khung ghi quanh bảng hoặc đồ thị đang nói. Chuyển cảnh trực tiếp giữa các vùng này. Loại thanh địa chỉ, banner phạm vi, cột notes và scope_note, tên tệp, tiêu đề T06, T10, T36 và khối T45a/T45b. Xem lại bản ghi thử sau mỗi thao tác để kiểm tra khung không xê dịch.*

## Slide 1 · Đề tài
**Trần Ngọc Gia Huy · 00:00–00:35 · 35 giây**

Kính thưa thầy Hà Minh Tân và các bạn, em là Trần Ngọc Gia Huy. Em cùng bạn Nguyễn Thúy Vy trình bày đề tài phân tích đồ thị lời gọi, nhận diện dịch vụ trọng yếu và dự báo độ trễ microservices trên dữ liệu Alibaba bằng kiến trúc Data Lakehouse. Khi chỉ có thể giám sát một phần hệ thống, liệu chúng ta nên ưu tiên dịch vụ nhận nhiều lời gọi nhất, dịch vụ nằm ở trung tâm mạng hay dịch vụ thường phản hồi chậm?

## Slide 2 · Lộ trình và phân công
**Trần Ngọc Gia Huy · 00:35–01:13 · 38 giây**

Nhóm đi từ phạm vi, động lực và nghiên cứu liên quan đến phương pháp. Sau đó là kết quả, demo, kết luận, hướng phát triển và tài liệu tham khảo. Vy phụ trách thu thập, chuẩn hóa, phân tích mạng, baseline, LightGBM, DuckDB và Pandas, vận hành thực nghiệm, xây dựng tab tổng quan và RQ1. Em phụ trách hạ tầng, kiểm toán trace và khóa dự báo, biến đồng trú, Ridge, kiểm định, P95, PySpark và hai tab RQ2, RQ3. Mời Vy trình bày phạm vi nghiên cứu.

## Slide 3 · Phạm vi và câu hỏi nghiên cứu
**Nguyễn Thúy Vy · 01:13–01:53 · 40 giây**

Em là Nguyễn Thúy Vy. Trong 12 giờ dữ liệu Alibaba v2021, nhóm ghép 38 tệp telemetry với 200 phân vùng CASPER. Trọng yếu có ba nghĩa. PageRank và bậc đo vị trí cấu trúc. Theo tải đến, nhóm lấy 633 dịch vụ đứng đầu. Riêng dự báo P95 cần 68 dịch vụ có đủ quan sát RPC trên Train. Nhóm hỏi cấu trúc liên hệ thế nào với tải và độ trễ, liệu nó giúp dự báo phút sau, và công cụ nào phù hợp với bộ nhớ của một máy.

## Slide 4 · Động lực và ứng dụng
**Nguyễn Thúy Vy · 01:53–02:23 · 30 giây**

Một dịch vụ nhận nhiều yêu cầu vẫn có thể phản hồi nhanh nếu được cấp đủ tài nguyên. Vì vậy, dùng riêng lưu lượng để cảnh báo trễ có thể khiến đội SRE ưu tiên sai chỗ. Nhóm cũng muốn biết có đáng trả chi phí duy trì đồ thị quá khứ cập nhật định kỳ (mỗi 60 phút, khóa cuối Train) cho bài toán dự báo từng phút hay không. Với phần cứng phổ thông, quyết định này phụ thuộc cả thời gian chạy, RAM và dung lượng đĩa tạm.

## Slide 5 · Nghiên cứu liên quan
**Nguyễn Thúy Vy · 02:23–02:58 · 35 giây**

Luo cung cấp các phân phối tham chiếu để nhóm tái hiện. Huye cho thấy một trace có thể thiếu liên kết cha–con, nên nhóm đo lại độ sâu sau khi lọc. Winchester nghiên cứu quan hệ thay đổi theo thời gian, gợi ý chỉ dùng lịch sử khi dự báo. Bakhtin phân tích trung tâm mạng tĩnh. Nhóm mở rộng bằng cách ghép với telemetry, so sánh sai số giữa các bậc đặc trưng và kiểm tra chi phí thực thi trên cùng đầu vào.

## Slide 6 · Kiểm tra bốn nguồn
**Nguyễn Thúy Vy · 02:58–03:31 · 33 giây**

*Chỉ hai hàng đầu rồi chuyển sang các thẻ bên dưới.*

Node và MSResource đo mỗi 30 giây. Ghép trực tiếp với chỉ số 60 giây có thể nhân bản dòng, nên nhóm gom về phút trước. Vì chưa biết năng lực từng máy, nhóm không trừ CPU container khỏi CPU nút. Trên mẫu, nhóm phát hiện HTTP_MCR và HTTP_RT trùng giá trị. Silver gắn cờ mọi bản ghi thuộc cả hai loại chỉ số. Nhóm cũng kiểm tra RT âm ở mq và trace thiếu cha.

## Slide 7 · Kiến trúc Lakehouse
**Nguyễn Thúy Vy · 03:31–04:03 · 32 giây**

*Đi theo sơ đồ từ Bronze sang Silver rồi Gold.*

Bronze giữ dấu vết của 238 tệp bằng SHA-256. Ở Silver, nhóm đã ghi và đọc lại 8 bảng qua Iceberg REST trên MinIO với mẫu 10 phút. Luồng 12 giờ dùng Parquet nén ZSTD. Gold cung cấp dữ liệu cho ba câu hỏi. Điểm cần giữ riêng là đồ thị toàn kỳ để mô tả và đồ thị chỉ chứa quá khứ để dự báo.

## Slide 8 · Phân tích đồ thị
**Nguyễn Thúy Vy · 04:03–04:41 · 38 giây**

Một lời gọi có thể xuất hiện ở cả phía gửi và nhận. Nhóm gom theo mã trace và mã lời gọi, kiểm tra đầu mút, rồi tách nhóm mơ hồ để tránh đếm đôi. Nhóm dùng ký hiệu của Luo, riêng userDefined sang IP(S²) là quy ước của nhóm. Với Burr XII, lấy hiệu CDF cơ sở theo từng ô rồi chuẩn hóa trên miền cắt ở phân vị 99%. NetworKit cho biết vị trí dịch vụ qua PageRank, trung gian và K-core. Gini mô tả tải tập trung đến đâu. Khi ghép telemetry, nhóm dùng Spearman và hiệu chỉnh Holm, chỉ diễn giải theo tương quan.

## Slide 9 · Thiết kế dự báo
**Nguyễn Thúy Vy · 04:41–05:27 · 46 giây**

*Chỉ đoạn khởi động nằm trong Train, sau đó đi từ phễu bên trái sang thang đặc trưng.*

Đích dự báo là độ trễ trung bình phút kế tiếp, có trọng số theo số lời gọi. Trong 505 phút Train, 180 phút đầu dùng để khởi động. Validation và Test mỗi tập có 108 mốc. Từ 939.463 dòng, sau lọc nhãn và khởi động còn 630.602 dòng của 1.213 dịch vụ. Yêu cầu đủ lịch sử giữ lại 627.414 dòng chung. A gồm lịch sử và biến thời gian. window_progress biết trước biên kỳ. A_id và chuẩn hóa độ trễ hạ nguồn ở B_dynamic và C dùng nhãn toàn Train sau khởi động, gây rò rỉ nội bộ Train.

## Slide 10 · Huấn luyện và kiểm chuẩn
**Nguyễn Thúy Vy · 05:27–06:09 · 42 giây**

LightGBM và Ridge học trên thang log. Nhánh P95 dùng bộ C với 76 biến. Nhóm kiểm định Wilcoxon–Holm trên 1.187 dịch vụ và bootstrap theo khối 15 phút. Với RQ3, nhóm tăng quy mô, đối soát kết quả rồi quét từ 1 đến 8 lõi cho PySpark và DuckDB. Pandas giữ 1 lõi. Với trần 6 GiB mỗi worker, 45 cấu hình đạt có 3 lượt đo; watchdog ngắt 7 cấu hình Pandas khi vượt ngưỡng RSS nên không có thời gian hoàn thành hợp lệ.

## Slide 11 · Đối soát đỉnh và cạnh
**Nguyễn Thúy Vy · 06:09–06:48 · 39 giây**

*Đọc cột bên phải trước, sau đó lần theo bảng.*

Gần 100 triệu dòng ghi nhận cả hai phía. Độ phủ 92,85% được tính trên nhóm ứng viên. Sau chuẩn hóa và loại tự nối, đồ thị còn 12.647 đỉnh. Nếu giữ giao thức, có 34.864 cạnh. Khi gộp cùng nguồn và đích, ta còn 34.847 cặp, cho bậc tổng trung bình 5,5107. Không trace nào bị cắt giữa các phân vùng, nhưng chỉ 13,43% liên thông từ gốc. Phân vùng đúng vẫn có thể chứa trace thiếu cha.

## Slide 12 · Kích thước và độ sâu
**Nguyễn Thúy Vy · 06:48–07:19 · 31 giây**

Ở hình trái, Burr XII có AIC thấp nhất trong bốn họ thử nghiệm và KS bằng 0,0255. Kết luận này chỉ áp dụng trong miền đã cắt đuôi. Ở hình phải, độ sâu trung bình từ 6,8027 giảm còn 4,6346 khi giữ trace liên thông hoàn chỉnh. Độ lệch chuẩn cũng thu hẹp. Bộ lọc đã thay đổi thành phần mẫu, nên cần báo cáo cả hai kết quả.

## Slide 13 · Giao thức và phân bố bậc
**Nguyễn Thúy Vy · 07:19–07:46 · 27 giây**

Trên 279.747 trace hoàn chỉnh, tầng đầu chỉ có HTTP. Từ tầng thứ hai, truy cập bộ nhớ đệm chiếm 61,87%, tiếp theo là RPC và HTTP. Ở bên phải, đường tích lũy cho thấy phần lớn dịch vụ có bậc nhỏ. Đọc phần bù trên trục log giúp nhìn rõ nhóm ít dịch vụ kết nối rộng. Chỉ riêng hình dạng này chưa đủ để kết luận luật lũy thừa.

## Slide 14 · Mức tập trung tải
**Nguyễn Thúy Vy · 07:46–08:18 · 32 giây**

Nhóm 5% đầu nhận 92,75% số lời gọi đến. Liệu kết quả có do các dịch vụ lưu trữ dùng chung hay không? Sau khi bỏ cơ sở dữ liệu và bộ nhớ đệm, đồ thị còn 3.177 đỉnh nhưng Gini vẫn đạt 0,9656. Đường hội tụ cho thấy các trung bình tương đối ổn định khi tăng số phân vùng trong mẫu. Ta vẫn cần dữ liệu nhiều ngày để đánh giá biến động theo thời gian.

## Slide 15 · Trung tâm mạng và telemetry
**Nguyễn Thúy Vy · 08:18–09:13 · 55 giây**

*Dừng tại nhóm PageRank cao và so sánh hai trục tải, độ trễ.*

Trong 1.047 dịch vụ giao nhau, có 978 dịch vụ đủ dữ liệu tải và 977 đủ độ trễ. PageRank tương quan dương với tải, hệ số bằng +0,3924. Nhóm PageRank cao nhất nhận trung bình 42.939 lời gọi mỗi giây, nhưng RT trung vị là 11,24 mili giây, thấp hơn 15,81 ở nhóm cuối. Với RT, PageRank và bậc vào tương quan âm yếu, còn bậc ra và K-core tương quan dương yếu. Độ trung gian chưa có ý nghĩa sau hiệu chỉnh Holm. Như vậy, có thể dùng vị trí mạng để chọn nơi theo dõi tải, nhưng chưa thể suy ra dịch vụ nào gây trễ. Mời Huy trình bày kết quả dự báo.

## Slide 16 · Kết quả dự báo
**Trần Ngọc Gia Huy · 09:13–10:10 · 57 giây**

Trong 14 cấu hình, nếu quan tâm sai số tuyệt đối trung bình, LightGBM A dùng lịch sử và biến thời gian, đứng đầu với 4,3230 mili giây. Nếu phạt nặng sai số lớn bằng RMSE, trung bình trượt 15 phút lại tốt nhất. Khi giữ nguyên tập kiểm thử, cả bốn bậc mở rộng của LightGBM đều chưa giảm MAE so với A. Đó là kết quả âm tính trong cửa sổ đã đo. Với Ridge, cần phân biệt một dịch vụ điển hình với toàn bộ quan sát gộp. Khi thêm định danh, 675/1.187 dịch vụ cải thiện, trung vị dương 0,0582 mili giây. Tuy nhiên, một dịch vụ chỉ có 107 mẫu đóng góp âm 59.197,92 mili giây vào chênh lệch gộp. Mức sai lệch lớn này cho thấy cần xem lại phép biến đổi ngược của Ridge.

## Slide 17 · Đột biến và kiểm định
**Trần Ngọc Gia Huy · 10:10–10:59 · 49 giây**

*Chỉ biểu đồ đột biến, khoảng tin cậy rồi đường thực tế màu navy.*

Trên 11.133 quan sát dịch vụ–phút đột biến, giữ nguyên giá trị gần nhất lại cho MAE thấp nhất, 9,6060 mili giây. Với LightGBM, A, B và C chọn cùng siêu tham số, trong khi A_id và B_dynamic chọn khác. Từ B_dynamic sang C, sai số gộp giảm 0,0497 mili giây. Khoảng bootstrap theo khối nằm phía dương, nhưng kiểm định theo dịch vụ có p sau Holm bằng 0,052836. Hai phép tính xét hai đơn vị khác nhau. Chưa đủ bằng chứng ở ngưỡng 5% để kết luận đồng trú cải thiện nhất quán. Quỹ đạo bên phải chỉ minh họa một dịch vụ.

## Slide 18 · Đặc trưng và P95
**Trần Ngọc Gia Huy · 10:59–11:40 · 41 giây**

Lịch sử nội tại chiếm các vị trí đầu. Split Gain có thể ưu tiên biến liên tục vì có nhiều điểm chia. Ở nhánh riêng trên 68 siêu dịch vụ, nhóm dùng LightGBM C dự báo phân vị 95 trên các phút đích có từ 20 lời gọi RPC trở lên (4.463 dòng Test), khác với trung bình theo phút. MAE đạt 22,9643 mili giây. Với ngưỡng cảnh báo giả định lấy từ phân vị 90 trên Train, PR-AUC (tính bằng Average Precision) bằng 0,0791 và Precision bằng 0,0408, đều thấp hơn tỷ lệ dương nền 9,81%. Kết quả này chưa ủng hộ việc triển khai cảnh báo.

## Slide 19 · Hiệu năng và tài nguyên
**Trần Ngọc Gia Huy · 11:40–12:38 · 58 giây**

*Lần lượt chỉ thời gian, đỉnh RSS, tăng tốc rồi đọc ngang từng hàng trong bảng.*

Có 45 cấu hình hoàn thành và 7 cấu hình Pandas bị watchdog ngắt khi RSS vượt ngưỡng. Nhóm không gán thời gian bằng không cho các lượt này. Cả 12 phép đối soát đều đạt trên các công cụ trả được kết quả. Với phép ghép toàn phần ở 4 lõi, trong phiên lõi DuckDB mất 666,65 giây so với 786,65 giây của Spark. Trong phiên quy mô, hai số tương ứng là 516,36 và 1.014,95 giây. DuckDB nhanh hơn 1,18–1,97 lần tùy phiên nhưng dùng khoảng 15.497 MiB đĩa tạm ở phiên quy mô. Với Spark, tăng từ 4 lên 8 lõi làm hệ số tăng tốc ghép giảm nhẹ. Vì vậy cần chọn số lõi theo tác vụ.

## Slide 20 · Đối chiếu và demo Streamlit
**Trần Ngọc Gia Huy · 12:38–14:18 · 100 giây**

*12:38–13:02 · Giữ slide, chỉ hàng độ sâu và độ lệch chuẩn.*

Burr XII cùng họ với Luo nhưng các tham số khác nhau. Trên trace hoàn chỉnh, trung bình 4,6346 gần 4,27, còn độ lệch chuẩn 0,8603 cách xa 3,25. Kiểm tra thiếu cha theo Huye giúp giải thích vì sao phải công bố điều kiện lọc. Nhóm chưa có đối chiếu đa ngày như Winchester và đã bổ sung telemetry cho hướng phân tích của Bakhtin.

*13:02–13:18 · Chuyển sang Streamlit ngoại tuyến, mở Tab tổng quan, chỉ quay thân bảng nghiệm thu Silver và phễu Common Cohort.*

Đây là dữ liệu đã xử lý. Em kiểm tra nguồn và phạm vi nghiệm thu trước khi đọc kết quả. Phần Silver trên Iceberg chỉ bao phủ mẫu 10 phút. Các phân tích toàn kỳ sử dụng Parquet.

*13:18–13:37 · Tab RQ1, chọn PageRank ở Rank services by, thay đổi số dịch vụ hiển thị.*

Mỗi hàng là một dịch vụ. Khi đổi tiêu chí xếp hạng, danh sách ưu tiên có thể thay đổi. PageRank phản ánh vị trí trong mạng. Nếu mục tiêu là tải đến, ta cần xem số lời gọi nhận được.

*13:37–13:57 · Tab RQ2, chỉ bảng MAE rồi chọn một dịch vụ Test có sẵn để xem quỹ đạo.*

Ở đây em chọn một dịch vụ để đối chiếu dự báo với quan sát tại từng phút. Một đường bám sát ở đoạn này chưa đủ để chọn mô hình. Thứ hạng vừa trình bày dùng toàn bộ khóa Test chung.

*13:57–14:18 · Tab RQ3, chỉ dòng ghép toàn phần và trạng thái OOM. Trở về PowerPoint.*

Em đọc thời gian cùng bộ nhớ và đĩa tạm. Khi Pandas bị ngắt, chúng ta chỉ sử dụng thông tin tài nguyên đã quan sát được. Dashboard đọc lại kết quả lưu sẵn. Thời gian hiển thị tab nằm ngoài phép đo RQ3.

## Slide 21 · Kết luận và giới hạn
**Trần Ngọc Gia Huy · 14:18–15:03 · 45 giây**

Kiểm toán liên nguồn giúp chọn trace đủ cấu trúc. Tải tập trung, còn tương quan với độ trễ đổi chiều theo độ đo. Trong 627.414 dòng chung, 123.626 dòng thuộc Test. LightGBM A có MAE Test thấp nhất. Phép ghép nhanh cần đĩa tạm. Kết quả giới hạn trong 12 giờ trên nguồn chỉ lấy mẫu khoảng 0,5% lưu lượng. Nhóm chưa nghiệm thu Iceberg toàn kỳ. A_id và chuẩn hóa hạ nguồn của B_dynamic, C dùng nhãn toàn Train sau khởi động. Chưa có bằng chứng dùng nhãn Test để huấn luyện. window_progress biết biên kỳ, Ridge còn ngoại lai và nhóm chưa kiểm định cặp với MA-5m.

## Slide 22 · Hướng phát triển
**Trần Ngọc Gia Huy · 15:03–15:40 · 37 giây**

Trước hết, nhóm cần lặp lại trên nhiều ngày, kiểm tra giao dịch và đọc phiên bản cũ của Iceberg toàn kỳ. Áp dụng temporal cross-fitting cho cả A_id và thống kê chuẩn hóa hạ nguồn của B_dynamic và C, để mỗi dòng chỉ dùng quá khứ. Thời gian đã trôi qua có thể thay cho tỷ lệ tiến độ. Tiếp theo là kiểm định với MA-5m, bổ sung đối chứng P95 và chọn ngưỡng chặn Ridge trên validation. Cuối cùng, cần đồng nhất chu kỳ đo đĩa trước khi kiểm chuẩn trên cụm nhiều nút.

## Slide 23 · Tài liệu tham khảo và hỏi đáp
**Trần Ngọc Gia Huy · 15:40–16:00 · 20 giây**

*Giữ nguyên danh mục đến khi hết thời lượng.*

Đây là các công trình và tài liệu kỹ thuật nhóm đã dùng. Khi chọn dịch vụ cần giám sát, nhóm đề xuất nêu rõ tiêu chí về cấu trúc, tải hay độ trễ. Nhóm cảm ơn thầy Hà Minh Tân và các bạn đã lắng nghe. Nhóm xin mời câu hỏi.

## Sáu câu phản biện dự kiến

### 1. Vì sao độ phủ đạt 92,85% nhưng chỉ 13,43% trace hoàn chỉnh?

**Vy.** Từ 99.716.385 dòng, nhóm gom được 75.789.040 nhóm ứng viên. Loại 5.421.812 nhóm mơ hồ còn 70.367.228 lời gọi chính tắc. Độ phủ dùng số nhóm làm mẫu số. Tỷ lệ liên thông dùng 279.747 trên 2.082.546 trace. Chỉ cần thiếu một liên kết cha cần thiết, cây có thể mất liên thông dù nhiều lời gọi riêng lẻ hợp lệ.

### 2. Vì sao không dùng 34.864 cạnh để tính bậc 5,5107?

**Vy.** Con số 34.864 còn phân biệt giao thức. Sau khi gộp theo cặp có hướng, 34.847 cặp đóng góp mỗi cặp một bậc ra và một bậc vào. Bậc tổng trung bình bằng 2 × 34.847 / 12.647, làm tròn thành 5,5107.

### 3. Dịch vụ trung tâm có luôn phản hồi nhanh hơn không?

**Vy.** Không. Trong 1.047 dịch vụ giao nhau, PageRank–MCR có ρ = +0,3924 trên 978 dịch vụ. Với RT trên 977 dịch vụ, PageRank −0,0926 và bậc vào −0,1173 là âm yếu, bậc ra +0,1209 và K-core +0,1109 là dương yếu. Trung gian có p_Holm = 0,4889. Các tương quan này chưa xác lập quan hệ nhân quả.

### 4. Vì sao Ridge cải thiện ở đa số dịch vụ nhưng MAE gộp xấu đi?

**Huy.** Với Ridge A → A_id, 675/1.187 dịch vụ cải thiện, trung vị ΔMAE = +0,0582 ms. Một dịch vụ với 107 mẫu đóng góp −59.197,92 ms vào chênh lệch gộp. Thống kê hạng giới hạn ảnh hưởng của độ lớn ngoại lai, còn trung bình gộp cộng toàn bộ sai số tuyệt đối. Cần kiểm tra ngưỡng chặn trên thang log bằng validation.

### 5. Khoảng tin cậy dương có mâu thuẫn với Wilcoxon–Holm không?

**Huy.** Không. Với LightGBM B_dynamic → C, ΔMAE gộp +0,0497 ms có khoảng bootstrap 95% từ 0,029927 đến 0,067382 ms theo khối 15 phút. Wilcoxon ghép 1.187 dịch vụ, sau hiệu chỉnh có p_Holm = 0,052836. Hai cách đánh giá dùng đơn vị khác nhau. Cũng cần lưu ý hai bậc chọn siêu tham số khác nhau.

### 6. Có thể cam kết DuckDB luôn nhanh hơn 1,18–1,97 lần không?

**Huy.** Không. Hai tỷ số chỉ áp dụng cho phép ghép toàn phần ở 4 lõi. Phiên lõi so 786,65 với 666,65 giây, phiên quy mô so 1.014,95 với 516,36 giây. Phải chia trong từng phiên. Đây là hai quan sát riêng, chưa phải khoảng tin cậy. Đối soát 12/12 chỉ xét công cụ trả được kết quả. Cần cân đối cả 15.497 MiB đĩa tạm của DuckDB trong phiên quy mô.
