# IE212.R12 · Kịch bản video bảo vệ đồ án cuối kỳ

**Thời lượng dự kiến 16 phút**, tính cả chuyển slide và demo. Trần Ngọc Gia Huy (24520703) phụ trách mở đầu và phần từ dự báo đến hỏi đáp. Nguyễn Thúy Vy (24522071) phụ trách từ bối cảnh đến kết quả phân tích mạng. Mỗi thành viên có 8 phút. Phần trả lời dự phòng ở cuối tài liệu nằm ngoài thời lượng video.

Trước khi ghi hình, mở sẵn Dashboard Streamlit ngoại tuyến trên máy RAM 8 GB và kiểm tra dữ liệu đã lưu của lần chạy 12 giờ. Từ thư mục dự án, chạy `python -m streamlit run scripts\build_slides_final.py --theme.base dark -- --demo` trong môi trường dự án. Chế độ trình chiếu chỉ đọc các cột cần dùng. Trước khi quay, mở lần lượt cả bốn tab, thử bộ lọc và kiểm tra màn hình không hiện mã nội bộ, đường dẫn hay thông báo lỗi. Đưa bộ lọc về All, mở lại tab tổng quan và tắt thông báo. Giữ PowerPoint ở chế độ trình chiếu. Khi chuyển cửa sổ, chờ hình ổn định rồi mới chỉ vào số liệu.

## Slide 1 · Đề tài
**Trần Ngọc Gia Huy · 38 giây**

Kính thưa thầy Hà Minh Tân và các bạn, em là Trần Ngọc Gia Huy. Em cùng bạn Nguyễn Thúy Vy trình bày đồ án về phân tích đồ thị lời gọi, nhận diện dịch vụ trọng yếu và dự báo độ trễ microservices trên dữ liệu Alibaba bằng kiến trúc Data Lakehouse. Nhóm bắt đầu từ một quyết định vận hành khá cụ thể. Nếu chỉ đủ nguồn lực giám sát một phần hệ thống, chúng ta nên ưu tiên dịch vụ nào và căn cứ vào đâu?

## Slide 2 · Lộ trình và phân công
**Trần Ngọc Gia Huy · 38 giây**

Nhóm sẽ đi từ câu hỏi nghiên cứu và các công trình liên quan đến cách tổ chức dữ liệu, rồi trình bày kết quả, demo và đối chiếu với bài báo gốc. Vy phụ trách thu thập, chuẩn hóa dữ liệu, phân tích mạng, LightGBM và chạy thực nghiệm. Em phụ trách kiểm soát rò rỉ, mô hình Ridge, kiểm định và phần PySpark. Hai thành viên cùng triển khai Dashboard và đối soát kết quả. Em xin chuyển lời cho Vy để giải thích vấn đề nghiên cứu.

## Slide 3 · Động lực
**Nguyễn Thúy Vy · 40 giây**

Thưa thầy và các bạn, một yêu cầu của người dùng có thể kéo theo nhiều lời gọi nội bộ. Nếu chỉ nhìn số lần một dịch vụ được gọi, ta dễ xếp nó vào nhóm có nguy cơ phản hồi chậm. Tuy nhiên, dịch vụ đó cũng có thể được cấp nhiều tài nguyên hơn. Vì vậy, nhóm ghép thông tin đường đi của yêu cầu với tải và độ trễ đo được. Bản thân phép ghép này lại đặt ra vấn đề về bộ nhớ trên máy đơn.

## Slide 4 · Câu hỏi nghiên cứu
**Nguyễn Thúy Vy · 40 giây**

Trong cửa sổ 12 giờ của Alibaba v2021, nhóm xét ba đơn vị phân tích. Với RQ1, đơn vị là dịch vụ và quan hệ phụ thuộc giữa các dịch vụ. Với RQ2, mỗi quan sát là một dịch vụ ở một phút, cần dự báo độ trễ trung bình phút kế tiếp. Sang RQ3, mỗi quan sát là một lần chạy tác vụ trong điều kiện tài nguyên xác định. Máy thực nghiệm có 15,39 GiB RAM. Đây là giới hạn cần nhớ khi diễn giải kết quả hiệu năng.

## Slide 5 · Nghiên cứu trước
**Nguyễn Thúy Vy · 40 giây**

Luo và cộng sự cung cấp các phân bố tham chiếu cho đồ thị lời gọi Alibaba. Huye chỉ ra rằng quan hệ cha con trong dữ liệu công khai có thể thiếu nhất quán. Vì thế, trước khi so sánh độ sâu với Luo, nhóm phải đo mức hoàn chỉnh của trace. Hai nghiên cứu của Winchester và Bakhtin gợi ý xem xét mức tập trung và vị trí trung tâm. Nhóm kiểm tra thêm liệu các đại lượng đó còn giúp dự báo sau khi mô hình đã biết danh tính dịch vụ hay không.

## Slide 6 · Nền tảng
**Nguyễn Thúy Vy · 40 giây**

Ở tầng lưu trữ, Parquet cho phép đọc các cột cần thiết, còn Iceberg quản lý các phiên bản bảng. Ở tầng phân tích, NetworKit tính độ trung tâm và nhóm dùng Burr XII để mô tả phân bố kích thước. Sang dự báo, Ridge và LightGBM đại diện cho hai cách học quan hệ giữa các biến. Nhóm đánh giá cả mức sai số gộp và sự thay đổi theo từng dịch vụ. Cuối cùng, các công cụ xử lý cùng thực hiện những phép biến đổi tương đương.

## Slide 7 · Kiến trúc
**Nguyễn Thúy Vy · 40 giây**

*Di con trỏ từ nguồn vào Bronze, xuống Silver rồi sang các nhánh phân tích.*

Ở Bronze, nhóm giữ dữ liệu gốc và kiểm tra 238 tệp bằng SHA-256. Sang Silver, Iceberg REST Catalog quản lý các bảng telemetry. Riêng lời gọi chính tắc được ghi thành snapshot Parquet. Nhánh Gold và các phép đo hiệu năng cũng đọc snapshot Parquet để dùng cùng đầu vào. Phân biệt này giúp xác định đúng phạm vi phép đo. Thời gian truy vấn sau đây không đại diện cho chi phí vận hành toàn bộ catalog.

## Slide 8 · Dữ liệu
**Nguyễn Thúy Vy · 40 giây**

Phần telemetry gồm 38 tệp với dung lượng nén 35,89 GiB. Riêng dữ liệu lời gọi được lấy mẫu theo phân vùng CASPER. Nhóm chọn 200 trong 1.999 phân vùng với seed 1217 để có thể lặp lại lựa chọn. Node và MSResource mô tả tài nguyên. Mỗi dòng MSRTQps ghi một chỉ số của một container trong một cửa sổ đo. Sau khi tổng hợp, ta mới có tải và độ trễ theo dịch vụ–phút. MSCallGraph cho biết bên gọi và bên nhận.

## Slide 9 · Chất lượng dữ liệu
**Nguyễn Thúy Vy · 40 giây**

Nhóm gom số đo 30 giây về phút trước khi ghép, tránh lấy hiệu CPU giữa hai thang đo, đồng thời gắn cờ dữ liệu HTTP trùng và thời lượng âm ở mq. Sau chuẩn hóa, nhóm thu được 70.367.228 lời gọi. Tỷ lệ 92,85% tính trên nhóm ứng viên theo mã trace và mã lời gọi. Dù không có trace nào bị chia giữa các phân vùng, chỉ 13,43% liên thông đầy đủ từ gốc. Bảo toàn phân vùng chưa bảo đảm có đủ nút cha.

## Slide 10 · Thiết kế thực nghiệm
**Nguyễn Thúy Vy · 40 giây**

Nhóm cố định các khóa dịch vụ–phút và chỉ dùng đồ thị quá khứ để dự báo. Tuy nhiên, window_progress giả định biết trước biên cửa sổ. Thống kê tiên nghiệm dùng toàn bộ Train nên một số dòng Train có thể phản ánh nhãn của các phút sau trong Train. Đây là đánh giá holdout theo thời gian, chưa mô phỏng cập nhật trực tuyến. Khi đo hiệu năng, nhóm tăng lượng dữ liệu, đối soát đầu ra rồi tăng số lõi, với 6 GiB mỗi worker.

## Slide 11 · Phân bố kích thước và độ sâu
**Nguyễn Thúy Vy · 40 giây**

*Chỉ đường tích lũy bên trái rồi chuyển sang phân bố độ sâu bên phải.*

Nhóm khớp phân phối trên lưới số nguyên và giới hạn miền tại phân vị 99%. Trong các mô hình được thử, Burr XII có AIC thấp nhất và khoảng cách KS là 0,0255. Còn ở biểu đồ bên phải, độ sâu trung bình trên tập Gold là 6,8027. Khi chỉ giữ các trace hoàn chỉnh, giá trị này giảm còn 4,6346. Phép lọc đã thay đổi thành phần mẫu, nên không thể quy toàn bộ chênh lệch cho lỗi ghi nhận.

## Slide 12 · Giao thức và bậc
**Nguyễn Thúy Vy · 40 giây**

Trong 279.747 trace hoàn chỉnh, toàn bộ lời gọi tầng đầu là HTTP. Từ tầng tiếp theo, IP S2M chiếm 61,87%, tiếp đến là RPC và HTTP. Đây là cơ cấu theo số lần gọi. Muốn biết giao thức nào đóng góp nhiều nhất vào thời gian chờ, ta còn cần thông tin thời lượng. Bên phải, nhóm tách bậc vào và bậc ra ở hai phạm vi. Một dịch vụ có thể chỉ gặp ít đối tác trong từng trace nhưng tích lũy nhiều đối tác khác nhau trên toàn mạng.

## Slide 13 · Tập trung tải và độ nhạy
**Nguyễn Thúy Vy · 40 giây**

Đồ thị gồm 12.647 đỉnh và 34.847 cặp dịch vụ có hướng sau khi gộp theo hai đầu mút. Nhóm 5% dịch vụ dẫn đầu nhận 92,75% lời gọi đến. Liệu kết quả có chủ yếu do cơ sở dữ liệu và bộ nhớ đệm? Khi loại db và mc, Gini vẫn đạt 0,9656. Biểu đồ bên phải bổ sung một phép kiểm tra khác. Khi tăng số phân vùng từ 25% lên toàn bộ mẫu, độ sâu trung bình thay đổi ít.

## Slide 14 · Vị trí mạng và vận hành
**Nguyễn Thúy Vy · 40 giây**

Có 1.047 dịch vụ xuất hiện ở cả hai nguồn. Từng hệ số chỉ dùng những dịch vụ có đủ số đo tương ứng. PageRank tương quan dương với tải, còn tương quan với độ trễ yếu và âm. Nhóm đầu nhận trung bình 42.939 lời gọi mỗi giây nhưng độ trễ trung vị chỉ 11,24 mili giây, thấp hơn nhóm cuối. Vì vậy, PageRank hữu ích để ưu tiên quan sát. Em xin chuyển lời cho Huy để kiểm tra giá trị dự báo của thông tin mạng.

## Slide 15 · Hiệu năng trên tập mẫu chung
**Trần Ngọc Gia Huy · 38 giây**

Sau khi loại nhãn không hợp lệ, khoảng khởi động và các dòng thiếu lịch sử, nhóm giữ 627.414 dòng của 1.203 dịch vụ. Đây là tập chung trước khi lấy riêng phần kiểm thử. Trên cùng khóa kiểm thử, LightGBM A đạt MAE thấp nhất, 4,3230 mili giây. Khi phạt mạnh các sai số lớn bằng RMSE, trung bình trượt 15 phút lại dẫn đầu. Biểu đồ Ridge bên phải dùng thang riêng vì sai số ngoại suy rất lớn.

## Slide 16 · Đột biến và kiểm định
**Trần Ngọc Gia Huy · 38 giây**

Với độ trễ đột biến, dự báo bằng giá trị gần nhất có MAE thấp nhất. Ở hình dưới, nhóm lấy MAE bậc trước trừ bậc sau. Dấu âm khi thêm định danh nghĩa là sai số tăng. Mỗi bậc được tinh chỉnh riêng nên chưa thể cô lập tác động của định danh. Khi thêm đồng trú, khoảng tin cậy gộp dương nhưng p sau hiệu chỉnh Holm bằng 0,052836. Mức giảm gộp chưa đủ để kết luận đa số dịch vụ đều hưởng lợi.

## Slide 17 · Từ độ trễ trung bình đến P95
**Trần Ngọc Gia Huy · 38 giây**

Bên trái, các biến lịch sử độ trễ đứng cao trong mô hình C. Thứ hạng này cho biết mô hình đã sử dụng biến nào khi chia nhánh. Muốn biết cả nhóm biến có ích hay không, vẫn phải quay lại phép so sánh vừa rồi. Với 68 siêu dịch vụ có đủ quan sát, nhóm thử dự báo P95. MAE đạt 22,9643 mili giây. Khi chuyển sang cảnh báo, PR-AUC còn thấp hơn tỷ lệ dương nền, nên nhóm chưa đề xuất dùng ngưỡng này trong vận hành.

## Slide 18 · Quy mô dữ liệu và bộ nhớ
**Trần Ngọc Gia Huy · 38 giây**

Nhóm đã chạy đủ 52 cấu hình. Có 45 lượt thành công và 7 lượt Pandas hết bộ nhớ. Các lượt thất bại không có thời gian hoàn thành để so sánh. Với phép ghép trên toàn bộ mẫu, DuckDB mất 516,36 giây, trong khi Spark mất 1.014,95 giây. Dung lượng đĩa tạm đỉnh quan sát được của DuckDB là 15.497 MiB. Khi đọc biểu đồ thời gian phía trên, cần xem cả đỉnh RSS phía dưới và lượng đĩa tạm còn trống trên máy.

## Slide 19 · Mở rộng theo số lõi
**Trần Ngọc Gia Huy · 38 giây**

Mỗi đường lấy thời gian chạy một lõi của chính công cụ đó làm chuẩn. Với tổng hợp cạnh, cả DuckDB và Spark đều tiếp tục tăng tốc đến 8 lõi. Với phép ghép, đường Spark đạt đỉnh 2,541 lần ở 4 lõi rồi giảm còn 2,395 lần. Vì vậy, nhóm ưu tiên DuckDB cho tổng hợp cạnh và kiểm tra dung lượng đĩa trước khi ghép. Nếu đĩa hạn chế, nên đo thử Spark ở mức lõi vừa phải.

## Slide 20 · Demo trực tiếp Dashboard ngoại tuyến
**Trần Ngọc Gia Huy · 100 giây**

### 00–20 giây · Tổng quan & Chất lượng

*Chuyển sang trình duyệt. Chọn Tổng quan & Chất lượng. Đặt con trỏ lần lượt tại total_rows và after_feature_set_C_common_cohort.*

Đây là Dashboard trên máy 8 GB RAM. Bên trái là số phút của từng tập. Bên phải, ta có thể theo dõi số quan sát còn lại từ 939.463 xuống 627.414. Các bước lọc diễn ra trước khi so sánh mô hình.

### 20–45 giây · RQ1

*Chọn RQ1. Chỉ hai dòng all_traces và structurally_complete. Ở bảng dưới, đối chiếu mean_mcr và median_rt_ms của nhóm đầu và nhóm cuối.*

Độ sâu trung bình giảm từ 6,8027 còn 4,6346 khi lọc trace hoàn chỉnh. Ở bảng dưới, nhóm đứng đầu theo PageRank nhận nhiều lời gọi hơn nhưng độ trễ trung vị lại thấp hơn nhóm cuối. Ta cần xem cả hai chỉ tiêu khi chọn dịch vụ để giám sát.

### 45–70 giây · RQ2

*Chọn RQ2. Chỉ pooled_mae của LightGBM A, rồi spike_mae của Persistence. Cuộn đến bảng kiểm định, tìm dòng LightGBM từ B_dynamic sang C và chỉ cột holm_p.*

Ở đây, mô hình dẫn đầu thay đổi khi ta giới hạn vào các phút đột biến. Trong bảng dưới, chênh lệch MAE dương đi cùng p đã hiệu chỉnh lớn hơn ngưỡng 0,05. Hai kết quả dùng đơn vị tổng hợp khác nhau, nên phải đọc cùng nhau.

### 70–100 giây · RQ3

*Chọn RQ3. Đối chiếu bốn KPI với ảnh trên slide. Mở Output Equivalence Checksum Audit, chỉ trường passed rồi thu gọn. Đặt Mode thành size_scaling và Engine thành pandas. Cuộn ngang đến status và peak_rss_mb. Trả cả hai bộ lọc về All rồi chuyển về PowerPoint.*

Cả 12 nhóm đối soát đều đạt trên các đầu ra có sẵn. Khi lọc riêng Pandas, ta vẫn thấy các dòng hết bộ nhớ. Đây là lý do hai kết quả có thể cùng đúng. Dashboard đọc lại kết quả đã tổng hợp. Thời gian chuyển tab không phải thời gian chạy truy vấn trên dữ liệu gốc.

## Slide 21 · Đối chiếu nghiên cứu trước
**Trần Ngọc Gia Huy · 38 giây**

Luo quan sát trong 7 ngày còn nhóm dùng 12 giờ. Nhóm xếp theo tải đến và lấy nhóm 5% dẫn đầu, gồm 633 dịch vụ. Luo dùng bậc vào để xác định nhóm siêu dịch vụ, chiếm hơn 5%. Hai cách chọn chỉ cho phép đối chiếu định tính về tập trung tải. Khi lọc trace hoàn chỉnh, độ sâu tiến gần mức 4,27 của Luo, phù hợp với lưu ý của Huye về thiếu cha. Với Winchester và Bakhtin, nhóm chỉ so sánh xu hướng và vai trò vị trí mạng.

## Slide 22 · Kết luận
**Trần Ngọc Gia Huy · 38 giây**

Trở lại câu hỏi mở đầu, nhóm sẽ dùng mức tập trung tải để chọn dịch vụ cần theo dõi, sau đó kiểm tra độ trễ thực đo. LightGBM A có MAE thấp nhất. C tốt hơn B_dynamic nhưng từng bậc được tinh chỉnh riêng, nên chưa thể quy mức giảm cho đồng trú. Với xử lý dữ liệu, cần xét cả RAM và đĩa tạm. Bước tiếp theo là đánh giá cuốn chiếu trên nhiều ngày, bỏ giả định biết trước biên quan sát và lặp lại benchmark trên phần cứng khác.

## Slide 23 · Tài liệu tham khảo và hỏi đáp
**Trần Ngọc Gia Huy · 38 giây**

Trên màn hình là các tài liệu nhóm dùng để xây dựng nghiên cứu. Khi đối chiếu với bài báo của Luo, nhóm quan tâm cả những kết quả gần nhau lẫn những khác biệt do cách chọn mẫu và chất lượng trace. Đó cũng là lý do nhóm trình bày phép kiểm tra độ nhạy bên cạnh kết quả chính. Phần trình bày của nhóm đến đây là hết. Chúng em xin cảm ơn thầy Hà Minh Tân và các bạn đã theo dõi, và xin phép nhận câu hỏi.

---

## Sáu câu hỏi phản biện dự kiến

### Vì sao 70.367.228 lời gọi lại tương ứng với 92,85%?

**Vy.** Mẫu số là 75.789.040 nhóm ứng viên theo mã trace và mã lời gọi. Một lời gọi có thể xuất hiện ở cả hai đầu hoặc có bản ghi trùng. Vì vậy, lấy 99.716.385 dòng thô làm mẫu số sẽ đo một đại lượng khác. Có 5.421.812 nhóm mơ hồ bị loại.

### Vì sao bảng độ nhạy báo 34.864 cạnh, còn slide ghi 34.847?

**Vy.** Bảng độ nhạy phân biệt giao thức. Khi hai dịch vụ liên lạc qua nhiều giao thức, cùng một cặp có hướng có thể xuất hiện nhiều lần. Phân tích trung tâm gộp theo cặp đầu mút và thu được 34.847 cặp trên 12.647 đỉnh.

### PageRank cao có làm giảm độ trễ không?

**Vy.** Chưa có căn cứ nhân quả. Trong 1.047 dịch vụ giao nhau, có 978 dịch vụ đủ dữ liệu cho tương quan với MCR và 977 cho RT. Hệ số Spearman lần lượt là +0,3924 và −0,0926. Quy mô cấp phát tài nguyên có thể là yếu tố gây nhiễu, cần thiết kế kiểm chứng riêng.

### Đã loại trừ hoàn toàn rò rỉ thời gian chưa?

**Huy.** Nhóm chia theo thời gian, dành 180 phút khởi động đồ thị và đối chiếu cùng 123.626 khóa kiểm thử. Biến window_progress vẫn dùng biên cuối của cửa sổ 12 giờ. Khi chưa biết biên này, cần thay bằng thời gian đã trôi qua và huấn luyện lại. Các thống kê tiên nghiệm tính trên toàn bộ Train có thể chứa thông tin từ nhãn ở phút sau của chính tập Train. Chưa có bằng chứng rò rỉ nhãn Test. Để mô phỏng cập nhật trực tuyến, cần tính lại thống kê chỉ từ những nhãn đã có tại từng thời điểm.

### Vì sao khoảng tin cậy dương mà kiểm định chưa đạt?

**Huy.** Với B_dynamic sang C, MAE gộp giảm 0,0497 ms. Bootstrap theo khối 15 phút cho khoảng 95% từ 0,029927 đến 0,067382 ms. Wilcoxon xét chênh lệch theo 1.187 dịch vụ ghép cặp và p sau Holm là 0,052836. Dịch vụ có nhiều quan sát có thể đóng góp lớn hơn vào sai số gộp.

### Vì sao 12/12 đối soát đạt dù có 7 lượt OOM?

**Huy.** Mỗi đối soát xét một tổ hợp tác vụ và tỷ lệ dữ liệu, chỉ so sánh công cụ có đầu ra. Trên 52 cấu hình chạy, 45 lượt thành công. Những lượt Pandas hết bộ nhớ vẫn được tính là thất bại. Ví dụ, tại 100% dữ liệu của phép ghép, đối soát chỉ bao gồm DuckDB và Spark.
