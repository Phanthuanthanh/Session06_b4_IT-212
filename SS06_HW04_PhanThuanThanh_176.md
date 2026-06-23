# BÀI 4: Thực hành Tích hợp API Vận chuyển Bất đồng bộ (Technical Learning Prompts)

### 1. Nội dung Prompt học tập kiến thức kỹ thuật nâng cao

"**[Role]** Hãy đóng vai trò là một Senior Java/Spring Boot Developer và là một chuyên gia về Reactive Programming.
**[Context]** Trong dự án e-commerce hiện tại, sau khi khách đặt hàng thành công, hệ thống cần đồng bộ dữ liệu sang API của đối tác vận chuyển (như GHN, Viettel Post). Để không làm chậm luồng xử lý chính (checkout) của người dùng, tôi cần gọi API này theo cơ chế bất đồng bộ (Asynchronous/Non-blocking). Tuy nhiên, tôi chưa từng sử dụng `WebClient` của Spring WebFlux.
**[Goal & Format]** Hãy hướng dẫn tôi hiểu bản chất và cách code `WebClient` thông qua 3 phần sau:
1. **(Level-based Explanation):** Giải thích cơ chế Asynchronous và Non-blocking của `WebClient` theo 2 cấp độ:
    - *Cấp độ 1 (Beginner):* Dùng phép ẩn dụ thực tế (như việc đặt món ăn tại nhà hàng thức ăn nhanh).
    - *Cấp độ 2 (Senior):* Dùng thuật ngữ chuyên sâu (Event Loop, Reactive Streams, Publisher/Subscriber, Mono/Flux).
2. **(Comparative Analysis):** Lập bảng so sánh chi tiết giữa `RestTemplate` (Blocking) và `WebClient` (Non-blocking) khi hệ thống phải xử lý 10,000 yêu cầu đồng thời. Tiêu chí: Mô hình hoạt động, Số lượng Thread tiêu thụ, RAM tiêu thụ, và Khả năng chịu tải.
3. **(Practical Examples):** Viết class Java Spring Boot `DeliveryIntegrationService` sử dụng `WebClient` để gửi thông tin đơn hàng (POST request).
    - *Ràng buộc kỹ thuật:* Cấu hình Connection Timeout là 5 giây; Sử dụng cơ chế tự động Retry 3 lần nếu gặp lỗi sập mạng hoặc Timeout trước khi ném ra ngoại lệ; Tích hợp `@Slf4j` để ghi log quá trình thực thi."

---

### 2. Minh chứng chạy thực tế (Text log phản hồi của AI)

```text
Chào bạn, việc chuyển đổi từ kiến trúc đồng bộ (Blocking) sang bất đồng bộ (Non-blocking) bằng `WebClient` là một bước tiến tuyệt vời để tối ưu hóa hiệu năng hệ thống. Dưới đây là hướng dẫn chi tiết dành cho bạn:

#### Phần 1: Giải thích cơ chế Asynchronous & Non-blocking đa cấp độ

**Cấp độ 1 (Dành cho người mới - Phép ẩn dụ nhà hàng Fast Food):**
* **Blocking (như RestTemplate):** Giống như bạn xếp hàng mua đồ ăn, gọi món xong bạn phải **đứng im tại quầy** đợi đầu bếp làm xong, lấy đồ ăn rồi mới đi ra bàn. Trong lúc bạn đứng đợi, quầy đó không thể phục vụ ai khác. Nếu có 10,000 khách, nhà hàng phải mở 10,000 quầy (tốn vô số nhân viên).
* **Non-blocking (như WebClient):** Bạn gọi món tại quầy, nhân viên đưa cho bạn một **thiết bị báo rung (Buzzer)**. Bạn lập tức rời quầy đi tìm bàn ngồi, lướt điện thoại (làm việc khác). Quầy lập tức trống để phục vụ người tiếp theo. Khi món ăn xong, Buzzer rung lên, bạn quay lại lấy. Nhà hàng chỉ cần 1 quầy và 1 nhân viên vẫn phục vụ được hàng ngàn khách.

**Cấp độ 2 (Dành cho Senior - Góc nhìn kiến trúc):**
`WebClient` hoạt động dựa trên đặc tả **Reactive Streams** và sử dụng mô hình **Event Loop** (tương tự Node.js) được cung cấp bởi Netty.
* Thay vì mô hình *Thread-per-request* (mỗi request chiếm dụng 1 thread phần cứng), Event Loop sử dụng một số lượng thread cực nhỏ (thường bằng số core CPU). 
* Khi `WebClient` gọi API ngoại vi, nó không block thread để chờ I/O network phản hồi. Nó lập tức giải phóng thread đó. Khi API trả kết quả về, một *Event* được đẩy vào hàng đợi, và Event Loop sẽ phân công thread xử lý tiếp callback.
* Kết quả trả về được đóng gói dưới dạng **Publisher** là `Mono` (trả về 0 hoặc 1 kết quả - dùng cho các API call thông thường) hoặc `Flux` (trả về một luồng 0 đến N kết quả).

#### Phần 2: So sánh RestTemplate và WebClient (Tải 10,000 Concurrent Requests)

| Tiêu chí | RestTemplate (Servlet Stack - Blocking) | WebClient (Reactive Stack - Non-blocking) |
| :--- | :--- | :--- |
| **Mô hình I/O** | Synchronous & Blocking | Asynchronous & Non-blocking |
| **Số Thread tiêu thụ** | ~10,000 Threads (Cứ 1 request = 1 Thread bị block) | Rất ít (~ Số lượng CPU Cores, vd: 4-8 Threads) |
| **RAM tiêu thụ** | Cực kỳ khổng lồ (Mỗi Thread tốn ~1MB RAM -> 10GB RAM) | Rất thấp (Chỉ tốn dung lượng lưu trữ Event Callback) |
| **Context Switching**| Rất cao (CPU phải liên tục chuyển đổi ngữ cảnh giữa 10k threads gây nghẽn) | Cực thấp (CPU tận dụng tối đa thời gian để xử lý logic) |
| **Khả năng chịu tải** | Sập hệ thống ngay lập tức (Vượt giới hạn kết nối của OS) | Chạy mượt mà, giải quyết xuất sắc bài toán C10K |

#### Phần 3: Mã nguồn Java WebClient với Timeout & Retry

Dưới đây là class `DeliveryIntegrationService` chuẩn Production. Cấu hình Timeout được thiết lập ở tầng HTTP Client (Netty), kết hợp cùng toán tử `.retryWhen()` của Project Reactor.

```java
import io.netty.channel.ChannelOption;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import reactor.util.retry.Retry;

import java.time.Duration;

@Slf4j
@Service
public class DeliveryIntegrationService {

    private final WebClient webClient;

    public DeliveryIntegrationService(WebClient.Builder webClientBuilder) {
        // Cấu hình HttpClient của Netty với Connection Timeout = 5 giây
        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000)
                .responseTimeout(Duration.ofSeconds(5));

        this.webClient = webClientBuilder
                .baseUrl("https://api.delivery-partner.com/v1")
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .build();
    }

    /**
     * Gửi đơn hàng sang đối tác vận chuyển bất đồng bộ (Non-blocking)
     */
    public void syncOrderToDeliveryPartnerAsync(OrderDTO orderPayload) {
        log.info("Bắt đầu đồng bộ đơn hàng {} sang đối tác vận chuyển...", orderPayload.getOrderId());

        webClient.post()
                .uri("/orders/create")
                .bodyValue(orderPayload)
                .retrieve()
                .bodyToMono(String.class) // Giả sử API trả về Chuỗi JSON (Mono<String>)
                
                // 1. Cấu hình Timeout tại tầng luồng dữ liệu
                .timeout(Duration.ofSeconds(5))
                
                // 2. Cơ chế Retry: Thử lại tối đa 3 lần, mỗi lần cách nhau 2 giây nếu có lỗi
                .retryWhen(Retry.fixedDelay(3, Duration.ofSeconds(2))
                        .doBeforeRetry(retrySignal -> log.warn("Lỗi kết nối/Timeout. Đang thử lại lần thứ {}/3...", retrySignal.totalRetries() + 1)))
                
                // 3. Lắng nghe và xử lý kết quả trả về (Fire and forget callback)
                .subscribe(
                        response -> log.info("Đồng bộ đơn hàng {} THÀNH CÔNG. Phản hồi: {}", orderPayload.getOrderId(), response),
                        error -> log.error("Đồng bộ đơn hàng {} THẤT BẠI hoàn toàn sau 3 lần retry. Lỗi: {}", orderPayload.getOrderId(), error.getMessage())
                );
                
        // Lưu ý: Lệnh subscribe() là Non-blocking. Code sẽ chạy ngay xuống dòng này 
        // mà không đợi API ngoại vi trả lời. Main thread của người dùng không bị block!
        log.info("Đã đẩy tín hiệu gọi API vào Event Loop. Luồng chính tiếp tục xử lý việc khác.");
    }
}