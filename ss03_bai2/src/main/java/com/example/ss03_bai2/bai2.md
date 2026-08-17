## 1. Nguyên nhân lỗi

Code hiện tại trả về `Flux<String>` nhưng **chưa khai báo response là SSE**. Vì vậy Spring có thể xử lý response như REST thông thường và client không nhận được từng chunk đúng chuẩn SSE.

Lỗi chính:

```java
@GetMapping("/api/v1/ai/stream")
```

→ Thiếu:

```java
produces = MediaType.TEXT_EVENT_STREAM_VALUE
```

Ngoài ra cần đảm bảo `chatModel.stream()` thực sự trả dữ liệu theo từng chunk và không bị `.block()` ở Service/Controller.

## 2. Cơ chế SSE trong Spring WebFlux

* `Flux` phát ra dữ liệu **nhiều lần theo thời gian**.
* WebFlux gửi từng phần tử của `Flux` xuống client ngay khi có dữ liệu.
* `MediaType.TEXT_EVENT_STREAM_VALUE` báo cho client rằng đây là luồng SSE.
* Kết nối HTTP được giữ mở cho đến khi `Flux` hoàn thành.
* Không dùng `.block()`, vì `.block()` sẽ biến luồng bất đồng bộ thành blocking và làm mất lợi ích của WebFlux.

Luồng hoạt động:

```text
LLM
 ↓
chatModel.stream()
 ↓
Flux<Response>
 ↓
map từng chunk
 ↓
WebFlux
 ↓
SSE
 ↓
Client nhận: chunk 1 → chunk 2 → chunk 3 → ...
```

## 3. Controller đã sửa

```java
package com.rlogistics.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api/v1/ai")
public class AiController {

    private final ChatModel chatModel;

    public AiController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(
        value = "/stream",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<String> getStreamResponse(
            @RequestParam String message) {

        return chatModel.stream(new Prompt(message))
                .map(response ->
                        response.getResult()
                                .getOutput()
                                .getText()
                )
                .filter(text -> text != null && !text.isBlank());
    }
}
```

**Kết luận:** Lỗi cốt lõi là endpoint chưa khai báo `TEXT_EVENT_STREAM_VALUE`. Đồng thời phải tránh `block()` và lọc các chunk `null/rỗng`. Khi cấu hình đúng, WebFlux sẽ gửi từng chunk xuống client thay vì chờ toàn bộ câu trả lời.
