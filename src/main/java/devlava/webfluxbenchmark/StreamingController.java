package devlava.webfluxbenchmark;

import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;


@RestController
@Slf4j
public class StreamingController {

    private final StreamingService streamingService;

    public StreamingController(StreamingService streamingService) {
        this.streamingService = streamingService;
    }

    @GetMapping("/api/users")
    public Mono<List<UserResponse>> getAllUsers() {
        log.info("Controller 시작 - 스레드: {}", Thread.currentThread().getName());

        return streamingService.processUsersWithStreaming()
                .collectList()
                .publishOn(Schedulers.boundedElastic())  // 엘라스틱 바운디드 추가
                .doOnNext(users -> {
                    log.info("Controller 완료 - 스레드: {}, 결과 수: {}",
                            Thread.currentThread().getName(), users.size());
                });
    }
}