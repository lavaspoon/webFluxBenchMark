package devlava.webfluxbenchmark;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;

import java.time.Duration;

@Service
@Slf4j
public class StreamingService {

    private final WebClient webClient;

    public StreamingService() {
        log.info("StreamingService 생성자 - 스레드: {}", Thread.currentThread().getName());

        ConnectionProvider provider = ConnectionProvider.builder("16ram")
                .maxConnections(2000)
                .maxIdleTime(Duration.ofSeconds(5))
                .maxLifeTime(Duration.ofMinutes(1))
                .build();

        this.webClient = WebClient.builder()
                .clientConnector(new ReactorClientHttpConnector(
                        HttpClient.create(provider)
                ))
                .build();
    }

    public Flux<UserResponse> processUsersWithStreaming() {
        log.info("processUsersWithStreaming 시작 - 스레드: {}", Thread.currentThread().getName());

        return Flux.range(1, 3000)
                .doOnNext(userId -> {
                    if (userId <= 5 || userId % 500 == 0) {
                        log.info("작업 생성 userId: {} - 스레드: {}", userId, Thread.currentThread().getName());
                    }
                })
                .flatMap(this::callApi, 500)
                .doOnNext(user -> {
                    if (user.getId() <= 5 || user.getId() % 500 == 0) {
                        log.info("작업 완료 userId: {} - 스레드: {}", user.getId(), Thread.currentThread().getName());
                    }
                })
                .onErrorContinue((error, item) -> {
                    log.error("API 호출 실패: {}, 에러: {} - 스레드: {}",
                            item, error.getMessage(), Thread.currentThread().getName());
                });
    }

    private Mono<UserResponse> callApi(int userId) {
        if (userId <= 5) {
            log.info("API 호출 시작 userId: {} - 스레드: {}", userId, Thread.currentThread().getName());
        }

        return webClient.get()
                .uri("https://jsonplaceholder.typicode.com/users/{id}", userId % 10 + 1)
                .retrieve()
                .bodyToMono(UserResponse.class)
                .doOnNext(user -> {
                    if (userId <= 5) {
                        log.info("API 응답 받음 userId: {} - 스레드: {}", userId, Thread.currentThread().getName());
                    }
                })
                .map(user -> {
                    if (userId <= 5) {
                        log.info("응답 매핑 완료 userId: {} - 스레드: {}", userId, Thread.currentThread().getName());
                    }
                    return new UserResponse(userId, user.getName(), user.getEmail());
                })
                .timeout(Duration.ofSeconds(10))
                .onErrorReturn(new UserResponse(userId, "에러", "error@example.com"));
    }
}