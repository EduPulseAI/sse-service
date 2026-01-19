package xyz.catuns.edupulse.sse.config;

import lombok.RequiredArgsConstructor;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.web.servlet.config.annotation.AsyncSupportConfigurer;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import xyz.catuns.edupulse.sse.config.properties.SseProperties;

import java.util.concurrent.Executor;

/**
 * Configuration for Server-Sent Events (SSE) support.
 * Configures async request handling, CORS, and thread pools.
 */
@Configuration
@EnableConfigurationProperties(SseProperties.class)
@RequiredArgsConstructor
public class SseConfig implements WebMvcConfigurer {

    private final SseProperties sseProperties;


    /**
     * Configure async support for SSE long-lived connections.
     */
    @Override
    public void configureAsyncSupport(AsyncSupportConfigurer configurer) {
        configurer.setDefaultTimeout(sseProperties.getConnectionTimeout());
        configurer.setTaskExecutor(sseTaskExecutor());
    }

    /**
     * Configure CORS to allow SSE connections from web clients.
     * Adjust origins based on your frontend deployment.
     */
    @Override
    public void addCorsMappings(CorsRegistry registry) {
        registry.addMapping("/sse/**")
                .allowedOrigins("http://localhost:3000", "http://localhost:4200", "https://edupulse.catuns.xyz")
                .allowedMethods("GET", "OPTIONS")
                .allowedHeaders("*")
                .allowCredentials(true)
                .maxAge(3600);
    }

    /**
     * Thread pool executor for SSE async operations.
     * Handles SSE emitter tasks and heartbeat scheduling.
     */
    @Bean(name = "sseTaskExecutor")
    public AsyncTaskExecutor sseTaskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(10);
        executor.setMaxPoolSize(50);
        executor.setQueueCapacity(100);
        executor.setThreadNamePrefix("sse-executor-");
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(30);
        executor.initialize();
        return executor;
    }

    /**
     * Thread pool executor for Kafka event processing.
     * Separate from SSE executor to prevent blocking.
     */
    @Bean(name = "kafkaEventExecutor")
    public Executor kafkaEventExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(5);
        executor.setMaxPoolSize(20);
        executor.setQueueCapacity(200);
        executor.setThreadNamePrefix("kafka-event-");
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(30);
        executor.initialize();
        return executor;
    }
}