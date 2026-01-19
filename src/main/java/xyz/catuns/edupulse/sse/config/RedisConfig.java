package xyz.catuns.edupulse.sse.config;

import lombok.RequiredArgsConstructor;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisPassword;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.connection.lettuce.LettucePoolingClientConfiguration;

import java.time.Duration;

@Configuration
@RequiredArgsConstructor
public class RedisConfig {

    private final RedisProperties redisProperties;

    /**
     * Redis connection factory with connection pooling.
     */
//    @Bean
    public RedisConnectionFactory redisConnectionFactory() {
        // Standalone configuration
        RedisStandaloneConfiguration redisConfig = new RedisStandaloneConfiguration();
        redisConfig.setHostName(redisProperties.getHost());
        redisConfig.setPort(redisProperties.getPort());
        redisConfig.setDatabase(redisProperties.getDatabase());

        if (redisProperties.getPassword() != null && !redisProperties.getPassword().isEmpty()) {
            redisConfig.setPassword(RedisPassword.of(redisProperties.getPassword()));
        }

        // Connection pooling configuration
        LettucePoolingClientConfiguration poolConfig = LettucePoolingClientConfiguration.builder()
                .commandTimeout(Duration.ofMillis(redisProperties.getConnectTimeout().toMillis()))
//                .poolConfig(redisProperties.getLettuce().getPool())
                .build();

        LettuceConnectionFactory factory = new LettuceConnectionFactory(redisConfig, poolConfig);
        factory.setShareNativeConnection(true);
        factory.setValidateConnection(true);

        return factory;
    }

}
