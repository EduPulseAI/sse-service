package xyz.catuns.edupulse.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import xyz.catuns.spring.jwt.autoconfigure.annotation.EnableJwtSecurity;

@EnableJwtSecurity
@SpringBootApplication
public class RealTimeGatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(RealTimeGatewayApplication.class, args);
    }

}
