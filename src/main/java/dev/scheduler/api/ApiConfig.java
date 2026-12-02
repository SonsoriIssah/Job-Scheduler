package dev.scheduler.api;

import dev.scheduler.config.SchedulerProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class ApiConfig {

    @Bean
    FilterRegistrationBean<ApiKeyFilter> apiKeyFilter(SchedulerProperties props) {
        var registration = new FilterRegistrationBean<>(new ApiKeyFilter(props.apiKey()));
        // Job endpoints and metrics need the key; /actuator/health stays open for health checks.
        registration.addUrlPatterns("/v1/*", "/actuator/metrics", "/actuator/metrics/*");
        return registration;
    }
}
