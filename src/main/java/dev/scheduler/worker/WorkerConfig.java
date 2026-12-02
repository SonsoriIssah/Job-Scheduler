package dev.scheduler.worker;

import dev.scheduler.config.SchedulerProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class WorkerConfig {

    @Bean
    RetryPolicy retryPolicy(SchedulerProperties props) {
        return new RetryPolicy(props.retry().base(), props.retry().cap());
    }
}
