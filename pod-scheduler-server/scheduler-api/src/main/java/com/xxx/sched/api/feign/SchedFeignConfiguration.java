package com.xxx.sched.api.feign;

import feign.Logger;
import feign.RequestInterceptor;
import feign.Retryer;
import feign.codec.ErrorDecoder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;

/**
 * Feign 公共配置，通过 {@code @EnableFeignClients(defaultConfiguration = SchedFeignConfiguration.class)} 引入。
 * Feign 本身不重试，由业务层重试（所有接口按 taskId 幂等）。
 */
public class SchedFeignConfiguration {

    @Bean
    public ErrorDecoder schedErrorDecoder() {
        return new SchedErrorDecoder();
    }

    @Bean
    public RequestInterceptor schedRequestInterceptor(@Value("${sched.internal-token:}") String token) {
        return new SchedRequestInterceptor(token);
    }

    @Bean
    public Retryer feignRetryer() {
        return Retryer.NEVER_RETRY;
    }

    @Bean
    public Logger.Level feignLoggerLevel() {
        return Logger.Level.BASIC;
    }
}
