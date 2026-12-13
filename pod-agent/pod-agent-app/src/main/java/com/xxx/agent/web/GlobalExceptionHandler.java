package com.xxx.agent.web;

import com.xxx.agent.core.PodBusyStateException;
import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ErrorCodes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class GlobalExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    /** Pod 已忙 -> 409 */
    @ExceptionHandler(PodBusyStateException.class)
    public ResponseEntity<ApiResult<Void>> busy(PodBusyStateException e) {
        log.info("reject: {}", e.getMessage());
        return ResponseEntity.status(HttpStatus.CONFLICT).body(ApiResult.error(ErrorCodes.POD_BUSY, e.getMessage()));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiResult<Void>> handle(Exception e) {
        log.error("request failed", e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ApiResult.error(ErrorCodes.INTERNAL_ERROR, String.valueOf(e.getMessage())));
    }
}
