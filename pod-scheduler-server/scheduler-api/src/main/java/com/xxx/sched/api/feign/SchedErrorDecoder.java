package com.xxx.sched.api.feign;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.xxx.sched.api.dto.ErrorCodes;
import feign.Response;
import feign.codec.ErrorDecoder;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;

/**
 * 409 -> {@link PodBusyException}；503 NOT_LEADER -> {@link NotLeaderException}；
 * 其他 5xx -> {@link RemoteUnavailableException}；其余 -> {@link RemoteCallException}。
 * 连接失败由 {@link Remote#call} 统一转换为 {@link RemoteUnavailableException}。
 */
public class SchedErrorDecoder implements ErrorDecoder {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public Exception decode(String methodKey, Response response) {
        int status = response.status();
        String code = null;
        String message = null;
        if (response.body() != null) {
            try (InputStream in = response.body().asInputStream()) {
                String body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
                JsonNode node = MAPPER.readTree(body);
                if (node != null) {
                    code = node.path("code").asText(null);
                    message = node.path("message").asText(null);
                }
            } catch (Exception ignored) {
                // 非 JSON 响应体
            }
        }
        String detail = methodKey + " -> " + status + " " + (code == null ? "" : code) + " " + (message == null ? "" : message);
        if (status == 409) {
            return new PodBusyException(detail);
        }
        if (status == 503 && ErrorCodes.NOT_LEADER.equals(code)) {
            return new NotLeaderException(detail);
        }
        if (status >= 500) {
            return new RemoteUnavailableException(detail, null);
        }
        return new RemoteCallException(status, code, message);
    }
}
