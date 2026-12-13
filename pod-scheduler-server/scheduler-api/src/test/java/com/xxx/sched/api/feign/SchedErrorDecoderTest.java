package com.xxx.sched.api.feign;

import com.xxx.sched.api.dto.ApiResult;
import com.xxx.sched.api.dto.ErrorCodes;
import feign.FeignException;
import feign.Request;
import feign.Response;
import feign.RetryableException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchedErrorDecoderTest {

    private final SchedErrorDecoder decoder = new SchedErrorDecoder();

    private static Request dummyRequest() {
        return Request.create(Request.HttpMethod.POST, "http://localhost/test", Map.of(), null, StandardCharsets.UTF_8, null);
    }

    private static Response response(int status, String body) {
        Response.Builder builder = Response.builder()
                .status(status)
                .reason("status-" + status)
                .request(dummyRequest())
                .headers(Map.of());
        if (body != null) {
            builder.body(body, StandardCharsets.UTF_8);
        }
        return builder.build();
    }

    @Test
    void decodes409ToPodBusyException() {
        Exception ex = decoder.decode("Client#assign", response(409,
                "{\"code\":\"POD_BUSY\",\"message\":\"executor busy\"}"));

        assertThat(ex).isInstanceOf(PodBusyException.class)
                .hasMessageContaining("409")
                .hasMessageContaining("POD_BUSY")
                .hasMessageContaining("executor busy");
    }

    @Test
    void decodes503NotLeaderToNotLeaderException() {
        Exception ex = decoder.decode("SchedulerClient#apply", response(503,
                "{\"code\":\"NOT_LEADER\",\"message\":\"standby node\"}"));

        assertThat(ex).isInstanceOf(NotLeaderException.class)
                .hasMessageContaining("503")
                .hasMessageContaining(ErrorCodes.NOT_LEADER);
    }

    @Test
    void decodes503WithoutNotLeaderCodeToRemoteUnavailableException() {
        Exception ex = decoder.decode("SchedulerClient#apply", response(503,
                "{\"code\":\"INTERNAL_ERROR\",\"message\":\"overloaded\"}"));

        assertThat(ex).isInstanceOf(RemoteUnavailableException.class)
                .hasMessageContaining("503");
    }

    @Test
    void decodesOther5xxToRemoteUnavailableException() {
        Exception ex500 = decoder.decode("Client#call", response(500, "internal error"));
        Exception ex502 = decoder.decode("Client#call", response(502, null));

        assertThat(ex500).isInstanceOf(RemoteUnavailableException.class);
        assertThat(ex502).isInstanceOf(RemoteUnavailableException.class);
    }

    @Test
    void decodes4xxJsonToRemoteCallExceptionWithCodeAndMessage() {
        Exception ex = decoder.decode("Client#getJob", response(404,
                "{\"code\":\"NOT_FOUND\",\"message\":\"job missing\"}"));

        assertThat(ex).isInstanceOf(RemoteCallException.class);
        RemoteCallException rce = (RemoteCallException) ex;
        assertThat(rce.status()).isEqualTo(404);
        assertThat(rce.code()).isEqualTo(ErrorCodes.NOT_FOUND);
        assertThat(rce.getMessage()).contains("job missing");
    }

    @Test
    void decodes4xxNonJsonOrEmptyBodyToRemoteCallException() {
        Exception nonJson = decoder.decode("Client#bad", response(400, "plain text error"));
        Exception nullBody = decoder.decode("Client#unauth", response(401, null));

        assertThat(nonJson).isInstanceOf(RemoteCallException.class);
        assertThat(((RemoteCallException) nonJson).status()).isEqualTo(400);
        assertThat(((RemoteCallException) nonJson).code()).isNull();

        assertThat(nullBody).isInstanceOf(RemoteCallException.class);
        assertThat(((RemoteCallException) nullBody).status()).isEqualTo(401);
        assertThat(((RemoteCallException) nullBody).code()).isNull();
    }

    @Test
    void remoteCallConvertsFeignAndRetryableExceptions() {
        Request req = dummyRequest();
        RetryableException retryable = new RetryableException(-1, "connect timed out", Request.HttpMethod.GET, (Long) null, req);
        assertThatThrownBy(() -> Remote.call(() -> {
            throw retryable;
        })).isInstanceOf(RemoteUnavailableException.class).hasCause(retryable);

        FeignException feign500 = new FeignException.InternalServerError("boom", req, null, null);
        assertThatThrownBy(() -> Remote.call(() -> {
            throw feign500;
        })).isInstanceOf(RemoteUnavailableException.class).hasCause(feign500);

        FeignException feign404 = new FeignException.NotFound("missing", req, null, null);
        assertThatThrownBy(() -> Remote.call(() -> {
            throw feign404;
        })).isInstanceOf(RemoteCallException.class)
                .extracting(e -> ((RemoteCallException) e).status())
                .isEqualTo(404);

        PodBusyException busy = new PodBusyException("busy");
        assertThatThrownBy(() -> Remote.run(() -> {
            throw busy;
        })).isSameAs(busy);

        assertThat(Remote.call(() -> ApiResult.ok("v")).data()).isEqualTo("v");
    }

    @Test
    void internalTokenFilterSupportChecksTokenOnlyWhenConfigured() {
        assertThat(InternalTokenFilterSupport.accepted(null, null)).isTrue();
        assertThat(InternalTokenFilterSupport.accepted("   ", "anything")).isTrue();
        assertThat(InternalTokenFilterSupport.accepted("secret", "secret")).isTrue();
        assertThat(InternalTokenFilterSupport.accepted("secret", "wrong")).isFalse();
        assertThat(InternalTokenFilterSupport.accepted("secret", null)).isFalse();
    }
}
