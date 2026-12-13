package com.xxx.agent.executor;

import com.xxx.agent.api.dto.JobRequest;
import com.xxx.agent.config.AgentProperties;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.util.Map;

/** 同 Pod 内算法容器（localhost）的 HTTP 客户端 */
@Component
public class AlgorithmClient {
    private final RestClient client;

    public AlgorithmClient(AgentProperties props) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout((int) props.algorithm().connectTimeout().toMillis());
        factory.setReadTimeout((int) props.algorithm().readTimeout().toMillis());
        this.client = RestClient.builder().baseUrl(props.algorithm().baseUrl()).requestFactory(factory).build();
    }

    public boolean healthy() {
        try {
            client.get().uri("/health").retrieve().toBodilessEntity();
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /** POST /run -> 202 */
    public void run(JobRequest job, Map<String, Object> params) {
        try {
            client.post().uri("/run")
                    .body(Map.of(
                            "taskId", job.taskId(),
                            "stage", job.stage(),
                            "inputDir", job.inputDir(),
                            "outputDir", job.outputDir(),
                            "inputSizeBytes", job.inputSizeBytes(),
                            "params", params))
                    .retrieve()
                    .toBodilessEntity();
        } catch (RestClientException e) {
            throw new AlgorithmUnavailableException("algorithm /run failed: " + e.getMessage(), e);
        }
    }

    public AlgoStatus status(String taskId) {
        try {
            return client.get().uri("/status/{taskId}", taskId).retrieve().body(AlgoStatus.class);
        } catch (HttpClientErrorException e) {
            if (e.getStatusCode().isSameCodeAs(HttpStatusCode.valueOf(404))) {
                throw new AlgoTaskNotFoundException(taskId);
            }
            throw new AlgorithmUnavailableException("algorithm /status failed: " + e.getMessage(), e);
        } catch (RestClientException e) {
            throw new AlgorithmUnavailableException("algorithm /status failed: " + e.getMessage(), e);
        }
    }

    public static class AlgorithmUnavailableException extends RuntimeException {
        public AlgorithmUnavailableException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** 算法返回“任务不存在”：说明算法容器已重启 */
    public static class AlgoTaskNotFoundException extends RuntimeException {
        public AlgoTaskNotFoundException(String taskId) {
            super("algorithm does not know task " + taskId);
        }
    }
}
