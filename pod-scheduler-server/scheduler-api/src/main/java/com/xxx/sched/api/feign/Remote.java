package com.xxx.sched.api.feign;

import feign.FeignException;
import feign.RetryableException;

import java.util.function.Supplier;

/** 把 Feign 的连接失败、超时统一转换为 {@link RemoteUnavailableException} */
public final class Remote {

    private Remote() {
    }

    public static <T> T call(Supplier<T> supplier) {
        try {
            return supplier.get();
        } catch (RetryableException e) {
            throw new RemoteUnavailableException(e.getMessage(), e);
        } catch (PodBusyException | NotLeaderException | RemoteUnavailableException | RemoteCallException e) {
            throw e;
        } catch (FeignException e) {
            if (e.status() < 0 || e.status() >= 500) {
                throw new RemoteUnavailableException(e.getMessage(), e);
            }
            throw new RemoteCallException(e.status(), null, e.getMessage());
        }
    }

    public static void run(Runnable runnable) {
        call(() -> {
            runnable.run();
            return null;
        });
    }
}
