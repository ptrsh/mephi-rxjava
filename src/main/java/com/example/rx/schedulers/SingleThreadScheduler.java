package com.example.rx.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Планировщик с единственным потоком (аналог Schedulers.single()).
 * Гарантирует последовательное выполнение задач в одном потоке.
 */
public final class SingleThreadScheduler implements Scheduler {

    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }
}
