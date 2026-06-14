package com.example.rx.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Планировщик для операций ввода-вывода (аналог Schedulers.io()).
 * Использует кэширующий пул потоков, расширяющийся под нагрузку.
 */
public final class IOThreadScheduler implements Scheduler {

    private final ExecutorService executor = Executors.newCachedThreadPool();

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }
}
