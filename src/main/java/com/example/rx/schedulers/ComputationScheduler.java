package com.example.rx.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Планировщик для вычислительных задач (аналог Schedulers.computation()).
 * Использует пул фиксированного размера по числу доступных процессоров.
 */
public final class ComputationScheduler implements Scheduler {

    private final ExecutorService executor =
            Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }
}
