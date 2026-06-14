package com.example.rx.schedulers;

/**
 * Фабрика готовых планировщиков (аналог одноимённого класса в RxJava).
 * Экземпляры создаются один раз и переиспользуются.
 */
public final class Schedulers {

    private static final Scheduler IO = new IOThreadScheduler();
    private static final Scheduler COMPUTATION = new ComputationScheduler();
    private static final Scheduler SINGLE = new SingleThreadScheduler();

    private Schedulers() {
    }

    /** Планировщик для блокирующих операций ввода-вывода. */
    public static Scheduler io() {
        return IO;
    }

    /** Планировщик для CPU-вычислений. */
    public static Scheduler computation() {
        return COMPUTATION;
    }

    /** Планировщик с единственным потоком. */
    public static Scheduler single() {
        return SINGLE;
    }
}
