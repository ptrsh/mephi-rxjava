package com.example.rx.core;

import com.example.rx.schedulers.Scheduler;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Реактивный поток данных. Хранит источник {@link OnSubscribe} и предоставляет
 * операторы преобразования ({@code map}, {@code filter}, {@code flatMap}),
 * управление потоками выполнения ({@code subscribeOn}, {@code observeOn})
 * и механизм подписки, возвращающий {@link Disposable}.
 *
 * @param <T> тип элементов потока
 */
public final class Observable<T> {

    private final OnSubscribe<T> source;

    private Observable(OnSubscribe<T> source) {
        this.source = source;
    }

    // ------------------------------------------------------------------
    // Фабричные методы
    // ------------------------------------------------------------------

    /** Создаёт поток на основе произвольной логики эмиссии. */
    public static <T> Observable<T> create(OnSubscribe<T> source) {
        return new Observable<>(source);
    }

    /** Создаёт поток, эмитирующий заданные элементы и завершающийся. */
    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(observer -> {
            for (T item : Arrays.asList(items)) {
                observer.onNext(item);
            }
            observer.onComplete();
        });
    }

    // ------------------------------------------------------------------
    // Подписка
    // ------------------------------------------------------------------

    /**
     * Подписывает наблюдателя на поток. Возвращаемый {@link Disposable}
     * позволяет отменить подписку, после чего события не доставляются.
     */
    public Disposable subscribe(Observer<? super T> observer) {
        BooleanDisposable disposable = new BooleanDisposable();
        // Обёртка соблюдает контракт: уважает отмену, гарантирует терминальность
        // и переводит исключения из onNext в onError.
        SafeObserver<T> safe = new SafeObserver<>(observer, disposable);
        try {
            source.subscribe(safe);
        } catch (Throwable t) {
            safe.onError(t);
        }
        return disposable;
    }

    /** Упрощённая подписка только с обработчиком элементов. */
    public Disposable subscribe(java.util.function.Consumer<? super T> onNext) {
        return subscribe(onNext, error -> { throw new RuntimeException(error); }, () -> { });
    }

    /** Упрощённая подписка с обработчиками элементов, ошибок и завершения. */
    public Disposable subscribe(java.util.function.Consumer<? super T> onNext,
                                java.util.function.Consumer<? super Throwable> onError,
                                Runnable onComplete) {
        return subscribe(new Observer<T>() {
            @Override public void onNext(T item) { onNext.accept(item); }
            @Override public void onError(Throwable t) { onError.accept(t); }
            @Override public void onComplete() { onComplete.run(); }
        });
    }

    // ------------------------------------------------------------------
    // Операторы преобразования
    // ------------------------------------------------------------------

    /** Преобразует каждый элемент потока функцией {@code mapper}. */
    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        return create(downstream -> subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                try {
                    downstream.onNext(mapper.apply(item));
                } catch (Throwable t) {
                    onError(t);
                }
            }
            @Override public void onError(Throwable t) { downstream.onError(t); }
            @Override public void onComplete() { downstream.onComplete(); }
        }));
    }

    /** Пропускает только элементы, удовлетворяющие предикату. */
    public Observable<T> filter(Predicate<? super T> predicate) {
        return create(downstream -> subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                try {
                    if (predicate.test(item)) {
                        downstream.onNext(item);
                    }
                } catch (Throwable t) {
                    onError(t);
                }
            }
            @Override public void onError(Throwable t) { downstream.onError(t); }
            @Override public void onComplete() { downstream.onComplete(); }
        }));
    }

    /**
     * Преобразует каждый элемент во вложенный {@link Observable} и
     * объединяет элементы всех вложенных потоков в единый поток.
     * {@code onComplete} вызывается после завершения внешнего и всех вложенных потоков.
     */
    public <R> Observable<R> flatMap(Function<? super T, ? extends Observable<? extends R>> mapper) {
        return create(downstream -> {
            // active — число незавершённых потоков (внешний + активные вложенные).
            AtomicInteger active = new AtomicInteger(1);
            // Общий монитор сериализует ВСЕ обращения к downstream: вложенные
            // потоки могут работать в разных потоках (например, через subscribeOn),
            // а контракт Rx запрещает параллельные вызовы onNext/onError/onComplete.
            Object lock = new Object();
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    Observable<? extends R> inner;
                    try {
                        inner = mapper.apply(item);
                    } catch (Throwable t) {
                        onError(t);
                        return;
                    }
                    active.incrementAndGet();
                    inner.subscribe(new Observer<R>() {
                        @Override
                        public void onNext(R value) {
                            synchronized (lock) { downstream.onNext(value); }
                        }
                        @Override
                        public void onError(Throwable t) {
                            synchronized (lock) { downstream.onError(t); }
                        }
                        @Override
                        public void onComplete() {
                            if (active.decrementAndGet() == 0) {
                                synchronized (lock) { downstream.onComplete(); }
                            }
                        }
                    });
                }
                @Override
                public void onError(Throwable t) {
                    synchronized (lock) { downstream.onError(t); }
                }
                @Override
                public void onComplete() {
                    if (active.decrementAndGet() == 0) {
                        synchronized (lock) { downstream.onComplete(); }
                    }
                }
            });
        });
    }

    // ------------------------------------------------------------------
    // Управление потоками выполнения
    // ------------------------------------------------------------------

    /** Выполняет подписку на источник в потоке заданного планировщика. */
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(observer -> scheduler.execute(() -> source.subscribe(observer)));
    }

    /**
     * Доставляет события наблюдателю в потоке заданного планировщика.
     * <p>
     * Упрощённая реализация: каждое событие отправляется через
     * {@code scheduler.execute}. Для {@link com.example.rx.schedulers.SingleThreadScheduler}
     * порядок элементов сохраняется (один FIFO-поток). Для многопоточных
     * планировщиков (io / computation) строгий порядок НЕ гарантируется —
     * в настоящей RxJava для этого используется потокобезопасная очередь
     * с одним циклом выгрузки (drain loop).
     */
    public Observable<T> observeOn(Scheduler scheduler) {
        return create(downstream -> subscribe(new Observer<T>() {
            @Override public void onNext(T item) { scheduler.execute(() -> downstream.onNext(item)); }
            @Override public void onError(Throwable t) { scheduler.execute(() -> downstream.onError(t)); }
            @Override public void onComplete() { scheduler.execute(downstream::onComplete); }
        }));
    }
}
