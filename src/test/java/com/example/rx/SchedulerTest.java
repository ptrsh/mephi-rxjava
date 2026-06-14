package com.example.rx;

import org.junit.jupiter.api.Test;
import com.example.rx.core.Observable;
import com.example.rx.schedulers.ComputationScheduler;
import com.example.rx.schedulers.IOThreadScheduler;
import com.example.rx.schedulers.Scheduler;
import com.example.rx.schedulers.SingleThreadScheduler;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Тесты планировщиков и операторов subscribeOn/observeOn в многопоточной среде.
 */
class SchedulerTest {

    @Test
    void schedulerExecutesTaskOnAnotherThread() throws InterruptedException {
        for (Scheduler scheduler : List.of(
                new IOThreadScheduler(), new ComputationScheduler(), new SingleThreadScheduler())) {
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<String> threadName = new AtomicReference<>();
            scheduler.execute(() -> {
                threadName.set(Thread.currentThread().getName());
                latch.countDown();
            });
            assertTrue(latch.await(2, TimeUnit.SECONDS));
            assertNotEquals(Thread.currentThread().getName(), threadName.get());
        }
    }

    @Test
    void subscribeOnRunsSourceOnSchedulerThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> sourceThread = new AtomicReference<>();

        Observable.<Integer>create(o -> {
                    sourceThread.set(Thread.currentThread().getName());
                    o.onNext(1);
                    o.onComplete();
                })
                .subscribeOn(new IOThreadScheduler())
                .subscribe(x -> { }, e -> { }, latch::countDown);

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertNotEquals(Thread.currentThread().getName(), sourceThread.get());
    }

    @Test
    void observeOnDeliversEventsOnSchedulerThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> deliveryThread = new AtomicReference<>();

        Observable.just(1, 2, 3)
                .observeOn(new SingleThreadScheduler())
                .subscribe(
                        x -> deliveryThread.set(Thread.currentThread().getName()),
                        e -> { },
                        latch::countDown);

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertNotEquals(Thread.currentThread().getName(), deliveryThread.get());
    }

    @Test
    void allItemsDeliveredAcrossThreads() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        ConcurrentLinkedQueue<Integer> received = new ConcurrentLinkedQueue<>();

        Observable.just(1, 2, 3, 4, 5)
                .subscribeOn(new ComputationScheduler())
                .observeOn(new IOThreadScheduler())
                .map(x -> x * 2)
                .subscribe(received::add, e -> { }, latch::countDown);

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals(5, received.size());
        assertTrue(received.containsAll(List.of(2, 4, 6, 8, 10)));
    }

    @Test
    void flatMapDoesNotDeliverOnNextConcurrently() throws InterruptedException {
        // Вложенные потоки работают в разных потоках io(); проверяем, что
        // flatMap сериализует доставку и НЕ вызывает onNext параллельно.
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger inFlight = new AtomicInteger(0);
        AtomicBoolean concurrent = new AtomicBoolean(false);
        ConcurrentLinkedQueue<Integer> received = new ConcurrentLinkedQueue<>();

        Observable.just(1, 2, 3, 4, 5)
                .flatMap(x -> Observable.just(x, x * 10)
                        .subscribeOn(new IOThreadScheduler()))
                .subscribe(
                        v -> {
                            if (inFlight.incrementAndGet() != 1) {
                                concurrent.set(true);   // одновременный onNext — нарушение контракта
                            }
                            received.add(v);
                            inFlight.decrementAndGet();
                        },
                        e -> { },
                        latch::countDown);

        assertTrue(latch.await(3, TimeUnit.SECONDS));
        assertFalse(concurrent.get(), "onNext не должен вызываться параллельно");
        assertEquals(10, received.size());
    }
}
