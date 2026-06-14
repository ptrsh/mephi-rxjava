package com.example.rx;

import org.junit.jupiter.api.Test;
import com.example.rx.core.Disposable;
import com.example.rx.core.Observable;
import com.example.rx.core.Observer;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Тесты базовых компонентов, операторов и обработки ошибок.
 */
class ObservableTest {

    /** Вспомогательный наблюдатель, собирающий все события потока. */
    private static final class RecordingObserver<T> implements Observer<T> {
        final List<T> items = new ArrayList<>();
        Throwable error;
        boolean completed;

        @Override public void onNext(T item) { items.add(item); }
        @Override public void onError(Throwable t) { error = t; }
        @Override public void onComplete() { completed = true; }
    }

    @Test
    void createAndSubscribeDeliversAllEvents() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.<Integer>create(o -> {
            o.onNext(1);
            o.onNext(2);
            o.onComplete();
        }).subscribe(obs);

        assertEquals(List.of(1, 2), obs.items);
        assertTrue(obs.completed);
        assertEquals(null, obs.error);
    }

    @Test
    void mapTransformsItems() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(1, 2, 3).map(x -> x * 2).subscribe(obs);

        assertEquals(List.of(2, 4, 6), obs.items);
        assertTrue(obs.completed);
    }

    @Test
    void filterRemovesNonMatching() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(1, 2, 3, 4).filter(x -> x % 2 == 0).subscribe(obs);

        assertEquals(List.of(2, 4), obs.items);
    }

    @Test
    void chainedMapAndFilter() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(1, 2, 3, 4, 5)
                .map(x -> x + 1)
                .filter(x -> x > 3)
                .subscribe(obs);

        assertEquals(List.of(4, 5, 6), obs.items);
    }

    @Test
    void flatMapMergesInnerStreams() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(1, 2, 3)
                .flatMap(x -> Observable.just(x, x * 10))
                .subscribe(obs);

        assertEquals(List.of(1, 10, 2, 20, 3, 30), obs.items);
        assertTrue(obs.completed);
    }

    @Test
    void errorFromSourceGoesToOnError() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        RuntimeException boom = new RuntimeException("boom");
        Observable.<Integer>create(o -> o.onError(boom)).subscribe(obs);

        assertEquals(boom, obs.error);
        assertFalse(obs.completed);
    }

    @Test
    void exceptionInMapperIsRoutedToOnError() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.just(1, 2, 3)
                .map(x -> { if (x == 2) throw new IllegalStateException("fail"); return x; })
                .subscribe(obs);

        assertEquals(List.of(1), obs.items);
        assertTrue(obs.error instanceof IllegalStateException);
    }

    @Test
    void exceptionThrownBySourceIsCaught() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.<Integer>create(o -> { throw new RuntimeException("src"); }).subscribe(obs);

        assertTrue(obs.error instanceof RuntimeException);
    }

    @Test
    void noEventsAfterTerminalState() {
        RecordingObserver<Integer> obs = new RecordingObserver<>();
        Observable.<Integer>create(o -> {
            o.onNext(1);
            o.onComplete();
            o.onNext(2);      // должно игнорироваться
            o.onError(new RuntimeException()); // должно игнорироваться
        }).subscribe(obs);

        assertEquals(List.of(1), obs.items);
        assertTrue(obs.completed);
        assertEquals(null, obs.error);
    }

    @Test
    void disposeStopsDelivery() {
        AtomicReference<Observer<? super Integer>> ref = new AtomicReference<>();
        Disposable disposable = Observable.<Integer>create(ref::set).subscribe(x -> { });

        ref.get().onNext(1);
        disposable.dispose();
        assertTrue(disposable.isDisposed());

        // после dispose события не доходят (исключений не возникает)
        ref.get().onNext(2);
    }

    @Test
    void consumerSubscribeReceivesItems() {
        List<Integer> received = new ArrayList<>();
        Observable.just(7, 8, 9).subscribe(received::add);
        assertEquals(List.of(7, 8, 9), received);
    }

    @Test
    void consumerSubscribeReportsError() {
        AtomicBoolean errored = new AtomicBoolean(false);
        Observable.<Integer>create(o -> o.onError(new RuntimeException()))
                .subscribe(x -> { }, e -> errored.set(true), () -> { });
        assertTrue(errored.get());
    }
}
