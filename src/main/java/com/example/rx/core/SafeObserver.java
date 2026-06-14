package com.example.rx.core;

/**
 * Защищённая обёртка наблюдателя, используемая на верхнем уровне подписки.
 * Гарантирует, что после отмены ({@link Disposable}) или терминального события
 * ({@code onError}/{@code onComplete}) события больше не доставляются,
 * а исключения из {@code onNext} перенаправляются в {@code onError}.
 *
 * @param <T> тип элементов потока
 */
final class SafeObserver<T> implements Observer<T> {

    private final Observer<? super T> actual;
    private final Disposable disposable;
    private volatile boolean done;

    SafeObserver(Observer<? super T> actual, Disposable disposable) {
        this.actual = actual;
        this.disposable = disposable;
    }

    @Override
    public void onNext(T item) {
        if (done || disposable.isDisposed()) {
            return;
        }
        try {
            actual.onNext(item);
        } catch (Throwable t) {
            onError(t);
        }
    }

    @Override
    public void onError(Throwable t) {
        if (done || disposable.isDisposed()) {
            return;
        }
        done = true;
        actual.onError(t);
    }

    @Override
    public void onComplete() {
        if (done || disposable.isDisposed()) {
            return;
        }
        done = true;
        actual.onComplete();
    }
}
