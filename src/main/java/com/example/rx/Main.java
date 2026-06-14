package com.example.rx;

import com.example.rx.core.Disposable;
import com.example.rx.core.Observable;
import com.example.rx.schedulers.Schedulers;

/**
 * Демонстрация возможностей библиотеки: операторы, планировщики, отмена подписки.
 */
public final class Main {

    public static void main(String[] args) throws InterruptedException {
        // 1. Базовый поток + map + filter
        Observable.just(1, 2, 3, 4, 5)
                .filter(x -> x % 2 == 1)
                .map(x -> "нечётное: " + x)
                .subscribe(System.out::println);

        // 2. flatMap — разворачивание вложенных потоков
        Observable.just(1, 2, 3)
                .flatMap(x -> Observable.just(x, x * 10))
                .subscribe(x -> System.out.println("flatMap -> " + x));

        // 3. Управление потоками: подписка в io(), обработка в single()
        Observable.<Integer>create(observer -> {
                    for (int i = 0; i < 3; i++) {
                        observer.onNext(i);
                    }
                    observer.onComplete();
                })
                .subscribeOn(Schedulers.io())
                .observeOn(Schedulers.single())
                .subscribe(x -> System.out.println(
                        "[" + Thread.currentThread().getName() + "] значение = " + x));

        // 4. Отмена подписки через Disposable
        Disposable disposable = Observable.just(10, 20, 30).subscribe(System.out::println);
        disposable.dispose();
        System.out.println("Подписка отменена: " + disposable.isDisposed());

        Thread.sleep(500); // даём время асинхронным задачам завершиться
    }
}
