package com.example.rx.core;

/**
 * Источник потока: логика, которая выполняется при подписке наблюдателя.
 * Используется в {@link Observable#create(OnSubscribe)}.
 *
 * @param <T> тип эмитируемых элементов
 */
@FunctionalInterface
public interface OnSubscribe<T> {

    /** Производит элементы и доставляет их переданному наблюдателю. */
    void subscribe(Observer<? super T> observer);
}
