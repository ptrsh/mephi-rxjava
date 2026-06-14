package com.example.rx.core;

/**
 * Управление подпиской: позволяет отменить поток и узнать его состояние.
 */
public interface Disposable {

    /** Отменяет подписку; дальнейшие события не должны доставляться. */
    void dispose();

    /** @return {@code true}, если подписка уже отменена. */
    boolean isDisposed();
}
