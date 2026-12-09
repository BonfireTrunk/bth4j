package today.bonfire.oss.bth4j.admin.http;

import java.time.Duration;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Bounds what a slow or crowding client can hold. The JDK server reads a request on the thread the executor
 * gives it and, by default, without a time limit. Every exchange here runs under a deadline: from its start
 * until the request body is read, and again from the start of the response until the exchange ends. A deadline
 * that passes interrupts the thread, which closes the connection the thread is blocked on. The time the handler
 * spends on the store is not counted, so a store call is never interrupted. Exchanges past the limit of running
 * ones are refused before they start, and the JDK server closes their connection.
 */
final class RequestLimits implements Executor {

    private static final ThreadLocal<Deadline> CURRENT = new ThreadLocal<>();

    private final Executor delegate;
    private final Duration timeout;
    private final Semaphore running;
    private final ScheduledThreadPoolExecutor timer;

    RequestLimits(Executor delegate, Duration timeout, int maxRunning) {
        this.delegate = delegate;
        this.timeout = timeout;
        this.running = new Semaphore(maxRunning);
        this.timer = new ScheduledThreadPoolExecutor(
                1, Thread.ofVirtual().name("bth4j-admin-deadlines").factory());
        this.timer.setRemoveOnCancelPolicy(true);
    }

    @Override
    public void execute(Runnable exchange) {
        if (!running.tryAcquire()) {
            throw new RejectedExecutionException("too many admin requests running");
        }
        try {
            delegate.execute(() -> run(exchange));
        } catch (RuntimeException e) {
            running.release();
            throw e;
        }
    }

    private void run(Runnable exchange) {
        var deadline = new Deadline(Thread.currentThread());
        CURRENT.set(deadline);
        try {
            deadline.arm();
            exchange.run();
        } finally {
            CURRENT.remove();
            if (deadline.end()) {
                // the deadline's interrupt has done its work on the connection; the thread may be a pooled one
                Thread.interrupted();
            }
            running.release();
        }
    }

    /**
     * The request is read: the handler's own work, the store calls, is not timed.
     *
     * @return false when the deadline fired first; the thread then carries the interrupt, so the request must be
     *     dropped before it reaches the store
     */
    static boolean requestRead() {
        var deadline = CURRENT.get();
        return deadline == null || deadline.disarmInTime();
    }

    /** The response starts: it must be written before the timeout. */
    static void responding() {
        var deadline = CURRENT.get();
        if (deadline != null) deadline.arm();
    }

    /** @return true when the current exchange ran past its deadline and its connection was closed */
    static boolean expired() {
        var deadline = CURRENT.get();
        return deadline != null && deadline.fired();
    }

    void shutdown() {
        timer.shutdownNow();
    }

    private final class Deadline {
        private final Thread thread;
        private ScheduledFuture<?> pending;
        private long generation;
        private boolean fired;

        Deadline(Thread thread) {
            this.thread = thread;
        }

        synchronized void arm() {
            if (fired || pending != null) return;
            var armed = ++generation;
            try {
                pending = timer.schedule(() -> expire(armed), timeout.toNanos(), TimeUnit.NANOSECONDS);
            } catch (RejectedExecutionException stopping) {
                // the server is stopping, which ends this exchange anyway
            }
        }

        synchronized void disarm() {
            if (pending != null) {
                pending.cancel(false);
                pending = null;
            }
        }

        /** @return false when the deadline fired before this call; no interrupt can follow once this returns */
        synchronized boolean disarmInTime() {
            disarm();
            return !fired;
        }

        /** @return true when the deadline fired; no interrupt can follow once this returns */
        synchronized boolean end() {
            disarm();
            return fired;
        }

        synchronized boolean fired() {
            return fired;
        }

        /** @param armed the arming this expiry belongs to; a later arming has its own */
        private synchronized void expire(long armed) {
            if (pending == null || armed != generation) return;
            pending = null;
            fired = true;
            thread.interrupt();
        }
    }
}
