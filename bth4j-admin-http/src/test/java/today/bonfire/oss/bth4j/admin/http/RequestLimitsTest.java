package today.bonfire.oss.bth4j.admin.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class RequestLimitsTest {

    private final java.util.concurrent.ExecutorService pool = Executors.newSingleThreadExecutor();
    private RequestLimits limits;

    @AfterEach
    void tearDown() {
        if (limits != null) limits.shutdown();
        pool.shutdownNow();
    }

    @Test
    void aDeadlineThatFiresBeforeTheRequestIsMarkedReadIsReportedAndItsInterruptEndsWithTheExchange() throws Exception {
        var leftOver = new AtomicReference<Boolean>();
        var done = new CountDownLatch(1);
        // a pool clears the flag before its next task, so it is read on the same task, right after the exchange
        java.util.concurrent.Executor recording = task -> pool.execute(() -> {
            try {
                task.run();
            } finally {
                leftOver.set(Thread.currentThread().isInterrupted());
                done.countDown();
            }
        });
        limits = new RequestLimits(recording, Duration.ofMillis(50), 4);
        var inTime = new AtomicReference<Boolean>();

        limits.execute(() -> {
            var until = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            // busy, not blocked in I/O: the interrupt only sets the flag, as when the body was read just in time
            while (!RequestLimits.expired() && System.nanoTime() < until) Thread.onSpinWait();
            inTime.set(RequestLimits.requestRead());
        });

        assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(inTime.get()).isFalse();
        assertThat(leftOver.get()).isFalse();
    }

    @Test
    void aRequestReadInTimeIsNotInterruptedWhileTheHandlerWorks() throws Exception {
        limits = new RequestLimits(pool, Duration.ofMillis(50), 4);
        var inTime = new AtomicReference<Boolean>();
        var interrupted = new AtomicReference<Boolean>();
        var done = new CountDownLatch(1);

        limits.execute(() -> {
            inTime.set(RequestLimits.requestRead());
            try {
                Thread.sleep(200);
                interrupted.set(false);
            } catch (InterruptedException e) {
                interrupted.set(true);
            }
            done.countDown();
        });

        assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(inTime.get()).isTrue();
        assertThat(interrupted.get()).isFalse();
    }

    @Test
    void requestsPastTheLimitAreRefusedAndASlotFreesWhenAnExchangeEnds() throws Exception {
        var executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            limits = new RequestLimits(executor, Duration.ofSeconds(5), 1);
            var release = new CountDownLatch(1);
            var ended = new CountDownLatch(1);
            limits.execute(() -> {
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                ended.countDown();
            });

            assertThatThrownBy(() -> limits.execute(() -> {})).isInstanceOf(RejectedExecutionException.class);

            release.countDown();
            assertThat(ended.await(5, TimeUnit.SECONDS)).isTrue();
            var ran = new CountDownLatch(1);
            var deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (true) {
                try {
                    limits.execute(ran::countDown);
                    break;
                } catch (RejectedExecutionException stillHeld) {
                    if (System.nanoTime() > deadline) throw stillHeld;
                    Thread.sleep(10);
                }
            }
            assertThat(ran.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            executor.shutdownNow();
        }
    }
}
