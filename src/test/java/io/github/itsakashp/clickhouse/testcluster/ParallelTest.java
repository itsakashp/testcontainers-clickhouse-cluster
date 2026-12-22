package io.github.itsakashp.clickhouse.testcluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class ParallelTest {

    @Test
    void runsEveryStepAtOnceAndKeepsTheOrder() {
        CountDownLatch everyoneIsHere = new CountDownLatch(3);

        assertEquals(List.of(2, 4, 6), Parallel.map(List.of(1, 2, 3), n -> {
            everyoneIsHere.countDown();
            await(everyoneIsHere);
            return n * 2;
        }));
    }

    @Test
    void reportsEveryFailure() {
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> Parallel.forEach(List.of("a", "b", "c"), item -> {
                    if (!item.equals("b")) {
                        throw new IllegalStateException(item + " failed");
                    }
                }));

        assertEquals("a failed", e.getMessage());
        assertEquals("c failed", e.getSuppressed()[0].getMessage());
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("The steps didn't run at the same time");
            }
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}
