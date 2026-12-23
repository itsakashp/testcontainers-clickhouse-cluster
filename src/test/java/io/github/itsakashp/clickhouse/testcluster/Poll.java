package io.github.itsakashp.clickhouse.testcluster;

import java.time.Duration;
import java.util.function.BooleanSupplier;

/** Waits for something the library has no method for. */
final class Poll {

    private Poll() {}

    static void until(String expectation, Duration timeout, BooleanSupplier isMet) {
        Deadline deadline = Deadline.after(timeout);
        while (!isMet.getAsBoolean()) {
            if (deadline.hasPassed()) {
                throw new AssertionError("Not true after " + Deadline.format(timeout) + ": " + expectation);
            }
            deadline.awaitNextPoll();
        }
    }
}
