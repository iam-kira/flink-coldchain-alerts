package coldchain;

/**
 * Pure breach-decision logic, with no Flink types, so it is plainly unit-testable.
 *
 * Rule: alert once after {@code n} consecutive readings strictly warmer than
 * {@code thresholdC}, then stay quiet until a reading drops back to/under the
 * threshold (which re-arms it). {@link BreachDetector} threads this through Flink
 * keyed state; the decision itself lives here.
 */
public final class BreachLogic {

    private BreachLogic() {}

    /** The small per-device state the decision needs. */
    public static final class State {
        public int consecutive;
        public boolean alerting;

        public State() {}

        public State(int consecutive, boolean alerting) {
            this.consecutive = consecutive;
            this.alerting = alerting;
        }
    }

    public static final class Result {
        public final State state;
        public final boolean emit;

        public Result(State state, boolean emit) {
            this.state = state;
            this.emit = emit;
        }
    }

    public static Result onReading(State prev, double tempC, double thresholdC, int n) {
        int consecutive = prev.consecutive;
        boolean alerting = prev.alerting;
        boolean emit = false;

        if (tempC > thresholdC) {
            consecutive++;
            if (consecutive >= n && !alerting) {
                emit = true;
                alerting = true;
            }
        } else {
            consecutive = 0;
            alerting = false;
        }
        return new Result(new State(consecutive, alerting), emit);
    }
}
