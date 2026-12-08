package coldchain;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Per-device silence alerting. Each reading arms an event-time timer gapMillis in
 * the future and cancels the previous one; if no reading arrives in time, the timer
 * fires and we emit a "silent" alert. Event time (not wall clock) is deliberate:
 * it reflects when data actually stopped, and behaves correctly on replay.
 */
public class SilenceDetector extends KeyedProcessFunction<String, Reading, String> {

    private final long gapMillis;
    private transient ValueState<Long> armedTimer;

    public SilenceDetector(long gapMillis) {
        this.gapMillis = gapMillis;
    }

    @Override
    public void open(OpenContext ctx) {
        armedTimer = getRuntimeContext().getState(new ValueStateDescriptor<>("armedTimer", Long.class));
    }

    @Override
    public void processElement(Reading r, Context ctx, Collector<String> out) throws Exception {
        Long ts = ctx.timestamp();
        if (ts == null) {
            return;
        }
        Long prev = armedTimer.value();
        if (prev != null) {
            ctx.timerService().deleteEventTimeTimer(prev);
        }
        long fire = ts + gapMillis;
        ctx.timerService().registerEventTimeTimer(fire);
        armedTimer.update(fire);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) {
        out.collect(String.format(
            "{\"type\":\"silent\",\"device_id\":\"%s\",\"event_ts\":%d}",
            ctx.getCurrentKey(), timestamp - gapMillis));
        armedTimer.clear();
    }
}
