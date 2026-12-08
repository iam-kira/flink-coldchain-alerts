package coldchain;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Per-device breach alerting. Keeps the small {@link BreachLogic} state in Flink
 * keyed state (so it survives checkpoints/restarts) and emits a JSON alert once a
 * device trends warmer than the threshold for N consecutive readings.
 *
 * Late events (a reading whose event time is already behind the watermark) are
 * routed to the {@link #LATE} side output instead of corrupting the count.
 */
public class BreachDetector extends KeyedProcessFunction<String, Reading, String> {

    public static final OutputTag<Reading> LATE = new OutputTag<Reading>("late-readings") {};

    private final double thresholdC;
    private final int n;

    private transient ValueState<Integer> consecutive;
    private transient ValueState<Boolean> alerting;

    public BreachDetector(double thresholdC, int n) {
        this.thresholdC = thresholdC;
        this.n = n;
    }

    @Override
    public void open(OpenContext ctx) {
        consecutive = getRuntimeContext().getState(new ValueStateDescriptor<>("consecutive", Integer.class));
        alerting = getRuntimeContext().getState(new ValueStateDescriptor<>("alerting", Boolean.class));
    }

    @Override
    public void processElement(Reading r, Context ctx, Collector<String> out) throws Exception {
        Long ts = ctx.timestamp();
        if (ts != null && ts < ctx.timerService().currentWatermark()) {
            ctx.output(LATE, r);   // too late to affect the decision; shunt it aside
            return;
        }

        int c = consecutive.value() == null ? 0 : consecutive.value();
        boolean a = alerting.value() != null && alerting.value();

        BreachLogic.Result res = BreachLogic.onReading(new BreachLogic.State(c, a), r.temp_c, thresholdC, n);
        consecutive.update(res.state.consecutive);
        alerting.update(res.state.alerting);

        if (res.emit) {
            out.collect(String.format(
                "{\"type\":\"breach\",\"device_id\":\"%s\",\"seq\":%d,\"temp_c\":%s,\"event_ts\":%d}",
                r.device_id, r.seq, r.temp_c, r.tsMillis()));
        }
    }
}
