package coldchain;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Reads cold-chain telemetry from Kafka, raises breach + silence alerts per device,
 * and writes them to the `alerts` topic.
 *
 * Watermarks are assigned on the source so they are generated per Kafka partition;
 * the job's watermark is the minimum across partitions.
 */
public class AlertJob {

    public static void main(String[] args) throws Exception {
        final String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "kafka:9092");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);   // a consistent snapshot of offsets + state every 10s

        KafkaSource<Reading> source = KafkaSource.<Reading>builder()
                .setBootstrapServers(bootstrap)
                .setTopics("telemetry")
                .setGroupId("flink-alerts")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new ReadingDeserializationSchema())
                .build();

        WatermarkStrategy<Reading> watermarks = WatermarkStrategy
                .<Reading>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((reading, recordTs) -> reading.tsMillis())
                .withIdleness(Duration.ofSeconds(10));   // don't let an idle partition stall the watermark

        DataStream<Reading> readings = env.fromSource(source, watermarks, "telemetry");

        SingleOutputStreamOperator<String> breaches = readings
                .keyBy(r -> r.device_id)
                .process(new BreachDetector(-16.0, 3))
                .uid("breach-detector");

        DataStream<String> silence = readings
                .keyBy(r -> r.device_id)
                .process(new SilenceDetector(30_000))
                .uid("silence-detector");

        DataStream<String> alerts = breaches.union(silence);

        // AT_LEAST_ONCE runs out of the box. For EXACTLY_ONCE, switch the guarantee and set a
        // transactional id prefix; you must also raise the broker's transaction.max.timeout.ms
        // above Flink's transaction.timeout.ms or the first checkpoint fails (see README).
        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic("alerts")
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        alerts.sinkTo(sink).uid("alerts-sink");

        breaches.getSideOutput(BreachDetector.LATE)
                .map(r -> "LATE device=" + r.device_id + " seq=" + r.seq)
                .print();

        env.execute("coldchain-alerts");
    }
}
