package coldchain;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/** One sensor message. Flink POJO rules: public no-arg constructor + public fields. */
@JsonIgnoreProperties(ignoreUnknown = true)
public class Reading {
    public String device_id;
    public double ts;          // epoch seconds (the producer writes seconds)
    public double temp_c;
    public boolean door_open;
    public long seq;

    public Reading() {}

    public long tsMillis() {
        return (long) (ts * 1000);
    }
}
