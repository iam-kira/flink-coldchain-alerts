package coldchain;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;

/** JSON bytes -> Reading. Returns null on a parse failure so one poison message
 *  doesn't restart-loop the job (null records are dropped by the source). */
public class ReadingDeserializationSchema extends AbstractDeserializationSchema<Reading> {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Override
    public Reading deserialize(byte[] message) throws IOException {
        try {
            return JSON.readValue(message, Reading.class);
        } catch (IOException e) {
            return null;
        }
    }
}
