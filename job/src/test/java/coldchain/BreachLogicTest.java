package coldchain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class BreachLogicTest {

    /** Feed temps through the logic; record whether each reading emitted an alert. */
    private static boolean[] feed(double[] temps, double thresholdC, int n) {
        boolean[] emits = new boolean[temps.length];
        BreachLogic.State s = new BreachLogic.State();
        for (int i = 0; i < temps.length; i++) {
            BreachLogic.Result r = BreachLogic.onReading(s, temps[i], thresholdC, n);
            s = r.state;
            emits[i] = r.emit;
        }
        return emits;
    }

    @Test
    void alertsAfterNConsecutive() {
        // threshold -16: a reading > -16 (warmer) is "over". -20 is fine; -15/-14/-13 are over.
        boolean[] e = feed(new double[] {-20, -15, -14, -13}, -16.0, 3);
        assertFalse(e[0]);
        assertFalse(e[1]);
        assertFalse(e[2]);
        assertTrue(e[3]); // third consecutive over-threshold reading
    }

    @Test
    void onlyAlertsOnceWhileStillOver() {
        boolean[] e = feed(new double[] {-15, -14, -13, -12, -11}, -16.0, 3);
        int count = 0;
        for (boolean b : e) {
            if (b) {
                count++;
            }
        }
        assertEquals(1, count);
    }

    @Test
    void reArmsAfterDroppingBackUnder() {
        boolean[] e = feed(new double[] {-15, -14, -13, -20, -15, -14}, -16.0, 3);
        assertTrue(e[2]);   // first breach
        assertFalse(e[5]);  // only 2 consecutive after the reset -> no second alert yet
    }
}
