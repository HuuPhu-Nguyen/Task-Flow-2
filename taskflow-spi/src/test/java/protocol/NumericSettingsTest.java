package protocol;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class NumericSettingsTest {
    @Test
    void parsesValidNumbers() {
        assertEquals(5, NumericSettings.parseInt("SETTING", "5"));
        assertEquals(5_000_000_000L, NumericSettings.parseLong("SETTING", "5000000000"));
        assertEquals(0.25, NumericSettings.parseDouble("SETTING", "0.25"));
    }

    @Test
    void namesTheSettingAndItsWrongValue() {
        assertMessage(
                "SETTING must be a valid whole number, but it is \"5000000000\".",
                () -> NumericSettings.parseInt("SETTING", "5000000000")
        );
        assertMessage(
                "SETTING must be a valid whole number, but it is \"64MB\".",
                () -> NumericSettings.parseLong("SETTING", "64MB")
        );
        assertMessage(
                "SETTING must be a valid number, but it is \"0,25\".",
                () -> NumericSettings.parseDouble("SETTING", "0,25")
        );
    }

    private static void assertMessage(String expected, Executable parsing) {
        assertEquals(expected, assertThrows(IllegalArgumentException.class, parsing).getMessage());
    }
}
