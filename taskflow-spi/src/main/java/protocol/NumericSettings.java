package protocol;

/** Parses numeric settings, so that a wrong value is reported with the name of its setting. */
public final class NumericSettings {
    private NumericSettings() {
    }

    public static int parseInt(String name, String value) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw invalid(name, value, "a valid whole number", e);
        }
    }

    public static long parseLong(String name, String value) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw invalid(name, value, "a valid whole number", e);
        }
    }

    public static double parseDouble(String name, String value) {
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException e) {
            throw invalid(name, value, "a valid number", e);
        }
    }

    private static IllegalArgumentException invalid(String name,
                                                    String value,
                                                    String expected,
                                                    NumberFormatException cause) {
        return new IllegalArgumentException(
                name + " must be " + expected + ", but it is \"" + value + "\".",
                cause
        );
    }
}
