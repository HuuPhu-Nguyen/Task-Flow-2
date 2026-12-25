package server.db;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import server.registry.PeerRegistryStore;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A store that leaves out a check, such as the one for late results, must not
 * compile. A default body would hide the gap.
 */
class StoreInterfacesTest {
    @ParameterizedTest
    @ValueSource(classes = {
            JobStateStore.class,
            BrokerOutboxStore.class,
            PeerRegistryStore.class,
            OrphanOutputStateStore.class,
            HistoryRetentionStore.class
    })
    void noStorageMethodHasDefaultBody(Class<?> store) {
        assertEquals(
                List.of(),
                Arrays.stream(store.getMethods()).filter(Method::isDefault).map(Method::toString).toList()
        );
    }
}
