package objectstore.minio;

import objectstore.ObjectStoreException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class MinioObjectStoreProviderTest {

    @Test
    void missingKeysAreReportedWithTheFileSizeThatNeedsObjectStorage() {
        assumeTrue(
                System.getenv(MinioObjectStoreProvider.ACCESS_KEY_ENV) == null
                        && System.getenv(MinioObjectStoreProvider.SECRET_KEY_ENV) == null,
                "This computer has object storage keys."
        );

        ObjectStoreException failure = assertThrows(
                ObjectStoreException.class,
                () -> new MinioObjectStoreProvider().open()
        );

        assertEquals(
                "Files of 8388608 bytes or more need object storage, but TASKFLOW_MINIO_ACCESS_KEY"
                        + " and TASKFLOW_MINIO_SECRET_KEY are not both set.",
                failure.getMessage()
        );
    }
}
