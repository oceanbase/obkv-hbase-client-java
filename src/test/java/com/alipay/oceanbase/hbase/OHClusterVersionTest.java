package com.alipay.oceanbase.hbase;

import com.alipay.oceanbase.hbase.exception.FeatureNotSupportedException;
import com.alipay.oceanbase.hbase.util.FeatureSupport;
import com.alipay.oceanbase.hbase.util.OHBaseFuncUtils;
import com.alipay.oceanbase.rpc.ObGlobal;
import com.alipay.oceanbase.rpc.ObTableClient;
import com.alipay.oceanbase.rpc.ObVersionInfo;
import com.alipay.oceanbase.rpc.table.ObTableServerCapacity;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Test;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.Assert.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class OHClusterVersionTest {
    private static ObTableClient client(long server, long proxy, boolean odp) {
        ObTableServerCapacity capacity = new ObTableServerCapacity();
        capacity.recordLogin(new ObVersionInfo(server, proxy), 1);
        ObTableClient target = mock(ObTableClient.class);
        when(target.getVersionInfo()).thenReturn(capacity.getVersionInfo());
        when(target.isOdpMode()).thenReturn(odp);
        when(target.getServerCapacity()).thenReturn(capacity);
        return target;
    }

    private static void checkCapabilities(ObTableClient target, boolean retry, boolean distributed) {
        assertEquals(retry, OHBaseFuncUtils.serverCanRetry(target));
        assertEquals(distributed, OHBaseFuncUtils.needTabletId(target));
        assertEquals(distributed, OHBaseFuncUtils.isHBasePutPefSupport(target, true));
    }

    @Test
    public void directAndProxyCapabilitiesAreIndependent() {
        long high = ObGlobal.OB_VERSION_4_4_1_0;
        long proxy = ObGlobal.OB_PROXY_VERSION_4_3_6_0;
        ObTableClient direct = client(high, 0, false);
        checkCapabilities(direct, true, true);
        checkCapabilities(client(high, 0, true), false, false);
        checkCapabilities(client(high, ObGlobal.calcVersion(4, 3, 5, 9), true), false, false);
        checkCapabilities(client(high, proxy, true), true, true);
        // Retry only requires a recent proxy. TabletId and optimized Put need server support too.
        checkCapabilities(client(ObGlobal.calcVersion(4, 2, 5, 5), proxy, true), true, false);
        assertFalse(OHBaseFuncUtils.isHBasePutPefSupport(direct, false));
        direct.getServerCapacity().setFlags(0);
        checkCapabilities(direct, true, false);
    }

    @Test
    public void unstubbedVersionDoesNotEnableFeatures() {
        ObTableClient target = mock(ObTableClient.class);
        when(target.isOdpMode()).thenReturn(true);
        checkCapabilities(target, false, false);
        assertFalse(FeatureSupport.isEmptyFamilySupported(null));
    }

    @Test
    public void lowVersionUsesTargetForEmptyFamilyAndRegionKeys() throws Exception {
        ObTableClient target = client(ObGlobal.OB_VERSION_4_2_1_0, 0, true);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (OHTable table = new OHTable(Bytes.toBytes("test"), target, executor)) {
            FeatureNotSupportedException get = assertThrows(FeatureNotSupportedException.class,
                () -> table.get(new Get(Bytes.toBytes("row"))));
            FeatureNotSupportedException scan = assertThrows(FeatureNotSupportedException.class,
                () -> table.getScanner(new Scan()));
            assertTrue(get.getMessage().contains("4.2.1.0"));
            assertTrue(scan.getMessage().contains("4.2.1.0"));
            assertTrue(assertThrows(IOException.class, table::getStartEndKeys)
                .getMessage().contains("not supported yet in odp mode"));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void emptyFamilySupportHasDistinctReleaseBoundaries() {
        assertTrue(FeatureSupport.isEmptyFamilySupported(version(4, 2, 3, 0)));
        assertFalse(FeatureSupport.isEmptyFamilySupported(version(4, 3, 0, 0)));
        assertFalse(FeatureSupport.isEmptyFamilySupported(version(4, 3, 4, 0)));
        assertTrue(FeatureSupport.isEmptyFamilySupported(version(4, 3, 4, 1)));
    }

    private static ObVersionInfo version(int major, int minor, int patch, int build) {
        return new ObVersionInfo(ObGlobal.calcVersion(major, minor, patch, build), 0);
    }

    @Test
    public void multiFamilyWritesUseTheTablesOwnVersion() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (OHTable oldTable = new OHTable(Bytes.toBytes("old"),
                 client(ObGlobal.calcVersion(4, 2, 5, 0), 0, false), executor);
             OHTable newTable = new OHTable(Bytes.toBytes("new"),
                 client(ObGlobal.calcVersion(4, 2, 5, 1), 0, false), executor)) {
            assertFalse(oldTable.supportsMultiFamilyWrite());
            assertTrue(newTable.supportsMultiFamilyWrite());
            assertFalse(OHTable.isMultiFamilyWriteSupport(null));
        } finally {
            executor.shutdownNow();
        }
    }
}
