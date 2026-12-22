package com.alipay.oceanbase.hbase;

import com.alipay.oceanbase.hbase.exception.FeatureNotSupportedException;
import com.alipay.oceanbase.hbase.util.FeatureSupport;
import com.alipay.oceanbase.hbase.util.OHBaseFuncUtils;
import com.alipay.oceanbase.hbase.util.OHBufferedMutatorImpl;
import com.alipay.oceanbase.rpc.ObGlobal;
import com.alipay.oceanbase.rpc.ObTableClient;
import com.alipay.oceanbase.rpc.ObVersionInfo;
import com.alipay.oceanbase.rpc.mutation.BatchOperation;
import com.alipay.oceanbase.rpc.mutation.result.BatchOperationResult;
import com.alipay.oceanbase.rpc.mutation.result.MutationResult;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.OHOperationType;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObTableBatchOperation;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObTableSingleOpEntity;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.ObTableSingleOpResult;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.mutate.ObTableQueryAndMutateRequest;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObTableQuery;
import com.alipay.oceanbase.rpc.protocol.payload.impl.execute.query.ObTableQueryRequest;
import com.alipay.oceanbase.rpc.stream.ObTableClientQueryStreamResult;
import com.alipay.oceanbase.rpc.table.ObTableServerCapacity;
import org.apache.hadoop.hbase.client.BufferedMutatorParams;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Row;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Test;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.Assert.*;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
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

    @Test
    public void checkAndPutOptionsSurviveInterleavedTargets() throws Exception {
        ObTableClient low = client(ObGlobal.calcVersion(4, 2, 5, 5),
            ObGlobal.calcVersion(4, 3, 5, 0), true);
        low.getServerCapacity().setFlags(0);
        ObTableClient high = client(ObGlobal.OB_VERSION_4_4_1_0, ObGlobal.OB_PROXY_VERSION_4_3_6_0, true);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (OHTable a = new OHTable(Bytes.toBytes("test"), low, executor);
             OHTable b = new OHTable(Bytes.toBytes("test"), high, executor)) {
            ObTableQueryAndMutateRequest first = checkAndPut(a, low);
            ObTableQueryAndMutateRequest second = checkAndPut(b, high);
            assertOptions(first, 0);
            assertOptions(second, 0x18);
            assertOptions(checkAndPut(a, low), 0);
            assertOptions(second, 0x18);
        } finally {
            executor.shutdownNow();
        }
    }

    private static ObTableQueryAndMutateRequest checkAndPut(OHTable table, ObTableClient client)
                                                                                             throws Exception {
        Method builder = OHTable.class.getDeclaredMethod("buildObTableQueryAndMutateRequest",
            ObTableQuery.class, ObTableBatchOperation.class, String.class, OHOperationType.class);
        builder.setAccessible(true);
        ObTableQueryAndMutateRequest request = (ObTableQueryAndMutateRequest) builder.invoke(table,
            new ObTableQuery(), new ObTableBatchOperation(), "test$f", OHOperationType.CHECK_AND_PUT);
        request.setWireVersion(client.getVersionInfo());
        return request;
    }

    private static void assertOptions(ObTableQueryAndMutateRequest request, int expected) {
        byte[] bytes = request.encode();
        assertEquals(expected, bytes[bytes.length - 2]);
    }

    @Test
    public void existsAllUsesTargetBatchGetBoundary() throws Exception {
        long original = ObGlobal.OB_VERSION;
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ObTableClient low = client(ObGlobal.calcVersion(4, 3, 5, 0), 0, true);
        ObTableClient high = client(ObGlobal.calcVersion(4, 3, 5, 1), 0, true);
        List<Get> gets = Arrays.asList(new Get(Bytes.toBytes("a")).addFamily(Bytes.toBytes("f")),
            new Get(Bytes.toBytes("b")).addFamily(Bytes.toBytes("f")));
        try (OHTable a = new OHTable(Bytes.toBytes("test"), low, executor);
             OHTable b = new OHTable(Bytes.toBytes("test"), high, executor)) {
            ObGlobal.OB_VERSION = ObGlobal.OB_VERSION_4_4_1_0;
            ObTableClientQueryStreamResult stream = mock(ObTableClientQueryStreamResult.class);
            when(stream.next()).thenReturn(true, true, false);
            when(low.execute(any(ObTableQueryRequest.class))).thenReturn(stream);
            assertTrue(a.exists(gets.get(0)));
            assertArrayEquals(new boolean[] { true, false }, a.existsAll(gets));

            ObGlobal.OB_VERSION = low.getVersionInfo().getServerVersion();
            BatchOperation batch = mock(BatchOperation.class);
            when(high.batchOperation(anyString())).thenReturn(batch);
            ObTableSingleOpResult hit = new ObTableSingleOpResult();
            hit.setEntity(ObTableSingleOpEntity.getInstance(null, null,
                new String[] { "K", "Q", "T", "V" },
                new Object[] { Bytes.toBytes("a"), Bytes.toBytes("f\0q"), 1L, Bytes.toBytes("v") }));
            ObTableSingleOpResult miss = new ObTableSingleOpResult();
            miss.setEntity(new ObTableSingleOpEntity());
            when(batch.execute()).thenReturn(new BatchOperationResult(Arrays.<Object> asList(
                new MutationResult(hit), new MutationResult(miss))));
            assertArrayEquals(new boolean[] { true, false }, b.existsAll(gets));
        } finally {
            ObGlobal.OB_VERSION = original;
            executor.shutdownNow();
        }
    }

    @Test
    public void bufferedDeleteChecksTargetMultiFamilySupport() throws Exception {
        for (int patch : new int[] { 0, 1 }) {
            ObTableClient target = client(ObGlobal.calcVersion(4, 2, 5, patch), 0, true);
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try (OHTable table = new OHTable(Bytes.toBytes("test"), target, executor) {
                @Override
                public void innerBatchImpl(List<? extends Row> actions, Object[] results, OHOperationType type) {
                    // Closing the mutator flushes accepted deletes without a live server.
                }
            }; OHBufferedMutatorImpl mutator = new OHBufferedMutatorImpl(table.getConfiguration(),
                new BufferedMutatorParams(table.getName()).pool(executor).writeBufferSize(65536), table)) {
                Delete delete = new Delete(Bytes.toBytes("r")).addFamily(Bytes.toBytes("f"))
                    .addFamily(Bytes.toBytes("g"));
                if (patch == 0) {
                    assertThrows(FeatureNotSupportedException.class, () -> mutator.mutate(delete));
                    assertTrue(mutator.isBufferEmpty());
                } else {
                    mutator.mutate(delete);
                    assertFalse(mutator.isBufferEmpty());
                }
            } finally {
                executor.shutdownNow();
            }
        }
    }
}
