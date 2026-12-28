package com.alipay.oceanbase.hbase;

import com.alipay.oceanbase.rpc.ObTableClient;
import com.alipay.oceanbase.rpc.table.ObTableClientType;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Test;

import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/** Explicit opt-in. Use dedicated test tables on opposite sides of the 4.3.5.2 gate. */
public class OHClusterVersionIT {
    private static String env(String prefix, String key) {
        String value = System.getenv(prefix + key);
        if (value == null) {
            throw new IllegalArgumentException("Missing " + prefix + key);
        }
        return value;
    }

    private static class Target implements AutoCloseable {
        final ObTableClient client = new ObTableClient();
        final String prefix;

        Target(boolean high, boolean odp) {
            prefix = high ? "OBKV_HIGH_" : "OBKV_LOW_";
            client.setRunningMode(ObTableClient.RunningMode.HBASE);
            client.setFullUserName(env(prefix, "USER"));
            client.setPassword(env(prefix, "PASSWORD"));
            client.setOdpMode(odp);
            if (odp) {
                client.setOdpAddr(env(prefix, "ODP_HOST"));
                client.setOdpPort(Integer.parseInt(env(prefix, "ODP_PORT")));
                client.setDatabase(env(prefix, "DATABASE"));
            } else {
                client.setParamURL(env(prefix, "PARAM_URL"));
                client.setSysUserName(env(prefix, "SYS_USER"));
                client.setSysPassword(env(prefix, "SYS_PASSWORD"));
            }
        }

        void verify(ExecutorService executor, boolean high) throws Exception {
            assertEquals(high, client.getVersionInfo().isDistributedExecSupport());
            assertEquals(high ? ObTableClientType.JAVA_HBASE_CLIENT : ObTableClientType.JAVA_TABLE_CLIENT,
                client.getTableRoute().getFirstObTable().getClientType());
            byte[] row = Bytes.toBytes("cluster-version-" + UUID.randomUUID());
            byte[] family = Bytes.toBytes(env(prefix, "FAMILY"));
            byte[] qualifier = Bytes.toBytes("q");
            byte[] value = Bytes.toBytes(prefix);
            try (OHTable table = new OHTable(Bytes.toBytes(env(prefix, "TABLE")), client, executor)) {
                try {
                    table.put(new Put(row).addColumn(family, qualifier, value));
                    assertArrayEquals(value, table.get(new Get(row).addColumn(family, qualifier))
                        .getValue(family, qualifier));
                    table.setAutoFlush(false);
                    value = Bytes.toBytes(prefix + "-buffered");
                    table.put(new Put(row).addColumn(family, qualifier, value));
                    assertFalse(table.isWriteBufferEmpty());
                    table.flushCommits();
                    assertTrue(table.isWriteBufferEmpty());
                    assertArrayEquals(value, table.get(new Get(row).addColumn(family, qualifier))
                        .getValue(family, qualifier));
                    Get missing = new Get(Bytes.add(row, Bytes.toBytes("-missing"))).addColumn(family, qualifier);
                    assertArrayEquals(new boolean[] { true, false }, table.existsAll(Arrays.asList(
                        new Get(row).addColumn(family, qualifier), missing)));
                } finally {
                    table.delete(new Delete(row).addColumns(family, qualifier));
                }
            }
        }

        @Override
        public void close() throws Exception {
            client.close();
        }
    }

    @Test
    public void bothOrdersAndModes() throws Exception {
        assumeTrue("1".equals(System.getenv("OBKV_CLUSTER_VERSION_IT")));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            for (boolean highFirst : new boolean[] { true, false }) {
                for (boolean firstOdp : new boolean[] { true, false }) {
                    for (boolean secondOdp : new boolean[] { true, false }) {
                        try (Target first = new Target(highFirst, firstOdp);
                             Target second = new Target(!highFirst, secondOdp)) {
                            first.client.init();
                            second.client.init();
                            first.verify(executor, highFirst);
                            second.verify(executor, !highFirst);
                        }
                    }
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }
}
