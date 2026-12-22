package com.alipay.oceanbase.hbase.util;

import com.alipay.oceanbase.rpc.ObGlobal;
import com.alipay.oceanbase.rpc.ObVersionInfo;

public class FeatureSupport {
    // check empty family get/scan supported
    @Deprecated
    public static boolean isEmptyFamilySupported() {
        return isEmptyFamilySupported(ObGlobal.legacyVersion());
    }

    public static boolean isEmptyFamilySupported(ObVersionInfo version) {
        return ObVersionInfo.orUnknown(version).isEmptyFamilySupported();
    }
}
