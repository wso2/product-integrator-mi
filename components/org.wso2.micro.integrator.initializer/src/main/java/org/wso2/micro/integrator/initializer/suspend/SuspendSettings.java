/*
 * Copyright (c) 2026, Choreo Labs LLC. (https://choreolabs.com).
 *
 * Choreo Labs licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.wso2.micro.integrator.initializer.suspend;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.synapse.message.store.impl.suspend.SuspendConstants;

import java.util.Map;

/**
 * What the database side of the suspending store needs from the suspend_store section of
 * deployment.toml: the group id. A number that does not parse or is outside its range logs a warning
 * and the default is used.
 */
public final class SuspendSettings {

    private static final Log log = LogFactory.getLog(SuspendSettings.class);

    static final String SECTION = "suspend_store";
    static final String KEY_DATASOURCE = "datasource";
    static final String KEY_GROUP_ID = "group_id";
    static final String KEY_POLL_INTERVAL = "poll_interval";
    static final String KEY_WRITE_WAIT = "write_wait";
    static final String KEY_MAX_TRIGGER_PAYLOAD = "max_trigger_payload";
    static final String KEY_DRAIN_TIMEOUT = "drain_timeout";
    static final String DEFAULT_GROUP_ID = "default";

    private final String groupId;

    SuspendSettings(String groupId) {
        this.groupId = groupId;
    }

    public static SuspendSettings read(Map<String, Object> configs) {
        String groupId = text(configs, KEY_GROUP_ID);
        if (groupId == null) {
            groupId = DEFAULT_GROUP_ID;
        }
        return new SuspendSettings(groupId);
    }

    static long number(Map<String, Object> configs, String key, long defaultValue, long min, long max) {
        Object raw = configs.get(SECTION + "." + key);
        if (raw == null) {
            return defaultValue;
        }
        long value;
        try {
            value = Long.parseLong(raw.toString());
        } catch (NumberFormatException e) {
            log.warn(String.format(SuspendConstants.LOG_SETTING_NOT_NUMERIC, key, defaultValue));
            return defaultValue;
        }
        if (value < min || value > max) {
            log.warn(String.format(SuspendConstants.LOG_SETTING_OUT_OF_RANGE, key, value, min, max, defaultValue));
            return defaultValue;
        }
        return value;
    }

    static String text(Map<String, Object> configs, String key) {
        Object raw = configs.get(SECTION + "." + key);
        if (raw == null || raw.toString().isEmpty()) {
            return null;
        }
        return raw.toString();
    }

    String groupId() {
        return groupId;
    }
}
