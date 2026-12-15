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
import org.apache.synapse.message.store.impl.suspend.SuspendServices;
import org.osgi.framework.BundleContext;
import org.osgi.framework.ServiceRegistration;
import org.wso2.config.mapper.ConfigParser;
import org.wso2.micro.core.DrainBeforeShutdownObserver;
import org.wso2.micro.integrator.ndatasource.common.DataSourceException;
import org.wso2.micro.integrator.ndatasource.core.CarbonDataSource;
import org.wso2.micro.integrator.ndatasource.core.DataSourceService;

import java.util.Map;
import javax.sql.DataSource;

/**
 * Starts and stops what the suspending store needs from the product. The local part runs on every
 * node: it reads the server keys and registers the drain observer. The database part runs only on a
 * node whose suspend_store section names a datasource. Without that key no thread is created, no
 * statement runs and no line is logged.
 */
public final class SuspendStoreSetup {

    private static final Log log = LogFactory.getLog(SuspendStoreSetup.class);

    static final String LOG_DATASOURCE_UNAVAILABLE =
            "Suspend store datasource [%s] is not defined as an RDBMS datasource on this node, the feature stays off";

    private static ServiceRegistration<?> registration;
    private static SuspendBootstrap bootstrap;

    private SuspendStoreSetup() {
    }

    public static void startLocal(BundleContext bundleContext) {
        Map<String, Object> configs = ConfigParser.getParsedConfigs();
        long poll = SuspendSettings.number(configs, SuspendSettings.KEY_POLL_INTERVAL,
                SuspendConstants.DEFAULT_POLL_INTERVAL_MILLIS, SuspendConstants.MIN_POLL_INTERVAL_MILLIS,
                SuspendConstants.MAX_POLL_INTERVAL_MILLIS);
        long writeWait = SuspendSettings.number(configs, SuspendSettings.KEY_WRITE_WAIT,
                SuspendConstants.DEFAULT_WRITE_WAIT_MILLIS, SuspendConstants.MIN_WRITE_WAIT_MILLIS,
                SuspendConstants.MAX_WRITE_WAIT_MILLIS);
        long maxBytes = SuspendSettings.number(configs, SuspendSettings.KEY_MAX_TRIGGER_PAYLOAD,
                SuspendConstants.DEFAULT_MAX_TRIGGER_BYTES, SuspendConstants.MIN_MAX_TRIGGER_BYTES,
                SuspendConstants.MAX_MAX_TRIGGER_BYTES);
        long drain = SuspendSettings.number(configs, SuspendSettings.KEY_DRAIN_TIMEOUT,
                SuspendConstants.DEFAULT_DRAIN_TIMEOUT_MILLIS, SuspendConstants.MIN_DRAIN_TIMEOUT_MILLIS,
                SuspendConstants.MAX_DRAIN_TIMEOUT_MILLIS);
        SuspendServices.configure(poll, writeWait, maxBytes, drain);
        registration = bundleContext.registerService(DrainBeforeShutdownObserver.class.getName(),
                new SuspendStoreDrainObserver(), null);
    }

    public static void startDatabase(DataSourceService dataSourceService) throws DataSourceException {
        Map<String, Object> configs = ConfigParser.getParsedConfigs();
        String id = SuspendSettings.text(configs, SuspendSettings.KEY_DATASOURCE);
        if (id == null) {
            return;
        }
        Object object = null;
        CarbonDataSource carbon = dataSourceService.getDataSource(id);
        if (carbon != null) {
            object = carbon.getDSObject();
        }
        if (!(object instanceof DataSource)) {
            String line = String.format(LOG_DATASOURCE_UNAVAILABLE, id);
            log.error(line);
            SuspendServices.setUnavailableCause(line);
            return;
        }
        bootstrap = new SuspendBootstrap((DataSource) object, SuspendSettings.read(configs));
        bootstrap.start();
    }

    public static void stop() {
        if (registration != null) {
            registration.unregister();
            registration = null;
        }
        if (bootstrap != null) {
            bootstrap.stop();
            bootstrap = null;
        }
        SuspendServices.withdraw();
    }
}
