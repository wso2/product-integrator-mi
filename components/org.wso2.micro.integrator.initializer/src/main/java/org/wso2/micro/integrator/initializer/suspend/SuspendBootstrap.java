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
import org.apache.synapse.message.store.impl.suspend.CallbackPoll;
import org.apache.synapse.message.store.impl.suspend.CallbackWriter;
import org.apache.synapse.message.store.impl.suspend.SuspendConstants;
import org.apache.synapse.message.store.impl.suspend.SuspendRegistryException;
import org.apache.synapse.message.store.impl.suspend.SuspendServices;
import org.apache.synapse.message.store.impl.suspend.SuspendServices.Services;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

/**
 * Brings the database services of the suspending store up on this node. It tries at a fixed delay
 * until the callback table answers. Then it starts the writer, publishes the services and runs the
 * poll on the same thread. A node whose group id cannot work gives up once and the feature stays off.
 */
public final class SuspendBootstrap {

    private static final Log log = LogFactory.getLog(SuspendBootstrap.class);

    private static final String GROUP_ID = "group id";

    private final DataSource dataSource;
    private final SuspendSettings settings;
    ScheduledExecutorService ticker;
    // Stop and the work of an attempt after its probe use the same lock. An attempt that returns from
    // the probe after stop starts nothing and publishes nothing. A stop that comes later waits until
    // the attempt has ended.
    private final Object lifecycleLock = new Object();
    private volatile boolean stopped;
    private volatile boolean done;
    private volatile ScheduledFuture<?> schedule;
    private boolean prepared;
    private String groupId;
    private RDBMSCallbackTable table;
    private volatile CallbackWriter writer;

    public SuspendBootstrap(DataSource dataSource, SuspendSettings settings) {
        this.dataSource = dataSource;
        this.settings = settings;
        this.ticker = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "suspend-store-poll");
            thread.setDaemon(true);
            return thread;
        });
    }

    public void start() {
        schedule = ticker.scheduleWithFixedDelay(this::attempt, 0, SuspendConstants.PROBE_RETRY_MILLIS,
                TimeUnit.MILLISECONDS);
        if (done) {
            schedule.cancel(false);
        }
    }

    void attempt() {
        try {
            if (done) {
                return;
            }
            if (!prepared) {
                groupId = settings.groupId();
                if (!SuspendConstants.IDENTIFIER_PATTERN.matcher(groupId).matches()) {
                    giveUp(identityLine(GROUP_ID, groupId));
                    return;
                }
                table = new RDBMSCallbackTable(dataSource, groupId);
                prepared = true;
            }
            try {
                table.probe();
            } catch (SuspendRegistryException e) {
                String line = String.format(SuspendConstants.LOG_TABLES_UNAVAILABLE, e.getMessage(),
                        SuspendConstants.PROBE_RETRY_MILLIS);
                SuspendServices.setUnavailableCause(line);
                log.error(line);
                return;
            }
            synchronized (lifecycleLock) {
                if (stopped) {
                    return;
                }
                CallbackWriter started = new CallbackWriter(table);
                started.start();
                writer = started;
                CallbackPoll poll = new CallbackPoll(table, started);
                SuspendServices.publish(new Services(table, started, groupId));
                ticker.scheduleWithFixedDelay(poll::tick, SuspendServices.pollIntervalMillis(),
                        SuspendServices.pollIntervalMillis(), TimeUnit.MILLISECONDS);
                log.info(String.format(SuspendConstants.LOG_SERVICES_REGISTERED, groupId,
                        SuspendServices.pollIntervalMillis(), SuspendServices.writeWaitMillis()));
                finish();
            }
        } catch (Exception e) {
            log.error(String.format(SuspendConstants.LOG_SETUP_FAILED, e.getMessage()), e);
        }
    }

    private static String identityLine(String which, String value) {
        return String.format(SuspendConstants.LOG_INVALID_IDENTITY, which, value);
    }

    private void giveUp(String line) {
        log.error(line);
        SuspendServices.setUnavailableCause(line);
        finish();
    }

    private void finish() {
        done = true;
        ScheduledFuture<?> bootstrapTask = schedule;
        if (bootstrapTask != null) {
            bootstrapTask.cancel(false);
        }
    }

    public void stop() {
        synchronized (lifecycleLock) {
            stopped = true;
        }
        finish();
        ticker.shutdownNow();
        CallbackWriter started = writer;
        if (started != null) {
            started.stop();
        }
    }
}
