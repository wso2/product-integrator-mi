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

import org.apache.synapse.message.store.impl.suspend.SuspendServices;
import org.wso2.micro.core.DrainBeforeShutdownObserver;

/**
 * Lets the graceful shutdown drain the suspending stores of this node while the transport listeners
 * are still up. Each method hands over to the suspending store services.
 */
final class SuspendStoreDrainObserver implements DrainBeforeShutdownObserver {

    @Override
    public void startDrain() {
        SuspendServices.startDrain();
    }

    @Override
    public boolean isDrainComplete() {
        return SuspendServices.activeCount() == 0;
    }

    @Override
    public long drainBoundMillis() {
        return SuspendServices.drainTimeoutMillis();
    }

    @Override
    public void finalizeOutcomes() {
        SuspendServices.finalizeAll();
    }
}
