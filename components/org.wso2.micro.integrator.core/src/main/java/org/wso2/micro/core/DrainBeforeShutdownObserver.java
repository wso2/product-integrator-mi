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
package org.wso2.micro.core;

/**
 * This interface must be implemented by a component that holds flows which should end while the
 * transport listeners are still up. The graceful shutdown starts the drain on every observer, waits
 * until all of them are complete or the bound passes, and then asks each one to finalize what is left.
 */
public interface DrainBeforeShutdownObserver {

    /**
     * This method will be invoked once when the drain starts, before the transport listeners stop.
     */
    void startDrain();

    /**
     * The server waits for this to be true, up to the bound.
     *
     * @return true if the observer has nothing left to wait for.
     */
    boolean isDrainComplete();

    /**
     * The server waits for the largest bound of all observers.
     *
     * @return the longest time in milliseconds the server should wait for this observer.
     */
    long drainBoundMillis();

    /**
     * This method will be invoked once when the wait ends, complete or not.
     */
    void finalizeOutcomes();

}
