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
import org.apache.synapse.message.store.impl.suspend.CallbackTable;
import org.apache.synapse.message.store.impl.suspend.OpenEntry;
import org.apache.synapse.message.store.impl.suspend.SuspendConstants;
import org.apache.synapse.message.store.impl.suspend.SuspendRegistryException;
import org.apache.synapse.message.store.impl.suspend.TriggerRecord;
import org.json.JSONObject;
import org.wso2.micro.integrator.initializer.suspend.SuspendQueries.Query;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.function.Supplier;
import javax.sql.DataSource;

/**
 * The callback table of the suspending store on the feature datasource. A transaction of the writer
 * runs on one connection with auto commit off. Each read of the poll runs on a connection of its own
 * with auto commit on. Every statement has a query timeout and every connection has a network
 * timeout, so a read on a dead socket cannot hold the writer or the poll for good.
 */
final class RDBMSCallbackTable implements CallbackTable {

    private static final Log log = LogFactory.getLog(RDBMSCallbackTable.class);

    private static final String TOMCAT_POOL = "org.apache.tomcat.jdbc.pool.DataSource";
    private static final String TOMCAT_POOLED_CONNECTION = "org.apache.tomcat.jdbc.pool.PooledConnection";
    private static final String HEADERS_COLUMN = "HEADERS";
    private static final String PAYLOAD_COLUMN = "PAYLOAD";
    private static final int NO_NETWORK_TIMEOUT_SET = -1;
    private static final String SQL_ERROR_TEXT = "%s, SQL state %s, vendor code %d";
    // A driver runs the change of the network timeout and the abort on the executor it is given.
    // This one runs them on the calling thread, so they are done when the call returns.
    private static final Executor CALLING_THREAD = Runnable::run;

    private interface Work<T> {

        T run(Connection connection) throws SQLException;
    }

    private interface Binder {

        void bind(PreparedStatement statement) throws SQLException;
    }

    private interface Reader<T> {

        T read(ResultSet resultSet) throws SQLException;
    }

    private interface Cleanup {

        void run() throws Exception;
    }

    private final DataSource dataSource;
    private final String groupId;
    private volatile SuspendQueries queries;

    RDBMSCallbackTable(DataSource dataSource, String groupId) {
        this.dataSource = dataSource;
        this.groupId = groupId;
    }

    void probe() throws SuspendRegistryException {
        select(() -> queries.get(Query.PROBE), statement -> { }, ResultSet::next);
    }

    @Override
    public Transaction begin() throws SuspendRegistryException {
        try {
            Connection connection = dataSource.getConnection();
            boolean begun = false;
            try {
                int networkTimeout = setNetworkTimeout(connection);
                findDialect(connection);
                boolean autoCommit = connection.getAutoCommit();
                connection.setAutoCommit(false);
                Transaction transaction = new OpenTransaction(connection, autoCommit, networkTimeout);
                begun = true;
                return transaction;
            } finally {
                if (!begun) {
                    throwAway(connection);
                }
            }
        } catch (SQLException | RuntimeException e) {
            throw failed(e);
        }
    }

    @Override
    public long highestId() throws SuspendRegistryException {
        return select(() -> queries.get(Query.CALLBACK_SELECT_HIGHEST), statement -> { },
                resultSet -> resultSet.next() ? resultSet.getLong(1) : 0L);
    }

    @Override
    public List<OpenEntry> readOpen(long afterId) throws SuspendRegistryException {
        return select(() -> queries.get(Query.CALLBACK_SELECT_OPEN), statement -> {
            statement.setLong(1, afterId);
            statement.setString(2, groupId);
        }, resultSet -> {
            List<OpenEntry> entries = new ArrayList<>();
            while (resultSet.next()) {
                entries.add(new OpenEntry(resultSet.getLong(1), resultSet.getString(2), resultSet.getString(3)));
            }
            return entries;
        });
    }

    @Override
    public List<TriggerRecord> readContent(List<Long> ids) throws SuspendRegistryException {
        return select(() -> queries.contentOf(ids.size()), statement -> {
            for (int i = 0; i < ids.size(); i++) {
                statement.setLong(i + 1, ids.get(i));
            }
        }, this::records);
    }

    private List<TriggerRecord> records(ResultSet resultSet) throws SQLException {
        List<TriggerRecord> records = new ArrayList<>();
        while (resultSet.next()) {
            JSONObject stored = new JSONObject(resultSet.getString(5));
            Map<String, String> headers = new HashMap<>();
            Iterator<String> names = stored.keys();
            while (names.hasNext()) {
                String name = names.next();
                headers.put(name, stored.getString(name));
            }
            records.add(new TriggerRecord(resultSet.getLong(1), groupId, resultSet.getString(2),
                    resultSet.getString(3), resultSet.getString(4), headers, resultSet.getString(6),
                    resultSet.getLong(7)));
        }
        return records;
    }

    private <T> T select(Supplier<String> text, Binder binder, Reader<T> reader) {
        return read(connection -> {
            PreparedStatement statement = connection.prepareStatement(text.get());
            try {
                statement.setQueryTimeout(SuspendConstants.STATEMENT_TIMEOUT_SECONDS);
                binder.bind(statement);
                ResultSet resultSet = statement.executeQuery();
                try {
                    return reader.read(resultSet);
                } finally {
                    quietly(resultSet::close);
                }
            } finally {
                quietly(statement::close);
            }
        });
    }

    private <T> T read(Work<T> work) {
        try {
            Connection connection = dataSource.getConnection();
            int networkTimeout = NO_NETWORK_TIMEOUT_SET;
            boolean restoreAutoCommit = false;
            boolean workDone = false;
            try {
                networkTimeout = setNetworkTimeout(connection);
                findDialect(connection);
                if (!connection.getAutoCommit()) {
                    connection.setAutoCommit(true);
                    restoreAutoCommit = true;
                }
                T result = work.run(connection);
                workDone = true;
                return result;
            } finally {
                if (!workDone) {
                    // The connection can be dead. Given back, the pool would hand it out again.
                    throwAway(connection);
                } else {
                    boolean reset = true;
                    if (restoreAutoCommit) {
                        try {
                            connection.setAutoCommit(false);
                        } catch (SQLException | RuntimeException e) {
                            log.warn(String.format(SuspendConstants.LOG_DATABASE_CLEANUP_FAILED, safeText(e)));
                            reset = false;
                        }
                    }
                    if (reset) {
                        giveBack(connection, networkTimeout);
                    } else {
                        throwAway(connection);
                    }
                }
            }
        } catch (SQLException | RuntimeException e) {
            throw failed(e);
        }
    }

    private void findDialect(Connection connection) throws SQLException {
        if (queries == null) {
            queries = new SuspendQueries(connection.getMetaData().getDatabaseProductName());
        }
    }

    /**
     * Sets the network timeout of the feature on a connection and returns the value it had. A driver
     * that does not support the call is left as it is.
     */
    private int setNetworkTimeout(Connection connection) throws SQLException {
        try {
            int networkTimeout = connection.getNetworkTimeout();
            connection.setNetworkTimeout(CALLING_THREAD, SuspendConstants.NETWORK_TIMEOUT_MILLIS);
            return networkTimeout;
        } catch (SQLFeatureNotSupportedException | AbstractMethodError e) {
            if (log.isDebugEnabled()) {
                log.debug("Suspend store sets no network timeout, the driver does not support it, "
                        + safeText(e));
            }
            return NO_NETWORK_TIMEOUT_SET;
        }
    }

    /**
     * Gives the connection back to the pool with the network timeout it had. A connection whose network
     * timeout cannot be set back is thrown away, so the pool does not hand it out with the timeout of the
     * feature.
     */
    private void giveBack(Connection connection, int networkTimeout) {
        if (networkTimeout != NO_NETWORK_TIMEOUT_SET) {
            try {
                connection.setNetworkTimeout(CALLING_THREAD, networkTimeout);
            } catch (SQLException | RuntimeException e) {
                log.warn(String.format(SuspendConstants.LOG_DATABASE_CLEANUP_FAILED, safeText(e)));
                throwAway(connection);
                return;
            }
        }
        quietly(connection::close);
    }

    /**
     * The pool must not give this connection out again. The abort comes first, because the handle of
     * the pool refuses every call once its pooled connection is marked as discarded. The mark comes
     * before the close, because an abort alone leaves the closed connection in its slot of the pool.
     */
    private void throwAway(Connection connection) {
        try {
            connection.abort(CALLING_THREAD);
        } catch (Exception | AbstractMethodError e) {
            log.warn(String.format(SuspendConstants.LOG_DATABASE_CLEANUP_FAILED, safeText(e)));
        }
        if (TOMCAT_POOL.equals(dataSource.getClass().getName())) {
            quietly(() -> {
                Class<?> pooled = dataSource.getClass().getClassLoader().loadClass(TOMCAT_POOLED_CONNECTION);
                pooled.getMethod("setDiscarded", boolean.class).invoke(connection.unwrap(pooled), true);
            });
        }
        quietly(connection::close);
    }

    private void quietly(Cleanup cleanup) {
        try {
            cleanup.run();
        } catch (Exception e) {
            log.warn(String.format(SuspendConstants.LOG_DATABASE_CLEANUP_FAILED, safeText(e)));
        }
    }

    private void checkStoredSize(String value, String column) {
        long bytes = value.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > SuspendConstants.MAX_STORED_COLUMN_BYTES) {
            throw new SuspendRegistryException(String.format(SuspendConstants.MSG_STORED_VALUE_TOO_LARGE, bytes,
                    column, SuspendConstants.MAX_STORED_COLUMN_BYTES));
        }
    }

    /**
     * The error of the driver does not leave this class, neither its text nor the error itself. A driver
     * can write the statement of a failed batch entry with its bound values, the headers and the payload
     * of a callback, into that text. The cause carries the safe text and the stack of the error.
     */
    private static SuspendRegistryException failed(Exception e) {
        String text = safeText(e);
        Exception cause;
        if (e instanceof SQLException) {
            SQLException error = (SQLException) e;
            cause = new SQLException(text, error.getSQLState(), error.getErrorCode());
        } else {
            cause = new RuntimeException(text);
        }
        cause.setStackTrace(e.getStackTrace());
        return new SuspendRegistryException(String.format(SuspendConstants.MSG_DATABASE_OPERATION_FAILED, text),
                cause);
    }

    /**
     * The text of a database error that may go into a log line or a message: the class name of the
     * error, and for an SQLException its SQL state and its vendor code. Never the text of the driver.
     */
    private static String safeText(Throwable e) {
        if (e instanceof SQLException) {
            SQLException error = (SQLException) e;
            return String.format(SQL_ERROR_TEXT, e.getClass().getSimpleName(), error.getSQLState(),
                    error.getErrorCode());
        }
        return e.getClass().getSimpleName();
    }

    private final class OpenTransaction implements Transaction {

        private final Connection connection;
        private final boolean autoCommit;
        private final int networkTimeout;
        private PreparedStatement deletes;
        private boolean committed;
        private boolean resultUnknown;

        private OpenTransaction(Connection connection, boolean autoCommit, int networkTimeout) {
            this.connection = connection;
            this.autoCommit = autoCommit;
            this.networkTimeout = networkTimeout;
        }

        @Override
        public void insertAll(List<TriggerRecord> records) throws SuspendRegistryException {
            try {
                PreparedStatement statement = connection.prepareStatement(queries.get(Query.CALLBACK_INSERT));
                try {
                    statement.setQueryTimeout(SuspendConstants.STATEMENT_TIMEOUT_SECONDS);
                    for (TriggerRecord record : records) {
                        String headers = new JSONObject(record.headers()).toString();
                        checkStoredSize(headers, HEADERS_COLUMN);
                        checkStoredSize(record.payload(), PAYLOAD_COLUMN);
                        statement.setString(1, groupId);
                        statement.setString(2, record.storeName());
                        statement.setString(3, record.correlationKey());
                        statement.setString(4, record.contentType());
                        statement.setString(5, headers);
                        statement.setString(6, record.payload());
                        statement.setLong(7, record.createdAtMillis());
                        statement.addBatch();
                    }
                    statement.executeBatch();
                } finally {
                    quietly(statement::close);
                }
            } catch (SuspendRegistryException e) {
                // The size check, its message holds no text of the driver.
                throw e;
            } catch (SQLException | RuntimeException e) {
                throw failed(e);
            }
        }

        @Override
        public int delete(long id) throws SuspendRegistryException {
            try {
                PreparedStatement statement = deleteStatement();
                statement.setLong(1, id);
                return statement.executeUpdate();
            } catch (SQLException | RuntimeException e) {
                throw failed(e);
            }
        }

        @Override
        public int[] deleteAll(List<Long> ids) throws SuspendRegistryException {
            try {
                PreparedStatement statement = deleteStatement();
                for (long id : ids) {
                    statement.setLong(1, id);
                    statement.addBatch();
                }
                return statement.executeBatch();
            } catch (SQLException | RuntimeException e) {
                throw failed(e);
            }
        }

        private PreparedStatement deleteStatement() throws SQLException {
            if (deletes == null) {
                deletes = connection.prepareStatement(queries.get(Query.CALLBACK_DELETE));
            }
            deletes.setQueryTimeout(SuspendConstants.STATEMENT_TIMEOUT_SECONDS);
            return deletes;
        }

        @Override
        public void commit() throws SuspendRegistryException {
            try {
                connection.commit();
                committed = true;
            } catch (SQLException | RuntimeException e) {
                resultUnknown = true;
                throw failed(e);
            }
        }

        @Override
        public boolean end() {
            if (!committed && !resultUnknown) {
                try {
                    connection.rollback();
                } catch (SQLException | RuntimeException e) {
                    resultUnknown = true;
                    if (log.isDebugEnabled()) {
                        log.debug("Suspend store could not roll back a transaction, " + safeText(e));
                    }
                }
            }
            if (resultUnknown) {
                // Auto commit is not touched here. Setting it on would commit what is still open.
                throwAway(connection);
                return false;
            }
            if (deletes != null) {
                quietly(deletes::close);
            }
            try {
                connection.setAutoCommit(autoCommit);
            } catch (SQLException | RuntimeException e) {
                // The result of the transaction is known. Only the connection is in a state the pool
                // must not hand out again.
                log.warn(String.format(SuspendConstants.LOG_DATABASE_CLEANUP_FAILED, safeText(e)));
                throwAway(connection);
                return true;
            }
            giveBack(connection, networkTimeout);
            return true;
        }
    }
}
