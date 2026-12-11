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

import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;

/**
 * Every statement of the suspending store, for the five supported databases. The dialect is chosen
 * once, from the product name of the database. Only the select of the open entries differs between
 * the dialects, because it carries a row limit.
 */
final class SuspendQueries {

    enum Dialect {
        MYSQL,
        POSTGRESQL,
        MICROSOFTSQLSERVER,
        ORACLE,
        DB2
    }

    enum Query {
        CALLBACK_INSERT,
        CALLBACK_DELETE,
        CALLBACK_SELECT_OPEN,
        CALLBACK_SELECT_CONTENT,
        CALLBACK_SELECT_HIGHEST,
        PROBE
    }

    private final Map<Query, String> statements = new EnumMap<>(Query.class);

    SuspendQueries(String databaseProductName) {
        Dialect dialect;
        if ("MySQL".equals(databaseProductName)) {
            dialect = Dialect.MYSQL;
        } else if ("PostgreSQL".equals(databaseProductName)) {
            dialect = Dialect.POSTGRESQL;
        } else if ("Oracle".equals(databaseProductName)) {
            dialect = Dialect.ORACLE;
        } else if (databaseProductName.toLowerCase(Locale.ENGLISH).contains("db2")) {
            dialect = Dialect.DB2;
        } else {
            dialect = Dialect.MICROSOFTSQLSERVER;
        }

        statements.put(Query.CALLBACK_INSERT, "INSERT INTO SUSPEND_CALLBACK_TABLE (GROUP_ID, STORE_NAME, "
                + "CORRELATION_KEY, CONTENT_TYPE, HEADERS, PAYLOAD, CREATED_AT) VALUES (?,?,?,?,?,?,?)");
        statements.put(Query.CALLBACK_DELETE, "DELETE FROM SUSPEND_CALLBACK_TABLE WHERE ID=?");
        statements.put(Query.CALLBACK_SELECT_CONTENT, "SELECT ID, STORE_NAME, CORRELATION_KEY, CONTENT_TYPE, "
                + "HEADERS, PAYLOAD, CREATED_AT FROM SUSPEND_CALLBACK_TABLE WHERE ID IN ");
        statements.put(Query.CALLBACK_SELECT_HIGHEST, "SELECT MAX(ID) FROM SUSPEND_CALLBACK_TABLE");
        statements.put(Query.PROBE, "SELECT COUNT(*) FROM SUSPEND_CALLBACK_TABLE WHERE 1=0");

        switch (dialect) {
            case MYSQL:
            case POSTGRESQL:
                statements.put(Query.CALLBACK_SELECT_OPEN, "SELECT ID, STORE_NAME, CORRELATION_KEY FROM "
                        + "SUSPEND_CALLBACK_TABLE WHERE ID>? AND GROUP_ID=? ORDER BY ID LIMIT 500");
                break;
            case MICROSOFTSQLSERVER:
                statements.put(Query.CALLBACK_SELECT_OPEN, "SELECT TOP 500 ID, STORE_NAME, CORRELATION_KEY FROM "
                        + "SUSPEND_CALLBACK_TABLE WHERE ID>? AND GROUP_ID=? ORDER BY ID");
                break;
            default:
                statements.put(Query.CALLBACK_SELECT_OPEN, "SELECT ID, STORE_NAME, CORRELATION_KEY FROM "
                        + "SUSPEND_CALLBACK_TABLE WHERE ID>? AND GROUP_ID=? ORDER BY ID FETCH FIRST 500 ROWS ONLY");
                break;
        }
    }

    String get(Query query) {
        return statements.get(query);
    }

    /**
     * The select of the content, with one marker for each id of the call.
     */
    String contentOf(int ids) {
        StringBuilder text = new StringBuilder(statements.get(Query.CALLBACK_SELECT_CONTENT)).append('(');
        for (int i = 0; i < ids; i++) {
            text.append(i == 0 ? "?" : ",?");
        }
        return text.append(')').toString();
    }
}
