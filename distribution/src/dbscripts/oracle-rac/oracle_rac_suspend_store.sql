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
-- Suspend and resume store, table of the suspend store datasource, Oracle.
-- Oracle compares VARCHAR2 by bytes by default. Identity column as Oracle 12c and later allow.
CREATE TABLE SUSPEND_CALLBACK_TABLE (
  ID              NUMBER(19) GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1) NOT NULL,
  GROUP_ID        VARCHAR2(255) NOT NULL,
  STORE_NAME      VARCHAR2(255) NOT NULL,
  CORRELATION_KEY VARCHAR2(255) NOT NULL,
  CONTENT_TYPE    VARCHAR2(255) NOT NULL,
  HEADERS         CLOB,
  PAYLOAD         CLOB,
  CREATED_AT      NUMBER(19) NOT NULL,
  PRIMARY KEY (ID)
);
