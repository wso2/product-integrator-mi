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
-- Suspend and resume store, table of the suspend store datasource, MySQL.
-- Key columns are byte compared so the database agrees with the Java string compare.
CREATE TABLE IF NOT EXISTS SUSPEND_CALLBACK_TABLE (
  ID              BIGINT NOT NULL AUTO_INCREMENT,
  GROUP_ID        VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  STORE_NAME      VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  CORRELATION_KEY VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  CONTENT_TYPE    VARCHAR(255) CHARACTER SET utf8mb4 NOT NULL,
  HEADERS         MEDIUMTEXT CHARACTER SET utf8mb4,
  PAYLOAD         MEDIUMTEXT CHARACTER SET utf8mb4,
  CREATED_AT      BIGINT NOT NULL,
  PRIMARY KEY (ID)
) ENGINE=InnoDB;
