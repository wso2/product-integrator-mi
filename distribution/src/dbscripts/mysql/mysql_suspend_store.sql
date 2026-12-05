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
