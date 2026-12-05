-- Suspend and resume store, table of the suspend store datasource, DB2.
-- DB2 compares VARCHAR by bytes by default. Identity pattern copied from db2_task_monitoring.sql.
CREATE TABLE SUSPEND_CALLBACK_TABLE (
  ID              BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY (START WITH 1, INCREMENT BY 1),
  GROUP_ID        VARCHAR(255) NOT NULL,
  STORE_NAME      VARCHAR(255) NOT NULL,
  CORRELATION_KEY VARCHAR(255) NOT NULL,
  CONTENT_TYPE    VARCHAR(255) NOT NULL,
  HEADERS         CLOB(16M),
  PAYLOAD         CLOB(16M),
  CREATED_AT      BIGINT NOT NULL,
  PRIMARY KEY (ID)
);
