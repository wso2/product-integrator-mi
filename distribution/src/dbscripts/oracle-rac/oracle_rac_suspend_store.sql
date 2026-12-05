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
