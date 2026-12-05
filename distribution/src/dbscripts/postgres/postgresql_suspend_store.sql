-- Suspend and resume store, table of the suspend store datasource, PostgreSQL.
-- PostgreSQL compares text by bytes under the C collation, which the key columns use.
CREATE TABLE IF NOT EXISTS SUSPEND_CALLBACK_TABLE (
  ID              BIGSERIAL NOT NULL,
  GROUP_ID        VARCHAR(255) COLLATE "C" NOT NULL,
  STORE_NAME      VARCHAR(255) COLLATE "C" NOT NULL,
  CORRELATION_KEY VARCHAR(255) COLLATE "C" NOT NULL,
  CONTENT_TYPE    VARCHAR(255) NOT NULL,
  HEADERS         TEXT,
  PAYLOAD         TEXT,
  CREATED_AT      BIGINT NOT NULL,
  PRIMARY KEY (ID)
);
