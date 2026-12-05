-- Suspend and resume store, table of the suspend store datasource, SQL Server.
-- Case sensitive, accent sensitive collation on the key columns.
IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[dbo].[SUSPEND_CALLBACK_TABLE]') AND type in (N'U'))
CREATE TABLE SUSPEND_CALLBACK_TABLE (
  ID              BIGINT IDENTITY (1,1) NOT NULL,
  GROUP_ID        VARCHAR(255) COLLATE Latin1_General_CS_AS NOT NULL,
  STORE_NAME      VARCHAR(255) COLLATE Latin1_General_CS_AS NOT NULL,
  CORRELATION_KEY VARCHAR(255) COLLATE Latin1_General_CS_AS NOT NULL,
  CONTENT_TYPE    VARCHAR(255) NOT NULL,
  HEADERS         NVARCHAR(MAX),
  PAYLOAD         NVARCHAR(MAX),
  CREATED_AT      BIGINT NOT NULL,
  PRIMARY KEY (ID)
);
