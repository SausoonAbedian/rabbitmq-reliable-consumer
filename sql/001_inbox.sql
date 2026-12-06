-- Safe to run more than once.
IF DB_ID(N'reliable') IS NULL
    CREATE DATABASE reliable;
GO
USE reliable;
GO

-- One row per message id that has been processed. The primary key is what makes the consumer idempotent:
-- a second insert of the same id fails with error 2627, and the consumer treats that as "already processed".
IF OBJECT_ID(N'dbo.inbox', N'U') IS NULL
    CREATE TABLE dbo.inbox (
        message_id   varchar(100) NOT NULL CONSTRAINT pk_inbox PRIMARY KEY,
        message_type varchar(100) NOT NULL,
        processed_at datetime2(3) NOT NULL CONSTRAINT df_inbox_processed_at DEFAULT SYSUTCDATETIME()
    );
GO

-- The business effect of the sample handler. Deliberately no unique key on message_id: if the inbox did not
-- work, a duplicate would show up here as a second row.
IF OBJECT_ID(N'dbo.order_lines', N'U') IS NULL
    CREATE TABLE dbo.order_lines (
        id         bigint IDENTITY(1,1) NOT NULL CONSTRAINT pk_order_lines PRIMARY KEY,
        message_id varchar(100) NOT NULL,
        sku        varchar(50)  NOT NULL,
        quantity   int          NOT NULL,
        created_at datetime2(3) NOT NULL CONSTRAINT df_order_lines_created_at DEFAULT SYSUTCDATETIME()
    );
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_order_lines_message_id')
    CREATE INDEX ix_order_lines_message_id ON dbo.order_lines (message_id);
GO

-- Retention: the inbox only has to remember ids for as long as a duplicate can still arrive.
-- A scheduled job would run something like:
--   DELETE TOP (10000) FROM dbo.inbox WHERE processed_at < DATEADD(day, -7, SYSUTCDATETIME());
