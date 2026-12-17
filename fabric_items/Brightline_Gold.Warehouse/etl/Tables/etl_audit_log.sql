CREATE TABLE [etl].[etl_audit_log] (
    [run_id]        VARCHAR (36)   NOT NULL,
    [step_name]     VARCHAR (100)  NOT NULL,
    [target_object] VARCHAR (128)  NULL,
    [start_time]    DATETIME2 (6)  NOT NULL,
    [end_time]      DATETIME2 (6)  NULL,
    [status]        VARCHAR (20)   NOT NULL,
    [rows_read]     BIGINT         NULL,
    [rows_inserted] BIGINT         NULL,
    [rows_updated]  BIGINT         NULL,
    [rows_deleted]  BIGINT         NULL,
    [rows_rejected] BIGINT         NULL,
    [error_message] VARCHAR (4000) NULL
);


GO