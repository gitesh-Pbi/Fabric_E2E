CREATE TABLE [gold].[dim_sales_rep] (
    [sales_rep_key]        BIGINT        NOT NULL,
    [sales_rep_id]         INT           NOT NULL,
    [full_name]            VARCHAR (100) NOT NULL,
    [email]                VARCHAR (150) NOT NULL,
    [region_id]            INT           NOT NULL,
    [hire_date]            DATE          NOT NULL,
    [is_active]            BIT           NOT NULL,
    [modified_at]          DATETIME2 (3) NOT NULL,
    [effective_start_date] DATETIME2 (3) NOT NULL,
    [effective_end_date]   DATETIME2 (3) NOT NULL,
    [is_current]           BIT           NOT NULL
);


GO

ALTER TABLE [gold].[dim_sales_rep]
    ADD CONSTRAINT [PK_dim_sales_rep] PRIMARY KEY NONCLUSTERED ([sales_rep_key] ASC) NOT ENFORCED;


GO