CREATE TABLE [gold].[dim_customer] (
    [customer_key]  BIGINT          NOT NULL,
    [customer_id]   INT             NOT NULL,
    [customer_code] VARCHAR (30)    NULL,
    [customer_name] VARCHAR (150)   NULL,
    [tax_id]        VARCHAR (50)    NULL,
    [segment]       VARCHAR (50)    NULL,
    [region_id]     INT             NULL,
    [city]          VARCHAR (100)   NULL,
    [state_code]    VARCHAR (20)    NULL,
    [credit_limit]  DECIMAL (18, 2) NULL,
    [modified_at]   DATETIME2 (3)   NULL,
    [date_from]     DATETIME2 (3)   NOT NULL,
    [date_to]       DATETIME2 (3)   NOT NULL,
    [is_current]    BIT             NOT NULL,
    [is_inferred]   BIT             NOT NULL
);


GO

ALTER TABLE [gold].[dim_customer]
    ADD CONSTRAINT [PK_dim_customer] PRIMARY KEY NONCLUSTERED ([customer_key] ASC) NOT ENFORCED;


GO