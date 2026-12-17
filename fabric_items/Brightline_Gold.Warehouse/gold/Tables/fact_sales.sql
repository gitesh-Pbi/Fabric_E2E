CREATE TABLE [gold].[fact_sales] (
    [order_id]               BIGINT          NOT NULL,
    [order_line_id]          BIGINT          NOT NULL,
    [product_id]             INT             NOT NULL,
    [customer_key]           BIGINT          NOT NULL,
    [sales_rep_key]          BIGINT          NOT NULL,
    [region_id]              INT             NOT NULL,
    [order_date]             DATETIME2 (3)   NOT NULL,
    [currency_code]          VARCHAR (10)    NOT NULL,
    [quantity]               DECIMAL (18, 4) NOT NULL,
    [unit_price]             DECIMAL (18, 4) NOT NULL,
    [discount_pct]           DECIMAL (9, 6)  NOT NULL,
    [unit_cost]              DECIMAL (18, 4) NOT NULL,
    [rate_to_usd]            DECIMAL (18, 6) NULL,
    [gross_sales_amount]     DECIMAL (18, 4) NOT NULL,
    [discount_amount]        DECIMAL (18, 4) NOT NULL,
    [net_sales_amount]       DECIMAL (18, 4) NOT NULL,
    [total_product_cost]     DECIMAL (18, 4) NOT NULL,
    [net_sales_amount_usd]   DECIMAL (18, 4) NULL,
    [total_product_cost_usd] DECIMAL (18, 4) NULL
);


GO

ALTER TABLE [gold].[fact_sales]
    ADD CONSTRAINT [PK_fact_sales] PRIMARY KEY NONCLUSTERED ([order_line_id] ASC) NOT ENFORCED;


GO