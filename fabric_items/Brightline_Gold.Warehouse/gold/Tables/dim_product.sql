CREATE TABLE [gold].[dim_product] (
    [product_id]      INT             NOT NULL,
    [sku]             VARCHAR (30)    NOT NULL,
    [product_name]    VARCHAR (150)   NOT NULL,
    [category]        VARCHAR (50)    NOT NULL,
    [subcategory]     VARCHAR (50)    NOT NULL,
    [unit_cost]       DECIMAL (12, 4) NOT NULL,
    [list_price]      DECIMAL (12, 4) NOT NULL,
    [is_discontinued] BIT             NOT NULL,
    [modified_at]     DATETIME2 (3)   NOT NULL
);


GO