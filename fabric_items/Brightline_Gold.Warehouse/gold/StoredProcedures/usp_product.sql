CREATE   PROC [gold].[usp_product]
AS
BEGIN
    SET NOCOUNT ON;

    -- Deduplicate source records on product_id to prevent MERGE cardinality errors
    WITH SourceProduct AS (
        SELECT
            product_id,
            sku,
            product_name,
            category,
            subcategory,
            unit_cost,
            list_price,
            is_discontinued,
            CAST(modified_at AS DATETIME2(3)) AS modified_at
        FROM (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY product_id
                    ORDER BY modified_at DESC
                ) AS rn
            FROM [LH_Brighline].stage.product
            WHERE product_id IS NOT NULL
        ) AS ranked
        WHERE rn = 1
    )
    MERGE INTO Brightline_Gold.gold.dim_product AS T
    USING SourceProduct AS S
        ON T.product_id = S.product_id

    WHEN MATCHED AND (
           ISNULL(T.sku, '')                      <> ISNULL(S.sku, '')
        OR ISNULL(T.product_name, '')             <> ISNULL(S.product_name, '')
        OR ISNULL(T.category, '')                 <> ISNULL(S.category, '')
        OR ISNULL(T.subcategory, '')              <> ISNULL(S.subcategory, '')
        OR ISNULL(T.unit_cost, -1)                <> ISNULL(S.unit_cost, -1)
        OR ISNULL(T.list_price, -1)               <> ISNULL(S.list_price, -1)
        OR ISNULL(T.is_discontinued, 0)           <> ISNULL(S.is_discontinued, 0)
        OR ISNULL(CAST(T.modified_at AS DATETIME2(3)), CAST('1900-01-01' AS DATETIME2(3)))
           <> ISNULL(S.modified_at, CAST('1900-01-01' AS DATETIME2(3)))
    ) THEN
        UPDATE SET
            T.sku             = S.sku,
            T.product_name    = S.product_name,
            T.category        = S.category,
            T.subcategory     = S.subcategory,
            T.unit_cost       = S.unit_cost,
            T.list_price      = S.list_price,
            T.is_discontinued = S.is_discontinued,
            T.modified_at     = S.modified_at

    WHEN NOT MATCHED BY TARGET THEN
        INSERT
        (
            product_id,
            sku,
            product_name,
            category,
            subcategory,
            unit_cost,
            list_price,
            is_discontinued,
            modified_at
        )
        VALUES
        (
            S.product_id,
            S.sku,
            S.product_name,
            S.category,
            S.subcategory,
            S.unit_cost,
            S.list_price,
            S.is_discontinued,
            S.modified_at
        );

END;

GO