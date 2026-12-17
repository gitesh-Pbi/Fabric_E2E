CREATE   PROC [gold].[usp_region]
AS
BEGIN
    SET NOCOUNT ON;

    -- Deduplicate source records on region_id to prevent MERGE cardinality errors
    WITH SourceRegion AS (
        SELECT
            region_id,
            region_code,
            region_name
        FROM (
            SELECT
                region_id,
                region_code,
                region_name,
                ROW_NUMBER() OVER (
                    PARTITION BY region_id
                    ORDER BY region_id DESC
                ) AS rn
            FROM [LH_Brighline].stage.region
            WHERE region_id IS NOT NULL
        ) AS ranked
        WHERE rn = 1
    )
    MERGE INTO Brightline_Gold.gold.dim_region AS T
    USING SourceRegion AS S
        ON T.region_id = S.region_id

    WHEN MATCHED AND (
           ISNULL(T.region_code, '') <> ISNULL(S.region_code, '')
        OR ISNULL(T.region_name, '') <> ISNULL(S.region_name, '')
    ) THEN
        UPDATE SET
            T.region_code = S.region_code,
            T.region_name = S.region_name

    WHEN NOT MATCHED BY TARGET THEN
        INSERT
        (
            region_id,
            region_code,
            region_name
        )
        VALUES
        (
            S.region_id,
            S.region_code,
            S.region_name
        );

END;

GO