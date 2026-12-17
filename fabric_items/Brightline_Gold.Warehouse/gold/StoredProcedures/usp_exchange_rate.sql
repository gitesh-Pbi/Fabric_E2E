CREATE   PROC [gold].[usp_exchange_rate]
AS
BEGIN
    SET NOCOUNT ON;

    -- Deduplicate source records on (rate_date, currency_code) to prevent MERGE cardinality errors
    WITH SourceExchangeRate AS (
        SELECT
            rate_date,
            currency_code,
            rate_to_usd
        FROM (
            SELECT
                rate_date,
                currency_code,
                rate_to_usd,
                ROW_NUMBER() OVER (
                    PARTITION BY rate_date, currency_code
                    ORDER BY rate_date DESC
                ) AS rn
            FROM [LH_Brighline].stage.exchange_rate
            WHERE rate_date IS NOT NULL
              AND currency_code IS NOT NULL
        ) AS ranked
        WHERE rn = 1
    )
    MERGE INTO gold.ref_exchange_rate AS T
    USING SourceExchangeRate AS S
        ON  T.rate_date = S.rate_date
        AND T.currency_code = S.currency_code

    WHEN MATCHED AND (
           ISNULL(T.rate_to_usd, -1) <> ISNULL(S.rate_to_usd, -1)
        OR T.is_filled <> 0
    ) THEN
        UPDATE SET
            T.rate_to_usd = S.rate_to_usd,
            T.is_filled   = 0

    WHEN NOT MATCHED BY TARGET THEN
        INSERT
        (
            rate_date,
            currency_code,
            rate_to_usd,
            is_filled
        )
        VALUES
        (
            S.rate_date,
            S.currency_code,
            S.rate_to_usd,
            0
        );

END;

GO