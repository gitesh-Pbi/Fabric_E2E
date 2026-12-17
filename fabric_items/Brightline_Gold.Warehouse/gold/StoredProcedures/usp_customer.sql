CREATE   PROC [gold].[usp_customer]
AS
BEGIN
    set NOCOUNT ON;

    DECLARE @expired INT = 0;
    DECLARE @inserted INT = 0;
    DECLARE @maxcustkey BIGINT = 0;
    DECLARE @intransaction BIT = 0;

    --------------------------------------------------
    -- 1. Validate staging table (outside BEGIN TRANSACTION)
    --------------------------------------------------
    IF NOT EXISTS (
        SELECT 1
        FROM [LH_Brighline].stage.customer
    )
    BEGIN
        print 'staging is empty';
        return;
    END;

    IF EXISTS (
        SELECT 1
        from LH_Brighline.stage.customer
        WHERE customer_id IS NULL
    )
    BEGIN
        print 'Customer stage have NULL customer_id.';
        return;
    END;

    -------------------------------------------------Deduplicate 
    --------------------------------------------------
    DROP TABLE IF EXISTS #source_customer;

    SELECT
        customer_id,
        customer_code,
        customer_name,
        tax_id,
        segment,
        region_id,
        city,
        state_code,
        credit_limit,
        CAST(
            COALESCE(
                CAST(modified_at AS DATETIME2(3)),
                CAST(SYSUTCDATETIME() AS DATETIME2(3))
            ) AS DATETIME2(3)
        ) AS modified_at,
        CAST(
            COALESCE(
                CAST(modified_at AS DATETIME2(3)),
                CAST(SYSUTCDATETIME() AS DATETIME2(3))
            ) AS DATETIME2(3)
        ) AS effective_date
    INTO #source_customer
    FROM (
        SELECT
            customer_id,
            customer_code,
            customer_name,
            tax_id,
            segment,
            region_id,
            city,
            state_code,
            credit_limit,
            modified_at,
            ROW_NUMBER() OVER (
                PARTITION BY customer_id
                ORDER BY modified_at DESC
            ) AS rn
        FROM [LH_Brighline].stage.customer
    ) AS src
    WHERE rn = 1;

    BEGIN TRY

        BEGIN TRANSACTION;
        SET @intransaction = 1;

        SELECT @maxcustkey = CASE
            WHEN MAX(customer_key) IS NULL OR MAX(customer_key) < 0 THEN 0
            ELSE MAX(customer_key)
        END
        FROM gold.dim_customer;

        -- Count real active records that will be expired in Step 3b
        SELECT @expired = COUNT(*)
        FROM gold.dim_customer AS tgt
        INNER JOIN #source_customer AS src
            ON tgt.customer_id = src.customer_id
        WHERE tgt.is_current = 1
          AND tgt.is_inferred = 0
          AND (
                 ISNULL(tgt.customer_code, '') <> ISNULL(src.customer_code, '')
              OR ISNULL(tgt.customer_name, '') <> ISNULL(src.customer_name, '')
              OR ISNULL(tgt.tax_id, '')        <> ISNULL(src.tax_id, '')
              OR ISNULL(tgt.segment, '')       <> ISNULL(src.segment, '')
              OR ISNULL(tgt.region_id, -1)     <> ISNULL(src.region_id, -1)
              OR ISNULL(tgt.city, '')          <> ISNULL(src.city, '')
              OR ISNULL(tgt.state_code, '')    <> ISNULL(src.state_code, '')
              OR ISNULL(tgt.credit_limit, -1)  <> ISNULL(src.credit_limit, -1)
          );

        --------------------------------------------------
        -- overwrite infered
        --------------------------------------------------
        UPDATE tgt
        SET
            tgt.customer_code = src.customer_code,
            tgt.customer_name = src.customer_name,
            tgt.tax_id        = src.tax_id,
            tgt.segment       = src.segment,
            tgt.region_id     = src.region_id,
            tgt.city          = src.city,
            tgt.state_code    = src.state_code,
            tgt.credit_limit  = src.credit_limit,
            tgt.modified_at   = src.modified_at,
            tgt.is_inferred   = 0
        FROM gold.dim_customer AS tgt
        INNER JOIN #source_customer AS src
            ON tgt.customer_id = src.customer_id
        WHERE tgt.is_current = 1
          AND tgt.is_inferred = 1;

        ------ MERGE

        MERGE INTO gold.dim_customer AS tgt
        USING (
            SELECT
                @maxcustkey + ROW_NUMBER() OVER (ORDER BY customer_id) AS new_customer_key,
                customer_id,
                customer_code,
                customer_name,
                tax_id,
                segment,
                region_id,
                city,
                state_code,
                credit_limit,
                modified_at,
                effective_date
            FROM #source_customer
        ) AS src
            ON  tgt.customer_id = src.customer_id
            AND tgt.is_current = 1

        WHEN MATCHED AND tgt.is_inferred = 0 AND (
               ISNULL(tgt.customer_code, '') <> ISNULL(src.customer_code, '')
            OR ISNULL(tgt.customer_name, '') <> ISNULL(src.customer_name, '')
            OR ISNULL(tgt.tax_id, '')        <> ISNULL(src.tax_id, '')
            OR ISNULL(tgt.segment, '')       <> ISNULL(src.segment, '')
            OR ISNULL(tgt.region_id, -1)     <> ISNULL(src.region_id, -1)
            OR ISNULL(tgt.city, '')          <> ISNULL(src.city, '')
            OR ISNULL(tgt.state_code, '')    <> ISNULL(src.state_code, '')
            OR ISNULL(tgt.credit_limit, -1)  <> ISNULL(src.credit_limit, -1)
        ) THEN
            UPDATE SET
                tgt.is_current = 0,
                tgt.date_to    = src.effective_date

        WHEN NOT MATCHED BY TARGET THEN
            INSERT (
                customer_key,
                customer_id,
                customer_code,
                customer_name,
                tax_id,
                segment,
                region_id,
                city,
                state_code,
                credit_limit,
                modified_at,
                date_from,
                date_to,
                is_current,
                is_inferred
            )
            VALUES (
                src.new_customer_key,
                src.customer_id,
                src.customer_code,
                src.customer_name,
                src.tax_id,
                src.segment,
                src.region_id,
                src.city,
                src.state_code,
                src.credit_limit,
                src.modified_at,
                CAST('1900-01-01 00:00:00.000' AS DATETIME2(3)),
                CAST('9999-12-31 23:59:59.997' AS DATETIME2(3)),
                1,
                0
            );

        SELECT @maxcustkey = CASE
            WHEN MAX(customer_key) IS NULL OR MAX(customer_key) < 0 THEN 0
            ELSE MAX(customer_key)
        END
        FROM gold.dim_customer;

        SELECT @inserted = COUNT(*)
        FROM #source_customer AS src
        LEFT JOIN gold.dim_customer AS tgt
            ON tgt.customer_id = src.customer_id
           AND tgt.is_current = 1
        WHERE tgt.customer_id IS NULL;

        --------------------------------------------------
        -- 4. Insert new active versions for expired records
        --------------------------------------------------
        INSERT INTO gold.dim_customer (
            customer_key,
            customer_id,
            customer_code,
            customer_name,
            tax_id,
            segment,
            region_id,
            city,
            state_code,
            credit_limit,
            modified_at,
            date_from,
            date_to,
            is_current,
            is_inferred
        )
        SELECT
            @maxcustkey + ROW_NUMBER() OVER (ORDER BY src.customer_id) AS customer_key,
            src.customer_id,
            src.customer_code,
            src.customer_name,
            src.tax_id,
            src.segment,
            src.region_id,
            src.city,
            src.state_code,
            src.credit_limit,
            src.modified_at,
            src.effective_date,
            CAST('9999-12-31 23:59:59.997' AS DATETIME2(3)),
            1,
            0
        FROM #source_customer AS src
        LEFT JOIN gold.dim_customer AS tgt
            ON tgt.customer_id = src.customer_id
           AND tgt.is_current = 1
        WHERE tgt.customer_id IS NULL;


        COMMIT TRANSACTION;
        SET @intransaction = 0;

        DROP TABLE IF EXISTS #source_customer;

        SELECT
            @expired AS expired_rows,
            @inserted AS inserted_rows,
            'SUCCESS' AS load_status;

    END TRY
    BEGIN CATCH

        IF @intransaction = 1
        BEGIN
            ROLLBACK TRANSACTION;
            SET @intransaction = 0;
        END;

        DROP TABLE IF EXISTS #source_customer;

        print error_message();

    END CATCH;
END;

GO