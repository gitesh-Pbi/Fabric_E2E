CREATE   PROC [gold].[usp_sales_rep]
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @ExpiredRows INT = 0;
    DECLARE @InsertedRows INT = 0;
    DECLARE @MaxSalesRepKey BIGINT = 0;
    DECLARE @InTransaction BIT = 0;

    --------------------------------------------------
    -- 1. Validate staging table (outside BEGIN TRANSACTION)
    --------------------------------------------------
    IF NOT EXISTS (
        SELECT 1
        FROM [LH_Brighline].stage.sales_rep
    )
    BEGIN
        THROW 50001, 'Sales rep staging table is empty.', 1;
    END;

    IF EXISTS (
        SELECT 1
        FROM [LH_Brighline].stage.sales_rep
        WHERE sales_rep_id IS NULL
    )
    BEGIN
        THROW 50002, 'Sales rep staging contains NULL sales_rep_id.', 1;
    END;

    --------------------------------------------------
    -- 2. Deduplicate staging records
    --------------------------------------------------
    DROP TABLE IF EXISTS #source_sales_rep;

    SELECT
        sales_rep_id,
        full_name,
        email,
        region_id,
        hire_date,
        is_active,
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
    INTO #source_sales_rep
    FROM (
        SELECT
            sales_rep_id,
            full_name,
            email,
            region_id,
            hire_date,
            is_active,
            modified_at,
            ROW_NUMBER() OVER (
                PARTITION BY sales_rep_id
                ORDER BY modified_at DESC
            ) AS rn
        FROM [LH_Brighline].stage.sales_rep
    ) AS src
    WHERE rn = 1;

    BEGIN TRY

        BEGIN TRANSACTION;
        SET @InTransaction = 1;

        SELECT @MaxSalesRepKey = CASE
            WHEN MAX(sales_rep_key) IS NULL OR MAX(sales_rep_key) < 0 THEN 0
            ELSE MAX(sales_rep_key)
        END
        FROM gold.dim_sales_rep;

        SELECT @ExpiredRows = COUNT(*)
        FROM gold.dim_sales_rep AS tgt
        INNER JOIN #source_sales_rep AS src
            ON tgt.sales_rep_id = src.sales_rep_id
        WHERE tgt.is_current = 1
          AND (
                 ISNULL(tgt.full_name, '') <> ISNULL(src.full_name, '')
              OR ISNULL(tgt.email, '')     <> ISNULL(src.email, '')
              OR ISNULL(tgt.region_id, -1) <> ISNULL(src.region_id, -1)
              OR ISNULL(tgt.hire_date, CAST('1900-01-01' AS DATE)) <> ISNULL(src.hire_date, CAST('1900-01-01' AS DATE))
              OR ISNULL(tgt.is_active, 0)  <> ISNULL(src.is_active, 0)
          );

        --------------------------------------------------
        -- 3. MERGE: Expire changed current records & insert brand-new records
        --------------------------------------------------
        MERGE INTO gold.dim_sales_rep AS tgt
        USING (
            SELECT
                @MaxSalesRepKey + ROW_NUMBER() OVER (ORDER BY sales_rep_id) AS new_sales_rep_key,
                sales_rep_id,
                full_name,
                email,
                region_id,
                hire_date,
                is_active,
                modified_at,
                effective_date
            FROM #source_sales_rep
        ) AS src
            ON  tgt.sales_rep_id = src.sales_rep_id
            AND tgt.is_current = 1

        WHEN MATCHED AND (
               ISNULL(tgt.full_name, '') <> ISNULL(src.full_name, '')
            OR ISNULL(tgt.email, '')     <> ISNULL(src.email, '')
            OR ISNULL(tgt.region_id, -1) <> ISNULL(src.region_id, -1)
            OR ISNULL(tgt.hire_date, CAST('1900-01-01' AS DATE)) <> ISNULL(src.hire_date, CAST('1900-01-01' AS DATE))
            OR ISNULL(tgt.is_active, 0)  <> ISNULL(src.is_active, 0)
        ) THEN
            UPDATE SET
                tgt.is_current         = 0,
                tgt.effective_end_date = src.effective_date

        WHEN NOT MATCHED BY TARGET THEN
            INSERT (
                sales_rep_key,
                sales_rep_id,
                full_name,
                email,
                region_id,
                hire_date,
                is_active,
                modified_at,
                effective_start_date,
                effective_end_date,
                is_current
            )
            VALUES (
                src.new_sales_rep_key,
                src.sales_rep_id,
                src.full_name,
                src.email,
                src.region_id,
                src.hire_date,
                src.is_active,
                src.modified_at,
                CAST(src.hire_date AS DATETIME2(3)),
                CAST('9999-12-31 23:59:59.997' AS DATETIME2(3)),
                1
            );

        SELECT @MaxSalesRepKey = CASE
            WHEN MAX(sales_rep_key) IS NULL OR MAX(sales_rep_key) < 0 THEN 0
            ELSE MAX(sales_rep_key)
        END
        FROM gold.dim_sales_rep;

        SELECT @InsertedRows = COUNT(*)
        FROM #source_sales_rep AS src
        LEFT JOIN gold.dim_sales_rep AS tgt
            ON tgt.sales_rep_id = src.sales_rep_id
           AND tgt.is_current = 1
        WHERE tgt.sales_rep_id IS NULL;

        --------------------------------------------------
        -- 4. Insert new active versions for expired records
        --------------------------------------------------
        INSERT INTO gold.dim_sales_rep (
            sales_rep_key,
            sales_rep_id,
            full_name,
            email,
            region_id,
            hire_date,
            is_active,
            modified_at,
            effective_start_date,
            effective_end_date,
            is_current
        )
        SELECT
            @MaxSalesRepKey + ROW_NUMBER() OVER (ORDER BY src.sales_rep_id) AS sales_rep_key,
            src.sales_rep_id,
            src.full_name,
            src.email,
            src.region_id,
            src.hire_date,
            src.is_active,
            src.modified_at,
            src.effective_date,
            CAST('9999-12-31 23:59:59.997' AS DATETIME2(3)),
            1
        FROM #source_sales_rep AS src
        LEFT JOIN gold.dim_sales_rep AS tgt
            ON tgt.sales_rep_id = src.sales_rep_id
           AND tgt.is_current = 1
        WHERE tgt.sales_rep_id IS NULL;

        --------------------------------------------------
        -- 5. Commit & cleanup
        --------------------------------------------------
        COMMIT TRANSACTION;
        SET @InTransaction = 0;

        DROP TABLE IF EXISTS #source_sales_rep;

        SELECT
            @ExpiredRows AS expired_rows,
            @InsertedRows AS inserted_rows,
            'SUCCESS' AS load_status;

    END TRY
    BEGIN CATCH

        IF @InTransaction = 1
        BEGIN
            ROLLBACK TRANSACTION;
            SET @InTransaction = 0;
        END;

        DROP TABLE IF EXISTS #source_sales_rep;

        THROW;

    END CATCH;
END;

GO