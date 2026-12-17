create   proc [gold].[usp_fact_sales]
as
begin
    set nocount on;

    declare @maxcustkey bigint = 0;
    declare @intransaction bit = 0;

    --Validations
    if not exists (select 1 from [LH_Brighline].stage.sales_order_line)
    begin
        print 'Staging table does not contain any data.';
        return;
    end;

    if exists (
        select 1
        from [LH_Brighline].stage.sales_order_line
        where order_line_id is null
    )
    begin
        print 'null records in primarykey';
        return;
    end;

    begin try

        begin transaction;
        set @intransaction = 1;

        ---infered rows
        select @maxcustkey = case
            when max(customer_key) is null or max(customer_key) < 0 then 0
            else max(customer_key)
        end
        from gold.dim_customer;

        insert into gold.dim_customer (
            customer_key,
            customer_id,
            customer_code,
            customer_name,
            modified_at,
            date_from,
            date_to,
            is_current,
            is_inferred
        )
        select
            @maxcustkey + row_number() over (order by missing.customer_id),
            missing.customer_id,
            'UNK-' + cast(missing.customer_id as varchar(20)),
            'Unknown Customer (' + cast(missing.customer_id as varchar(20)) + ')',
            cast(sysutcdatetime() as datetime2(3)),
            cast('1900-01-01 00:00:00.000' as datetime2(3)),
            cast('9999-12-31 23:59:59.997' as datetime2(3)),
            1,
            1
        from (
            select distinct so.customer_id
            from [LH_Brighline].stage.sales_order as so
            left join gold.dim_customer as dc
                on so.customer_id = dc.customer_id
            where so.customer_id is not null
              and dc.customer_id is null
        ) as missing;

        --------------------------------------------------
        -- similarly Sales Reps we will insert sales rep infered rows
        --------------------------------------------------
        -- 3. Deduplicate --join with history
        --------------------------------------------------
        with DedupOrder as (
            select *,
                row_number() over (partition by order_id order by order_date desc) as rn
            from [LH_Brighline].stage.sales_order
            where order_id is not null
        ),
        DedupLine as (
            select *,
                row_number() over (partition by order_line_id order by order_id desc) as rn
            from [LH_Brighline].stage.sales_order_line
            where order_line_id is not null
        ),
        EnrichedSales as (
            select
                so.order_id,
                sol.order_line_id,
                sol.product_id,
                coalesce(dc.customer_key, -1)  as customer_key,
                coalesce(sr.sales_rep_key, -1) as sales_rep_key,
                coalesce(sr.region_id, -1)     as region_id,
                so.order_date,
                so.currency_code,
                sol.quantity,
                sol.unit_price,
                coalesce(sol.discount_pct, 0)  as discount_pct,
                coalesce(p.unit_cost, 0)       as unit_cost,
                case
                    when so.currency_code = 'USD' then cast(1.000000 as decimal(18,6))
                    else er.rate_to_usd
                end as effective_rate_to_usd
            from DedupLine as sol
            inner join DedupOrder as so
                on  sol.order_id = so.order_id
                and so.rn = 1
            left join gold.dim_product as p
                on sol.product_id = p.product_id
            left join gold.dim_customer as dc
                on  so.customer_id = dc.customer_id
                and cast(so.order_date as datetime2(3)) >= dc.date_from
                and cast(so.order_date as datetime2(3)) <  dc.date_to
            left join gold.dim_sales_rep as sr
                on  so.sales_rep_id = sr.sales_rep_id
                and cast(so.order_date as datetime2(3)) >= sr.effective_start_date
                and cast(so.order_date as datetime2(3)) <  sr.effective_end_date
            left join gold.ref_exchange_rate as er
                on  so.currency_code = er.currency_code
                and cast(so.order_date as date) = er.rate_date
            where sol.rn = 1
        )
        merge gold.fact_sales as tgt
        using (
            select
                *,
                effective_rate_to_usd as rate_to_usd,
                quantity * unit_price as gross_sales_amount,
                quantity * unit_price * discount_pct as discount_amount,
                quantity * unit_price * (1 - discount_pct) as net_sales_amount,
                quantity * unit_cost as total_product_cost,
                quantity * unit_price * (1 - discount_pct) * effective_rate_to_usd as net_sales_amount_usd,
                quantity * unit_cost * effective_rate_to_usd as total_product_cost_usd
            from EnrichedSales
        ) as src
            on tgt.order_line_id = src.order_line_id

        when matched then
            update set
                tgt.order_id               = src.order_id,
                tgt.product_id             = src.product_id,
                tgt.customer_key           = src.customer_key,
                tgt.sales_rep_key          = src.sales_rep_key,
                tgt.region_id              = src.region_id,
                tgt.order_date             = src.order_date,
                tgt.currency_code          = src.currency_code,
                tgt.quantity               = src.quantity,
                tgt.unit_price             = src.unit_price,
                tgt.discount_pct           = src.discount_pct,
                tgt.unit_cost              = src.unit_cost,
                tgt.rate_to_usd            = src.rate_to_usd,
                tgt.gross_sales_amount     = src.gross_sales_amount,
                tgt.discount_amount        = src.discount_amount,
                tgt.net_sales_amount       = src.net_sales_amount,
                tgt.total_product_cost     = src.total_product_cost,
                tgt.net_sales_amount_usd   = src.net_sales_amount_usd,
                tgt.total_product_cost_usd = src.total_product_cost_usd

        when not matched by target then
            insert (
                order_id,
                order_line_id,
                product_id,
                customer_key,
                sales_rep_key,
                region_id,
                order_date,
                currency_code,
                quantity,
                unit_price,
                discount_pct,
                unit_cost,
                rate_to_usd,
                gross_sales_amount,
                discount_amount,
                net_sales_amount,
                total_product_cost,
                net_sales_amount_usd,
                total_product_cost_usd
            )
            values (
                src.order_id,
                src.order_line_id,
                src.product_id,
                src.customer_key,
                src.sales_rep_key,
                src.region_id,
                src.order_date,
                src.currency_code,
                src.quantity,
                src.unit_price,
                src.discount_pct,
                src.unit_cost,
                src.rate_to_usd,
                src.gross_sales_amount,
                src.discount_amount,
                src.net_sales_amount,
                src.total_product_cost,
                src.net_sales_amount_usd,
                src.total_product_cost_usd
            );

        commit transaction;
        set @intransaction = 0;

        select 'SUCCESS' as load_status;

    end try
    begin catch

        if @intransaction = 1
        begin
            rollback transaction;
            set @intransaction = 0;
        end;

        print error_message();

    end catch;
end;

GO