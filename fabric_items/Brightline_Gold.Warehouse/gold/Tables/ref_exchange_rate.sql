CREATE TABLE [gold].[ref_exchange_rate] (
    [rate_date]     DATE            NOT NULL,
    [currency_code] CHAR (3)        NOT NULL,
    [rate_to_usd]   DECIMAL (18, 8) NOT NULL,
    [is_filled]     BIT             NOT NULL
);


GO