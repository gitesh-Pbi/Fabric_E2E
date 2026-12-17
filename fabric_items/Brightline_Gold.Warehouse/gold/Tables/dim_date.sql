CREATE TABLE [gold].[dim_date] (
    [date_key]       INT          NOT NULL,
    [full_date]      DATE         NOT NULL,
    [year_number]    INT          NOT NULL,
    [quarter_number] INT          NOT NULL,
    [month_number]   INT          NOT NULL,
    [month_name]     VARCHAR (10) NOT NULL,
    [year_month]     CHAR (7)     NOT NULL,
    [day_of_month]   INT          NOT NULL,
    [day_of_week]    INT          NOT NULL,
    [day_name]       VARCHAR (10) NOT NULL,
    [iso_week]       INT          NOT NULL,
    [is_weekend]     BIT          NOT NULL
);


GO

ALTER TABLE [gold].[dim_date]
    ADD CONSTRAINT [pk_dim_date] PRIMARY KEY NONCLUSTERED ([date_key] ASC) NOT ENFORCED;


GO