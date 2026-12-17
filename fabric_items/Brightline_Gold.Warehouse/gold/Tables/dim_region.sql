CREATE TABLE [gold].[dim_region] (
    [region_id]   INT          NOT NULL,
    [region_code] VARCHAR (10) NOT NULL,
    [region_name] VARCHAR (50) NOT NULL
);


GO

ALTER TABLE [gold].[dim_region]
    ADD CONSTRAINT [PK_dim_region] PRIMARY KEY NONCLUSTERED ([region_id] ASC) NOT ENFORCED;


GO

ALTER TABLE [gold].[dim_region]
    ADD CONSTRAINT [UQ_dim_region_code] UNIQUE NONCLUSTERED ([region_code] ASC) NOT ENFORCED;


GO