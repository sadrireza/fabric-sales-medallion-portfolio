CREATE TABLE [dbo].[FactSales] (
    [OrderID]     INT             NOT NULL,
    [CustomerKey] INT             NOT NULL,
    [OrderDate]   DATE            NOT NULL,
    [Amount]      DECIMAL (18, 2) NOT NULL
);


GO