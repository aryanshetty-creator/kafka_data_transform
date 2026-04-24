USE master;
GO
IF DB_ID('CDC_Demo') IS NULL
BEGIN
    CREATE DATABASE CDC_Demo;
END
GO
USE CDC_Demo;
GO
IF OBJECT_ID('dbo.Users') IS NULL
BEGIN
    CREATE TABLE dbo.Users (
        UserID INT IDENTITY(1,1) PRIMARY KEY,
        Name NVARCHAR(100) NULL
    );
END
GO
EXEC sys.sp_cdc_enable_db;
GO
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'Users', @role_name = NULL;
GO
INSERT INTO dbo.Users (Name) VALUES ('seed_user');
GO
