# AWS Advanced .NET Data Provider Wrapper - Entity Framework Core MySQL Integration

## Overview

This project provides Entity Framework Core integration for MySQL databases using the AWS Advanced .NET Data Provider Wrapper, enabling EF Core applications to take advantage of AWS Aurora MySQL features like automatic failover.

## Dependencies

This project depends on:
- **[Microting.EntityFrameworkCore.MySql](https://www.nuget.org/packages/Microting.EntityFrameworkCore.MySql/)**: EF Core provider for MySQL — a fork of `Pomelo.EntityFrameworkCore.MySql` (see note below)
- **[Microsoft.EntityFrameworkCore](https://www.nuget.org/packages/Microsoft.EntityFrameworkCore/)**: Entity Framework Core framework

### Why the Microting fork instead of Pomelo

Upstream `Pomelo.EntityFrameworkCore.MySql` has no Entity Framework Core 10 release — its latest version targets EF Core 9 and caps `Microsoft.EntityFrameworkCore.Relational` below 10. `Microting.EntityFrameworkCore.MySql` is a fork of Pomelo that is built against EF Core 10, so it is what this package references.

The fork renamed its assembly and namespaces from `Pomelo.*` to `Microting.*`. The wrapper selects the MySQL dialect by matching that assembly name, so **referencing upstream Pomelo instead will not work** — the wrapper cannot resolve a dialect for it and `UseAwsWrapperMySql` throws. Aside from the package id and the `using` directives, the API is unchanged: `UseMySql` and `MySqlServerVersion` are called exactly as before.

## Usage

Configure your DbContext to use the AWS Wrapper:

```csharp
// The wrapper reads this string, including wrapper settings such as Plugins.
var wrapperConnectionString = "Server=<endpoint>;Database=<db name>;User ID=<user>;Password=<password>;" +
                              "Plugins=initialConnection,failover;";

// The MySQL EF Core provider parses this string itself and rejects keys it does not
// recognize, such as Plugins, so pass it the same settings without the wrapper ones.
var connectionString = "Server=<endpoint>;Database=<db name>;User ID=<user>;Password=<password>;";

services.AddDbContext<MyDbContext>(options =>
    options.UseAwsWrapperMySql(
        wrapperConnectionString,
        wrappedOptions => wrappedOptions.UseMySql(
            connectionString,
            // Set this to your database's MySQL version.
            new MySqlServerVersion(new Version(8, 0, 36)))));
```

## Custom Provider Registration

The wrapper automatically detects supported EF Core MySQL providers (currently `Microting.EntityFrameworkCore.MySql`) by matching the assembly name prefix of the wrapped options extension. If you are using an unsupported or custom EF Core MySQL provider — including upstream `Pomelo.EntityFrameworkCore.MySql` — you can register it manually using `RelationalConnectionDialectProvider.RegisterDialect`:

```csharp
using AwsWrapperDataProvider.EntityFrameworkCore.MySqlConnector.RelationalConnectionDialects;

// Register a custom dialect before configuring the DbContext.
RelationalConnectionDialectProvider.RegisterDialect(
    "MyCustom.EntityFrameworkCore.MySql",
    MyCustomRelationalConnectionDialect.Instance);
```

The first argument is the assembly name prefix that the provider's options extension belongs to. The second argument is an implementation of `IRelationalConnectionDialect` that specifies the underlying connection type and any connection string normalization.

## Example

See the [MySqlEntityFrameworkExample](../docs/examples/MySqlEntityFrameworkExample/) project for a complete working demonstration.

## Documentation

For comprehensive information about the AWS Advanced .NET Data Provider Wrapper, visit the [main documentation](../docs/).
