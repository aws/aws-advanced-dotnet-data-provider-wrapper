# AWS Advanced .NET Data Provider Wrapper - Entity Framework Core PostgreSQL Integration

## Overview

This project provides Entity Framework Core integration for PostgreSQL databases using the AWS Advanced .NET Data Provider Wrapper, enabling EF Core applications to take advantage of AWS Aurora PostgreSQL features like automatic failover.

## Dependencies

This project depends on:
- **[Npgsql.EntityFrameworkCore.PostgreSQL](https://www.nuget.org/packages/Npgsql.EntityFrameworkCore.PostgreSQL/)**: Npgsql EF Core provider for PostgreSQL
- **[Microsoft.EntityFrameworkCore](https://www.nuget.org/packages/Microsoft.EntityFrameworkCore/)**: Entity Framework Core framework

## Usage

Configure your DbContext to use the AWS Wrapper:

```csharp
// The wrapper reads this string, including wrapper settings such as Plugins.
var wrapperConnectionString = "Host=<endpoint>;Database=<db name>;Username=<user>;Password=<password>;" +
                              "Plugins=initialConnection,failover,efm;";

// The Npgsql EF Core provider parses this string itself in some configurations (for example,
// when you call MapEnum) and rejects keys it does not recognize, such as Plugins, so pass it
// the same settings without the wrapper ones.
var connectionString = "Host=<endpoint>;Database=<db name>;Username=<user>;Password=<password>;";

services.AddDbContext<MyDbContext>(options =>
    options.UseAwsWrapperNpgsql(
        wrapperConnectionString,
        wrappedOptions => wrappedOptions.UseNpgsql(connectionString)));
```

## Example

See the [PgEntityFrameworkExample](../docs/examples/PgEntityFrameworkExample/) project for a complete working demonstration.

## Documentation

For comprehensive information about the AWS Advanced .NET Data Provider Wrapper, visit the [main documentation](../docs/).
