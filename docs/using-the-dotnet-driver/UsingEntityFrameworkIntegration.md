# Using the AWS Advanced .NET Data Provider Wrapper with Entity Framework

The AWS Advanced .NET Data Provider Wrapper can be seamlessly integrated with Entity Framework (EF) Core to provide enhanced AWS and Aurora functionalities while maintaining the familiar Entity Framework development experience.

Entity Framework Core 10 support, and the `Microting.EntityFrameworkCore.MySql` provider it requires for MySQL, are available since version 3.0.0. Earlier wrapper versions target Entity Framework Core 9 and use `Pomelo.EntityFrameworkCore.MySql` for MySQL; see the [2.2.0 documentation](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/blob/2.2.0/docs/using-the-dotnet-driver/UsingEntityFrameworkIntegration.md) if you are on a 2.x release.

## Database Provider Compatibility

The AWS Advanced .NET Data Provider Wrapper works with Entity Framework Core through the underlying supported database providers:

| Database Provider | Entity Framework Package                  | Minimum Version | Wrapper Package                                                                       | Extension Method        |
|-------------------|-------------------------------------------|-----------------|---------------------------------------------------------------------------------------|-------------------------|
| MySQL             | `Microting.EntityFrameworkCore.MySql`     | 10.0.11+        | [`AwsWrapperDataProvider.EntityFrameworkCore.MySqlConnector`](../../AwsWrapperDataProvider.EntityFrameworkCore.MySqlConnector/README.md) | `UseAwsWrapperMySql`    |
| PostgreSQL        | `Npgsql.EntityFrameworkCore.PostgreSQL`   | 10.0.3+         | [`AwsWrapperDataProvider.EntityFrameworkCore.PostgreSQL`](../../AwsWrapperDataProvider.EntityFrameworkCore.PostgreSQL/README.md)         | `UseAwsWrapperNpgsql`   |

Both wrapper packages require Entity Framework Core 10, so the minimum versions above are the first releases of each provider built against it.

> [!IMPORTANT]\
> The MySQL provider is [`Microting.EntityFrameworkCore.MySql`](https://www.nuget.org/packages/Microting.EntityFrameworkCore.MySql/), a fork of `Pomelo.EntityFrameworkCore.MySql`. The fork is required because upstream Pomelo has no Entity Framework Core 10 release — its latest version targets EF Core 9 and caps `Microsoft.EntityFrameworkCore.Relational` below 10.
>
> The fork renamed its assembly and namespaces from `Pomelo.*` to `Microting.*`, and the wrapper selects the MySQL dialect by matching that assembly name. **Referencing upstream Pomelo instead will not work**: the wrapper cannot resolve a dialect for it and `UseAwsWrapperMySql` throws. Aside from the package id and the `using` directives, the API is unchanged — `UseMySql` and `MySqlServerVersion` are called exactly as before.

## Usage

### MySQL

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

See the package [README](../../AwsWrapperDataProvider.EntityFrameworkCore.MySqlConnector/README.md) for additional configuration, including registering custom EF Core MySQL providers.

### PostgreSQL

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

See the package [README](../../AwsWrapperDataProvider.EntityFrameworkCore.PostgreSQL/README.md) for additional details.

## Examples

- [MySQL Entity Framework Example](../examples/MySqlEntityFrameworkExample/)
- [PostgreSQL Entity Framework Example](../examples/PgEntityFrameworkExample/)
