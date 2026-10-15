# AWS Advanced .NET Wrapper Data Provider Documentation

## Development Guide
- [Architecture](./development-guide/Architecture.md)
- [Development Guide](./development-guide/DevelopmentGuide.md)
- [Integration Tests](./development-guide/IntegrationTests.md)
- [Pipelines](./development-guide/Pipelines.md)
- [Plugin Manager](./development-guide/PluginManager.md)
- [Plugin Service](./development-guide/PluginService.md)

## Using the .NET Wrapper
- [Aurora Global Databases](./using-the-dotnet-driver/GlobalDatabases.md)
- [Cluster Id](./using-the-dotnet-driver/ClusterId.md)
- [Configuring the Wrapper with AI Tools](./using-the-dotnet-driver/ConfiguringWithAITools.md)
- [Database Dialects](./using-the-dotnet-driver/DatabaseDialects.md)
- [Target Connection Dialects](./using-the-dotnet-driver/TargetConnectionDialects.md)
- [Failover Configuration Guide](./using-the-dotnet-driver/FailoverConfigurationGuide.md)
- [Reader Selection Strategies](./using-the-dotnet-driver/ReaderSelectionStrategies.md)
- [Support For RDS Multi-Az DB Cluster](./using-the-dotnet-driver/SupportForRDSMultiAzDBCluster.md)
- [Telemetry](./using-the-dotnet-driver/Telemetry.md)
- [Using The .NET Data Provider Driver](./using-the-dotnet-driver/UsingTheDotNetDataProviderDriver.md)
- [Using the Entity Framework Integration](./using-the-dotnet-driver/UsingEntityFrameworkIntegration.md)

## Plugins
- [Aurora Connection Tracker Plugin](./using-the-dotnet-driver/using-plugins/UsingTheAuroraConnectionTrackerPlugin.md)
- [Aurora Initial Connection Strategy Plugin](./using-the-dotnet-driver/using-plugins/UsingTheAuroraInitialConnectionStrategyPlugin.md)
- [AWS Secrets Manager Plugin](./using-the-dotnet-driver/using-plugins/UsingTheAwsSecretsManagerPlugin.md)
- [Blue/Green Deployment Plugin](./using-the-dotnet-driver/using-plugins/UsingTheBlueGreenPlugin.md)
- [Connection Lifetime Plugin](./using-the-dotnet-driver/using-plugins/UsingTheConnectionLifetimePlugin.md)
- [Custom Endpoint Plugin](./using-the-dotnet-driver/using-plugins/UsingTheCustomEndpointPlugin.md)
- [Failover Plugin](./using-the-dotnet-driver/using-plugins/UsingTheFailoverPlugin.md)
- [Federated Authentication Plugin](./using-the-dotnet-driver/using-plugins/UsingTheFederatedAuthenticationPlugin.md)
- [GDB Failover Plugin](./using-the-dotnet-driver/using-plugins/UsingTheGdbFailoverPlugin.md)
- [GDB Read/Write Splitting Plugin](./using-the-dotnet-driver/using-plugins/UsingTheGdbReadWriteSplittingPlugin.md)
- [Host Monitoring Plugin](./using-the-dotnet-driver/using-plugins/UsingTheHostMonitoringPlugin.md)
- [IAM Authentication Plugin](./using-the-dotnet-driver/using-plugins/UsingTheIamAuthenticationPlugin.md)
- [Limitless Connection Plugin](./using-the-dotnet-driver/using-plugins/UsingTheLimitlessConnectionPlugin.md)
- [Okta Authentication Plugin](./using-the-dotnet-driver/using-plugins/UsingTheOktaAuthenticationPlugin.md)
- [Read/Write Splitting Plugin](./using-the-dotnet-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md)

## Known Limitations

### EFM Plugin Incompatibility with MySQL Drivers
The EFM plugin is designed to proactively terminate database connections when failure conditions are detected, even if a query is currently executing. This requires the ability to abort a connection from a separate thread safely and reliably.
Both drivers lack support for safe, asynchronous connection abortion, the EFM plugin cannot be used with MySQL. This limitation is inherent to the driver implementations and not specific to the plugin itself.

### Aurora Data Groups and DB Cluster Groups

[Aurora data groups](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-data-groups.html) and [database cluster groups for Aurora](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups.html) are in preview.
Their endpoints do not lead to a fixed set of database instances.
A data group endpoint follows its data group when the data group moves to another DB cluster, and a DB cluster group routing endpoint leads to an AWS-managed routing layer that sends each statement to the member cluster that holds the data.

Plugins that depend on the cluster topology are not compatible with either endpoint: `initialConnection`, `auroraConnectionTracker`, `failover`, `gdbFailover`, `efm`, `readWriteSplitting`, `gdbReadWriteSplitting`, `customEndpoint`, `bg` and `limitless`.
The default plugin list contains only incompatible plugins, so set `Plugins` explicitly when you connect to either endpoint.
The authentication plugins, `connectionLifetime`, `executionTime`, `connectTime` and `kmsEncryption` work with both, except that IAM database authentication is not available yet at the routing endpoint, as described in the [IAM Authentication Plugin](./using-the-dotnet-driver/using-plugins/UsingTheIamAuthenticationPlugin.md#aurora-data-groups-and-db-cluster-groups).

Two target drivers fail against a DB cluster group routing endpoint, with or without the wrapper, because the routing layer rejects setup statements they send on every new connection.
Data group endpoints are not affected, because they connect to a DB cluster directly.

- **Npgsql:** type loading queries the PostgreSQL system catalog, and the connection fails with `0A000: APG catalog query rewrite is not yet supported`. Add `Server Compatibility Mode=NoTypeLoading` to the connection string. With type loading off, Npgsql supports only basic types, so applications that map PostgreSQL enums, composite types, ranges or extension types such as `hstore` and PostGIS lose those mappings.
- **MySql.Data:** the handshake requests the `utf8mb3_general_ci` collation, which the routing layer rejects with `Unknown character set: 'utf8mb3'`, reported as an authentication failure. No `MySql.Data` setting changes the handshake collation, and `CharacterSet=utf8mb4` has no effect. Switch to `MySqlConnector`, which changes the package, the namespace and the dialect loader (`MySqlConnectorDialectLoader.Load()`), and retest the application.
