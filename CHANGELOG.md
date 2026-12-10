# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/#semantic-versioning-200).

## [3.1.0] - 2026-12-10

### :magic_wand: Added
- The [Connection Lifetime Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheConnectionLifetimePlugin.md) (`connectionLifetime`), which closes the physical connection or reconnects to the host in the connection string once it has been in use for `ConnectionLifetimeMs` ([PR #368](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/368)).
- Support for [Aurora data group](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-data-groups.html) and [database cluster group for Aurora](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups.html) endpoints, both of which are in preview ([PR #365](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/365), [PR #373](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/373)):
  - The wrapper recognizes the writer and reader forms of both endpoints and parses the AWS region from them, so `iam`, `okta` and `federatedAuth` need no `IamRegion` at a data group endpoint.
  - A DB cluster group routing endpoint resolves to `AuroraDbClusterGroupPgDialect` or `AuroraDbClusterGroupMySqlDialect` before connecting, and the wrapper runs no dialect detection query against it, because the routing layer would answer for a member cluster rather than the router.
  - Neither endpoint leads to a fixed set of instances, so the topology-based plugins are not compatible with them and `Plugins` has to be set explicitly. See [Aurora Data Groups and DB Cluster Groups](./docs/README.md#aurora-data-groups-and-db-cluster-groups) for the incompatible plugins and the two target drivers that need a connection string change.
- A [configuration assistant skill](./docs/using-the-dotnet-driver/ConfiguringWithAITools.md) for AI coding tools, which documents every plugin, parameter, default, dialect and package of the release so an assistant can build, review or troubleshoot a wrapper configuration ([PR #355](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/355)).
- A page on [granting permissions to a non-admin MySQL user](./docs/using-the-dotnet-driver/using-plugins/GrantingPermissionsToNonAdminUserInMySQL.md), which the Blue/Green plugin page links ([PR #356](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/356)).

### :bug: Fixed
- Disposing a transaction with `DisposeAsync` without committing or rolling back left the wrapper treating the connection as still in a transaction, so the Connection Lifetime Plugin deferred its action indefinitely and read/write splitting refused to switch hosts ([PR #368](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/368)).
- A `CancellationToken` passed to an asynchronous call was not honored, so cancelling an operation did not stop it ([PR #357](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/357)).
- The dialect cache was keyed on the host name alone, so one host name serving both a MySQL and a PostgreSQL database in the same process gave the second connection the first one's dialect. The key now includes the target driver's engine and the port ([PR #369](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/369)).
- A dialect confirmed on the current-dialect-valid path was not cached, so every later connection to the same endpoint repeated the detection queries ([Issue #361](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/issues/361), [PR #364](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/364)).
- `IamDefaultPort` left unset made the IAM plugin sign the token for the dialect's default port, so a database listening on another port rejected the token. The plugin now uses the port from the connection string before falling back to the dialect default ([PR #366](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/366)).
- `AwsWrapperDataReader.GetFieldValue<T>` was not forwarded to the target reader ([PR #363](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/363)).
- The draft release carried loose DLLs instead of the `.nupkg` files ([PR #348](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/348)).
- Documentation that disagreed with the source: the default `Plugins` value, the `EnableConnectFailover` default, the Host Monitoring Plugin's `MonitorDisposalTime` parameter and its monitor cleanup call, the Aurora Initial Connection Strategy Plugin's `InitialConnectionReaderHostSelectorStrategy` parameter, `HttpClientConnectTimeout` and a non-existent `SSLInsecure` parameter on the federated and Okta pages, the Okta plugin's package name and its required `AppId`, the assembly-qualified form `TargetConnectionType` requires, and the Entity Framework Core MySQL example ([PR #356](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/356)).

### :crab: Changed
- The target driver and framework dependencies move up: Npgsql to 10.0.4, MySql.Data to 26.10.0, MySqlConnector to 3.0.0, NHibernate to 5.7.1, Entity Framework Core to 10.0.16, `Npgsql.EntityFrameworkCore.PostgreSQL` to 10.0.4, `Microting.EntityFrameworkCore.MySql` to 10.0.14, and the `Microsoft.Extensions.*` and `AWSSDK.*` packages to their current releases ([PR #358](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/358), [PR #371](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/371)). MySqlConnector crosses a major version, so an application pinned to MySqlConnector 2.x has to move up to use `AWS.AdvancedDotnetDataProviderWrapper.Dialect.MySqlConnector` 3.1.0.
- `AwsWrapperDataProvider.Telemetry.XRay` is part of `AwsWrapperDataProvider.sln`, so a solution build builds it ([PR #354](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/354)).

## [3.0.0] - 2026-09-28

### :crab: Breaking Changes

> [!WARNING]\
> This breaking change only impacts customers using Entity Framework Core with MySQL. 3.0 replaces the Entity Framework Core MySQL provider with the Microting fork of Pomelo ([PR #344](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/344)).
> #### Entity Framework Core MySQL provider
> `AWS.AdvancedDotnetDataProviderWrapper.EntityFrameworkCore.MySqlConnector` now references [`Microting.EntityFrameworkCore.MySql`](https://www.nuget.org/packages/Microting.EntityFrameworkCore.MySql/) instead of `Pomelo.EntityFrameworkCore.MySql`. Upstream Pomelo has no Entity Framework Core 10 release — its latest version targets EF Core 9 and caps `Microsoft.EntityFrameworkCore.Relational` below 10 — and Microting is a fork of Pomelo built against EF Core 10. The fork renamed its assembly and namespaces from `Pomelo.*` to `Microting.*`, and the wrapper selects the MySQL dialect by matching that assembly name, so referencing upstream Pomelo no longer resolves a dialect and `UseAwsWrapperMySql` throws.
> #### Migration
> | Using | Requires Changes | Action Items |
> |-------|------------------|--------------|
> | Entity Framework Core with PostgreSQL only | No | No changes required. |
> | Entity Framework Core with MySQL | Yes | Replace the `Pomelo.EntityFrameworkCore.MySql` package reference with `Microting.EntityFrameworkCore.MySql` (10.0.11 or later) and update the corresponding `using` directives. `UseMySql` and `MySqlServerVersion` are called exactly as before. If you must stay on upstream Pomelo, register a dialect for it with `RelationalConnectionDialectProvider.RegisterDialect`. See the [Entity Framework integration documentation](./docs/using-the-dotnet-driver/UsingEntityFrameworkIntegration.md). |
>
> Two smaller API changes came with it. `EfMySqlAssemblyPrefixes.Pomelo` is now `EfMySqlAssemblyPrefixes.Microting`, matching the provider assembly the wrapper actually looks for, and it is declared `static readonly` instead of a mutable field. Most applications never touch this constant, because the wrapper registers the built-in MySQL dialect on its own; it matters only to code that deliberately replaces that registration.

> [!WARNING]\
> This breaking change only impacts customers using Entity Framework Core on .NET 8. The Entity Framework Core packages now target .NET 10 only ([PR #344](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/344)).
> #### Entity Framework Core target framework
> `AWS.AdvancedDotnetDataProviderWrapper.EntityFrameworkCore.MySqlConnector` and `AWS.AdvancedDotnetDataProviderWrapper.EntityFrameworkCore.PostgreSQL` ship only a `net10.0` assembly, because Entity Framework Core 10 requires .NET 10. Every other package in the wrapper continues to support .NET 8.
> #### Migration
> Applications using the Entity Framework Core packages must target .NET 10. Applications on .NET 8 that use the wrapper without Entity Framework Core are unaffected.

> [!WARNING]\
> This breaking change only impacts customers calling the obsolete MySQL extension method. 3.0 removes `UseAwsWrapper` ([PR #344](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/344)).
> #### Obsolete extension method removal
> The `UseAwsWrapper` overloads on `DbContextOptionsBuilder`, deprecated in favour of `UseAwsWrapperMySql` and marked `[Obsolete]` in an earlier release, have been removed.
> #### Migration
> Rename any remaining `UseAwsWrapper` call sites to `UseAwsWrapperMySql`. The signatures are unchanged, so the rename is the only edit required.

### :magic_wand: Added
- .NET 10 support. The core `AWS.AdvancedDotnetDataProviderWrapper.Core` package, all plugin packages, the dialect packages, `Authentication`, `NHibernate`, and `Telemetry.XRay` now multitarget `net8.0` and `net10.0`, so .NET 8 applications are unaffected while .NET 10 applications get an assembly built against the current framework ([PR #344](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/344)).
- The [AWS KMS Encryption Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheKmsEncryptionPlugin.md) in the new `AWS.AdvancedDotnetDataProviderWrapper.Plugin.KmsEncryption` package, which transparently encrypts and decrypts configured columns using data keys derived from an AWS KMS master key, so that values are encrypted client-side before they reach the database and decrypted on read ([PR #342](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/342)).

### :bug: Fixed
- Commands and batches created before a connection switch are now re-pointed at the new connection instead of continuing to use the old one. Previously a `DbCommand` or `DbBatch` created before a failover or a read/write split kept executing against the previous physical connection; the wrapper now tracks active commands and batches and rebinds them when the underlying connection changes. `DbDataReader` instances are still bound to the connection they were created on and must be recreated after a switch ([PR #343](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/343)).

## [2.2.0] - 2026-08-04

### :magic_wand: Added
- The `BgDropBlueConnections` configuration parameter for the [Blue/Green Deployment Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheBlueGreenPlugin.md), which drops all tracked connections to the blue cluster when a Blue/Green switchover starts, so that applications fail fast and reconnect through the plugin's routing instead of holding connections to hosts that are being switched over ([PR #332](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/332)).

  > [!NOTE]\
  > `BgDropBlueConnections` defaults to `true`, so existing applications using the Blue/Green Deployment Plugin will start dropping blue connections at the beginning of a switchover after upgrading. Set `BgDropBlueConnections=false` in the connection string to keep the previous behavior.

### :crab: Changed
- The PostgreSQL dialect queries are now fully qualified: functions, operators, and type casts are schema-qualified against `pg_catalog` (for example `LIKE` is expressed as `OPERATOR(pg_catalog.~~)` and `::regproc` as `::pg_catalog.regproc`) ([PR #333](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/333)).

## [2.1.0] - 2026-07-16

### :magic_wand: Added
- The `AwsCredentialsManager` in the new [AWS.AdvancedDotnetDataProviderWrapper.Authentication](./AwsWrapperDataProvider.Authentication/README.md) package, which lets applications supply and manage their own AWS credentials (e.g. an `AssumeRoleAWSCredentials`) for the AWS API calls made by the IAM Authentication, AWS Secrets Manager Authentication, and Custom Endpoint plugins. When no handler is registered (or the handler returns `null`), the AWS SDK default credentials chain is used as before. See the [AWS Credentials Provider Configuration documentation](./docs/using-the-dotnet-driver/custom-configuration/AwsCredentialsConfiguration.md) ([PR #320](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/320)).
- Connection pool stability under credential rotation for the token-based authentication plugins (IAM, AWS Secrets Manager, and federated ADFS/Okta): rotating tokens and passwords are now supplied to the target driver through its native password-provider mechanism (`NpgsqlDataSourceBuilder.UsePasswordProvider` for Npgsql, `MySqlConnection.ProvidePasswordCallback` for MySqlConnector) instead of the connection string, so rotation no longer fragments the driver's connection pool. `MySql.Data` does not offer a dynamic password mechanism and still uses connection-string injection. See the [IAM Authentication](./docs/using-the-dotnet-driver/using-plugins/UsingTheIamAuthenticationPlugin.md#connection-pool-stability-and-limitations) and [AWS Secrets Manager](./docs/using-the-dotnet-driver/using-plugins/UsingTheAwsSecretsManagerPlugin.md#connection-pool-stability-and-limitations) plugin documentation for details and limitations ([PR #314](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/314)).

### :bug: Fixed
- Reader failover when connecting through a custom endpoint: the original writer was resolved from the host list before topology discovery, which is empty for custom endpoints until the topology monitor populates it; it is now captured from the freshly refreshed topology inside the failover loop ([PR #315](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/315)).
- Blue/Green Deployment Plugin: green host names are now matched directly instead of through the shared regex match cache (preventing corrupted DNS pattern lookups for the same host), connection failures to substitute hosts during switchover are surfaced to the caller instead of being silently retried, and the Blue/Green status monitor no longer faults its background task on unexpected connection errors ([PR #299](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/299)).
- Read/Write Splitting Plugin: reader connection attempts now rethrow login/authentication failures immediately, readers that already failed in the same call are not retried, and transient topology-probe failures no longer mark hosts globally unavailable ([PR #322](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/322)).

## [2.0.0] - 2026-06-16

### :crab: Breaking Changes
> [!WARNING]\
> 2.0 removes the suggested ClusterId functionality ([PR #290](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/290)).
> #### Suggested ClusterId Functionality
> Prior to this change, the wrapper would generate a unique cluster id based on the connection string and the cluster topology; however, in some cases (such as custom endpoints, IP addresses, and CNAME aliases), the wrapper would generate an incorrect identifier. This change was needed to prevent applications with several clusters from accidentally relying on incorrect topology during failover, which could result in the wrapper failing to complete failover successfully. The `ClusterId` parameter now defaults to `1`, so connections that do not specify a `ClusterId` share a single topology cache.
> #### Migration
> | Number of Database Clusters in Use | Requires Changes | Action Items                                                                                                                                                                                              |
> |------------------------------------|------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
> | Single database cluster            | No               | No changes required.                                                                                                                                                                                       |
> | Multiple database clusters         | Yes              | Review all connection strings and add the mandatory `ClusterId` parameter. See the [ClusterId documentation](./docs/using-the-dotnet-driver/ClusterId.md) for configuration guidance.                      |

> [!WARNING]\
> This breaking change only impacts customers implementing their own custom plugins. Otherwise no changes are required. 2.0 removes aliases from `HostSpec` and related APIs ([PR #302](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/302)).
> #### Alias Removal
> - Removed aliases from `HostSpec`.
> - Removed `IPluginService.FillAliasesAsync()`; use `IPluginService.IdentifyConnectionAsync()` instead.
> - Changed `IPluginService.SetAvailability()` signature to accept a `HostSpec` instead of a collection of host aliases.
> - Added `IPluginService.RoutedHostSpec` to record connection routing events and use it for the current connection info.
>
> If you have custom plugins that use `FillAliasesAsync()` or rely on `HostSpec` aliases, update them to use `IdentifyConnectionAsync()` and the new `RoutedHostSpec` property.

### :magic_wand: Added
- Support for [Amazon Aurora Global Databases](./docs/using-the-dotnet-driver/GlobalDatabases.md), including multi-region topology awareness and global writer cluster endpoint recognition ([PR #290](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/290)).
- The [Global Database Failover Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheGdbFailoverPlugin.md) (`gdbFailover`), introducing home-region awareness and configurable failover logic for in-home and out-of-home scenarios ([PR #292](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/292)).
- The [Global Database Read/Write Splitting Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheGdbReadWriteSplittingPlugin.md) (`gdbReadWriteSplitting`), introducing home-region restrictions and optional global write forwarding for read/write splitting connections ([PR #293](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/293)).
- IAM and federated (ADFS/Okta) authentication support for Aurora Global Database endpoints, resolving the region via the `DescribeGlobalClusters` RDS API ([PR #297](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/297)).
- Telemetry for the Global Database and Blue/Green plugins ([PR #303](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/303)).
- Automatically trigger writer failover when connections are incorrectly established as read-only connections ([PR #306](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/306)).
- Documentation:
  - [ClusterId](./docs/using-the-dotnet-driver/ClusterId.md), [Aurora Global Databases](./docs/using-the-dotnet-driver/GlobalDatabases.md), and the GDB plugins ([PR #300](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/300)).
  - [Database Dialects](./docs/using-the-dotnet-driver/DatabaseDialects.md) and [Target Connection Dialects](./docs/using-the-dotnet-driver/TargetConnectionDialects.md) ([PR #304](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/304)).

## [1.2.0] - 2026-06-02

### :magic_wand: Added
- The [Blue/Green Deployment Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheBlueGreenPlugin.md) ([PR #244](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/244)).
- The [Aurora Connection Tracker Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheAuroraConnectionTrackerPlugin.md) ([PR #250](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/250)).
- [Telemetry](./docs/using-the-dotnet-driver/Telemetry.md) support for traces and metrics, with OTLP and AWS X-Ray backends ([PR #291](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/291)).
- [Entity Framework Core support for PostgreSQL](./AwsWrapperDataProvider.EntityFrameworkCore.PostgreSQL/README.md) ([PR #280](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/280)).

### :warning: Deprecated
- The MySQL Entity Framework Core extension method `UseAwsWrapper` has been renamed to `UseAwsWrapperMySql`. The original name is still available but is marked `[Obsolete]` and will be removed in a future major version. Update existing call sites to `UseAwsWrapperMySql` to silence the deprecation warning ([PR #280](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/280)).

### :bug: Fixed
- Entity Framework Core + Pomelo + MySqlConnector connection string handling: wrapper-only properties (e.g. `Plugins=`) are now filtered case-insensitively before being passed to the target driver, and required Pomelo options (`AllowUserVariables=true`, `UseAffectedRows=false`) are enforced on the wrapper connection string ([Issue #268](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/issues/268), [PR #272](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/272)).

## [1.1.0] - 2026-03-24

### :magic_wand: Added
- The [Custom Endpoint Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheCustomEndpointPlugin.md) ([PR #230](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/230)).
- The [Read/Write Splitting Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheReadWriteSplittingPlugin.md) ([Issue #179](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/issues/179), [PR #210](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/210)).
- The [Limitless Connection Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheLimitlessConnectionPlugin.md) for AWS RDS Limitless router balancing ([Issue #185](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/issues/185), [PR #208](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/208)).
- Support for custom endpoint and custom secret data formats in the [AWS Secrets Manager Authentication Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheAwsSecretsManagerPlugin.md) ([Issue #193](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/issues/193), [PR #209](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/209)).
- IWrapper interface to expose the underlying wrapped connection instance ([Issue #234](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/issues/234), [PR #238](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/238)).
- Support for [custom logger providers](./docs/using-the-dotnet-driver/UsingTheDotNetDataProviderDriver.md#logging) ([PR #165](https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/pull/165)).

## [1.0.1] - 2025-11-07

### :bug: Fixed
- AWS.AdvancedDotnetDataProviderWrapper.Dialect.MySqlClient depends on AWS.AdvancedDotnetDataProviderWrapper.Dialect.Npgsql

## [1.0.0] - 2025-11-06
The AWS Advanced .NET Data Provider Wrapper is complementary to existing .NET database drivers and aims to extend their functionality to enable applications to take full advantage of the features of clustered databases such as Amazon Aurora. The AWS Advanced .NET Data Provider Wrapper does not connect directly to any database, but enables support of AWS and Aurora functionalities on top of an underlying .NET driver of the user's choice.

### :magic_wand: Added
- Support for PostgreSQL and MySql
- Support for Entity Framework on [MySQL](./docs/using-the-dotnet-driver/UsingEntityFrameworkIntegration.md)
- Support for [NHibernate](./AwsWrapperDataProvider.NHibernate/README.md)
- The [Aurora Initial Connection Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheAuroraInitialConnectionStrategyPlugin.md)
- The [Failover Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheFailoverPlugin.md)
- The [Host Monitoring Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheHostMonitoringPlugin.md)
- The [AWS IAM Authentication Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheIamAuthenticationPlugin.md)
- The [AWS Secrets Manager Authentication Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheAwsSecretsManagerPlugin.md)
- The [AWS Okta Authentication Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheFederatedAuthenticationPlugin.md)
- The [AWS Federated Authentication Plugin](./docs/using-the-dotnet-driver/using-plugins/UsingTheOktaAuthenticationPlugin.md)


[1.0.0]: https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/releases/tag/1.0.0
[1.0.1]: https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/compare/1.0.0...1.0.1
[1.1.0]: https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/compare/1.0.1...1.1.0
[1.2.0]: https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/compare/1.1.0...1.2.0
[2.0.0]: https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/compare/1.2.0...2.0.0
[2.1.0]: https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/compare/2.0.0...2.1.0
[2.2.0]: https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/compare/2.1.0...2.2.0
[3.0.0]: https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/compare/2.2.0...3.0.0
[3.1.0]: https://github.com/aws/aws-advanced-dotnet-data-provider-wrapper/compare/3.0.0...3.1.0
