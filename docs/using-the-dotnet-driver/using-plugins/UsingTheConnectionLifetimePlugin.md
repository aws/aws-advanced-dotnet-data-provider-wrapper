# Connection Lifetime Plugin

The connection lifetime plugin limits how long the AWS Advanced .NET Data Provider Wrapper keeps using one physical database connection. When an expired connection is about to make a network-bound call, the plugin either closes the connection or reconnects to the host originally supplied in the connection string.

## Loading the Connection Lifetime Plugin

The connection lifetime plugin is not loaded by default. To load the plugin, include the plugin code `connectionLifetime` in the [`Plugins`](../UsingTheDotNetDataProviderDriver.md#connection-plugin-manager-parameters) connection parameter and set the required `ConnectionLifetimeMs` parameter.

```dotnet
var connectionString = "Host=my-cluster.cluster-xyz.us-east-1.rds.amazonaws.com;" +
    "Database=myapp;Username=admin;Password=pwd;" +
    "Plugins=connectionLifetime,initialConnection,failover,efm;" +
    "ConnectionLifetimeMs=300000";

using var connection = new AwsWrapperConnection(connectionString);
```

Unless `AutoSortPluginOrder` is set to `false`, the Connection Lifetime Plugin automatically runs before every other plugin. The exceptions are `executionTime` and `connectTime`, which have no fixed position and stay directly after the plugin listed before them, so one listed first in `Plugins` also stays first.

## Connection Lifetime Parameters

| Parameter                  | Value   | Required | Description                                                                                                         | Default Value |
|----------------------------|---------|----------|---------------------------------------------------------------------------------------------------------------------|---------------|
| `ConnectionLifetimeMs`     | Integer | Yes      | Maximum physical connection lifetime in milliseconds. The value must be at least `1`.                               | None          |
| `ConnectionLifetimeAction` | String  | No       | Action taken after expiration. Accepted values are `reconnect` and `close`, ignoring letter case and surrounding spaces. | `reconnect`   |

A missing or invalid `ConnectionLifetimeMs`, or a `ConnectionLifetimeAction` other than `reconnect` or `close`, causes an `ArgumentException` when the connection is created.

## Expiration Checks

The lifetime starts when the wrapper opens a physical connection. A physical connection that another plugin installs without opening it through the plugin chain starts its lifetime the first time the plugin sees it. A connection is expired when its elapsed lifetime is greater than or equal to `ConnectionLifetimeMs`, so a connection with a lifetime of 1000 ms is expired at exactly 1000 ms.

The plugin checks the lifetime immediately before these network-bound calls, including their asynchronous forms:

- `DbCommand.ExecuteNonQuery`, `ExecuteReader` and `ExecuteScalar`
- `DbBatch.ExecuteNonQuery`, `ExecuteReader` and `ExecuteScalar`
- `DbConnection.BeginTransaction`
- `DbTransaction.Commit` and `Rollback`

There is no background timer, so an expired connection stays open until the next of these calls. The configured action then runs instead of the pending call, which is not executed.

These calls do not trigger an expiration action:

- `DbDataReader.Read` and `NextResult`, as described in [Transactions and Open Data Readers](#transactions-and-open-data-readers)
- Lifecycle and local calls such as `Close`, `Dispose`, `ChangeDatabase`, `GetSchema` and `CreateCommand`
- Any call on a wrapper connection that the application has closed, because the plugin does not reopen it and the target driver reports the closed state as usual

The plugin applies only to the connection used by the application. Internal connections opened by other plugins, such as monitoring or topology connections, have their own lifecycle and are not tracked.

## Close Action

With `ConnectionLifetimeAction=close`, the plugin closes the current physical connection and throws `ConnectionLifetimeExpiredException`. If closing the physical connection fails, the close failure is available as the `InnerException`.

Every later network-bound call on the wrapper connection throws the same exception until the application calls `Close` and then `Open` or `OpenAsync` again, which creates a new physical connection with a new lifetime.

## Reconnect Action

With the default `ConnectionLifetimeAction=reconnect`, the plugin opens a replacement physical connection to the host and port given in the connection string. It does not use a host selected later by routing, read/write splitting or failover. The wrapper installs the replacement in the existing `AwsWrapperConnection` and resets the lifetime only after installation succeeds.

After a successful reconnect, the plugin throws `ConnectionLifetimeSuccessException`. The application must handle the exception, restore any session state it set on the previous connection, and retry the operation when appropriate.

Commands and batches created from the wrapper connection follow the replacement connection. Dispose every data reader before the next command runs: a reader that is still open when the plugin reconnects blocks its command from moving to the replacement, and the reconnect then fails as a partial installation.

If opening or installing the replacement fails, the plugin throws `ConnectionLifetimeFailedException` with the reconnect failure as the `InnerException`. The previous physical connection stays current and the lifetime is not reset, so the next network-bound call tries to reconnect again. The plugin never runs a call on the expired connection, so every network-bound call fails until a reconnect succeeds; to stop retrying, call `Close` and then `Open` or `OpenAsync`. If the replacement was installed only partially, the plugin closes both connections and later calls throw `ConnectionLifetimeExpiredException`, as with the close action.

If another plugin switches the physical connection, for example after failover, the plugin tracks the new connection separately. A host change on the same physical connection does not reset its lifetime.

## Transactions and Open Data Readers

Neither action runs while a transaction started through `BeginTransaction` is active. If the lifetime expires during a transaction, network-bound calls continue on the current physical connection, so the application can still commit or roll back. Deferral does not extend or reset the lifetime, and the first network-bound call after the transaction ends that is not a data reader call runs the configured action.

The plugin tracks only transactions started through `BeginTransaction`. A transaction started with SQL, such as `BEGIN` or `START TRANSACTION`, is not detected, so an expiration action can close or replace the connection in the middle of it.

An open data reader belongs to the physical connection it was opened on, so `Read` and `NextResult` keep running on that connection and the application can finish reading its rows. The action runs on the next command, batch or transaction call.

## Aurora DB Cluster Group Routing Endpoints

The routing layer behind a [database cluster group for Aurora](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups.html) routing endpoint closes every client connection 12 hours after it opened, even a connection in steady use.
A connection stays on the router it opened on, so only new connections reach routers that the routing layer adds as it scales.
AWS recommends retiring connections well before the 12-hour limit, for example after 30 minutes, so that they pick up changes in the routing layer and in the member clusters. See [Managing connections](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups-connection-management.html).

Set `ConnectionLifetimeMs` below that limit, and set `Plugins` explicitly, because the default plugins are not compatible with the routing endpoint:

```dotnet
var connectionString = "Host=<cluster-group-name>.rw-<XYZ>.db-cluster-group.<region>.rds.amazonaws.com;" +
    "Database=myapp;Username=<username>;Password=<password>;" +
    "Plugins=connectionLifetime;" +
    "ConnectionLifetimeMs=1800000;" +
    "Connection Lifetime=1800";
```

The target driver pools server sessions by default, so also set the target driver's `Connection Lifetime` option, in seconds, as described in [Target Driver Connection Pooling](#target-driver-connection-pooling).
The plugin applies the same lifetime to every connection and adds no jitter, so connections opened together expire together. Stagger them when many open at once, because the routing layer can reject bursts of new connections.

`Npgsql` and `MySql.Data` fail against the routing endpoint with or without the wrapper. See [Known Limitations](../../README.md#aurora-data-groups-and-db-cluster-groups) for the workarounds and the incompatible plugins.

## Using the Plugin With Read/Write Splitting

The Read/Write Splitting Plugin opens a new physical connection each time it switches between the writer and a reader, so each switch starts a new lifetime. A reconnect goes to the host in the connection string, not to the reader that read/write splitting selected, so after a `ConnectionLifetimeSuccessException` the application is connected to that host even if it was on a reader before.

## Connection Lifetime Errors

| Error                                | Connection usable afterwards | SqlState | What to do                                                                                                                                                                                  |
|--------------------------------------|------------------------------|----------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `ConnectionLifetimeSuccessException` | Yes                          | `08S02`  | Restore any session state set on the previous connection, then retry the call that threw.                                                                                                   |
| `ConnectionLifetimeFailedException`  | Not always                   | `08001`  | Inspect the `InnerException`, then retry later or call `Close` and then `Open` or `OpenAsync`. The expired connection stays current but is never used, and the next network-bound call retries the reconnect. After a partial installation, later calls throw `ConnectionLifetimeExpiredException`. |
| `ConnectionLifetimeExpiredException` | No                           | `08003`  | Call `Close` and then `Open` or `OpenAsync` to get a new physical connection.                                                                                                               |

All three exceptions derive from the abstract `ConnectionLifetimeException`, which derives from `DbException`, so a single `catch (ConnectionLifetimeException)` handles every outcome. `ConnectionLifetimeSuccessException` does not derive from `FailoverSuccessException`, so retry code that already handles failover must catch both.

## Target Driver Connection Pooling

The wrapper has no connection pool of its own. The plugin measures the lifetime of the target driver connection object that the wrapper opens. When the target driver pools connections, which is the default for `Npgsql`, `MySqlConnector` and `MySql.Data`, closing that object returns the underlying server session to the driver's pool instead of ending it, and opening a replacement may reuse a pooled session that was created earlier.

To retire server sessions after a fixed age, combine this plugin with the target driver's own `Connection Lifetime` connection string option, or disable target driver pooling with `Pooling=false`. The target driver's option is separate from `ConnectionLifetimeMs` and is measured in seconds.
