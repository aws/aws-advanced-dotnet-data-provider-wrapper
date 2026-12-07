// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License").
// You may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using System.Data;
using System.Data.Common;
using AwsWrapperDataProvider.Driver.Plugins;
using AwsWrapperDataProvider.Driver.Plugins.ConnectionLifetime.Exceptions;
using AwsWrapperDataProvider.Tests.Container.Utils;

namespace AwsWrapperDataProvider.Tests;

public class ConnectionLifetimeConnectivityTests : IntegrationTestBase
{
    private const int LifetimeMs = 1000;
    private static readonly TimeSpan PastLifetime = TimeSpan.FromMilliseconds(LifetimeMs * 2);

    private readonly ITestOutputHelper logger;

    public ConnectionLifetimeConnectivityTests(ITestOutputHelper output)
    {
        this.logger = output;
    }

    /// <summary>
    /// An expired connection is replaced with a new physical connection, the pending call is refused with
    /// <see cref="ConnectionLifetimeSuccessException"/>, and the retried call runs on the replacement.
    /// </summary>
    /// <param name="async">True if testing async calls, false if testing sync calls.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous unit test.</returns>
    [Theory(Timeout = 5 * 60 * 1000)]
    [InlineData(true)]
    [InlineData(false)]
    [Trait("Category", "Integration")]
    [Trait("Database", "mysql")]
    [Trait("Database", "pg")]
    [Trait("Engine", "aurora")]
    [Trait("Engine", "multi-az-cluster")]
    [Trait("Engine", "multi-az-instance")]
    public async Task Reconnect_AfterLifetime_ReplacesPhysicalConnection(bool async)
    {
        using AwsWrapperConnection connection = AuroraUtils.CreateAwsWrapperConnection(Engine, GetConnectionString(Endpoint, Port, "reconnect"));
        await AuroraUtils.OpenDbConnection(connection, async);
        string initialSessionId = await QuerySessionId(connection, async);

        await Task.Delay(PastLifetime, TestContext.Current.CancellationToken);

        await Assert.ThrowsAsync<ConnectionLifetimeSuccessException>(() => QuerySessionId(connection, async));
        Assert.Equal(ConnectionState.Open, connection.State);

        string replacementSessionId = await QuerySessionId(connection, async);
        this.logger.WriteLine($"Session before reconnect: {initialSessionId}, after: {replacementSessionId}");
        Assert.NotEqual(initialSessionId, replacementSessionId);
    }

    /// <summary>
    /// An expired connection is closed, every later call is refused with
    /// <see cref="ConnectionLifetimeExpiredException"/>, and closing and reopening the wrapper connection recovers.
    /// </summary>
    /// <param name="async">True if testing async calls, false if testing sync calls.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous unit test.</returns>
    [Theory(Timeout = 5 * 60 * 1000)]
    [InlineData(true)]
    [InlineData(false)]
    [Trait("Category", "Integration")]
    [Trait("Database", "mysql")]
    [Trait("Database", "pg")]
    [Trait("Engine", "aurora")]
    [Trait("Engine", "multi-az-cluster")]
    [Trait("Engine", "multi-az-instance")]
    public async Task Close_AfterLifetime_ClosesConnectionUntilReopened(bool async)
    {
        using AwsWrapperConnection connection = AuroraUtils.CreateAwsWrapperConnection(Engine, GetConnectionString(Endpoint, Port, "close"));
        await AuroraUtils.OpenDbConnection(connection, async);
        string initialSessionId = await QuerySessionId(connection, async);

        await Task.Delay(PastLifetime, TestContext.Current.CancellationToken);

        await Assert.ThrowsAsync<ConnectionLifetimeExpiredException>(() => QuerySessionId(connection, async));
        Assert.Equal(ConnectionState.Closed, connection.State);
        await Assert.ThrowsAsync<ConnectionLifetimeExpiredException>(() => QuerySessionId(connection, async));

        connection.Close();
        await AuroraUtils.OpenDbConnection(connection, async);
        Assert.NotEqual(initialSessionId, await QuerySessionId(connection, async));
    }

    /// <summary>
    /// The action waits for an open transaction to end, so the transaction commits on the connection it
    /// started on, and the first call after the commit reconnects.
    /// </summary>
    /// <param name="async">True if testing async calls, false if testing sync calls.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous unit test.</returns>
    [Theory(Timeout = 5 * 60 * 1000)]
    [InlineData(true)]
    [InlineData(false)]
    [Trait("Category", "Integration")]
    [Trait("Database", "mysql")]
    [Trait("Database", "pg")]
    [Trait("Engine", "aurora")]
    [Trait("Engine", "multi-az-cluster")]
    [Trait("Engine", "multi-az-instance")]
    public async Task Reconnect_DuringTransaction_DefersUntilTransactionEnds(bool async)
    {
        using AwsWrapperConnection connection = AuroraUtils.CreateAwsWrapperConnection(Engine, GetConnectionString(Endpoint, Port, "reconnect"));
        await AuroraUtils.OpenDbConnection(connection, async);

        await using (var transaction = async
            ? await connection.BeginTransactionAsync(TestContext.Current.CancellationToken)
            : connection.BeginTransaction())
        {
            string transactionSessionId = await QuerySessionId(connection, async, transaction);

            await Task.Delay(PastLifetime, TestContext.Current.CancellationToken);

            Assert.Equal(transactionSessionId, await QuerySessionId(connection, async, transaction));
            if (async)
            {
                await transaction.CommitAsync(TestContext.Current.CancellationToken);
            }
            else
            {
                transaction.Commit();
            }
        }

        await Assert.ThrowsAsync<ConnectionLifetimeSuccessException>(() => QuerySessionId(connection, async));
        Assert.NotNull(await QuerySessionId(connection, async));
    }

    /// <summary>
    /// While the host is unreachable every call fails with <see cref="ConnectionLifetimeFailedException"/> and
    /// the expired connection is never used. Once the host is reachable again the next call reconnects.
    /// </summary>
    /// <param name="async">True if testing async calls, false if testing sync calls.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous unit test.</returns>
    [Theory(Timeout = 5 * 60 * 1000)]
    [InlineData(true)]
    [InlineData(false)]
    [Trait("Category", "Integration")]
    [Trait("Database", "mysql")]
    [Trait("Database", "pg")]
    [Trait("Engine", "aurora")]
    [Trait("Engine", "multi-az-cluster")]
    public async Task Reconnect_HostUnreachable_RetriesUntilHostReturns(bool async)
    {
        Assert.SkipUnless(
            TestEnvironment.Env.Info.Request.Features.Contains(TestEnvironmentFeatures.NETWORK_OUTAGES_ENABLED),
            "Skipping test because NETWORK_OUTAGES_ENABLED feature is not enabled in the test environment.");

        var instanceInfo = ProxyDatabaseInfo!.Instances.First();
        var connectionString = GetConnectionString(instanceInfo.Host, instanceInfo.Port, "reconnect");
        connectionString += $"; ClusterInstanceHostPattern=?.{ProxyDatabaseInfo!.InstanceEndpointSuffix}:{ProxyDatabaseInfo!.InstanceEndpointPort}";

        using AwsWrapperConnection connection = AuroraUtils.CreateAwsWrapperConnection(Engine, connectionString);
        await AuroraUtils.OpenDbConnection(connection, async);
        await QuerySessionId(connection, async);

        await Task.Delay(PastLifetime, TestContext.Current.CancellationToken);

        await ProxyHelper.DisableConnectivityAsync(instanceInfo.InstanceId);
        try
        {
            await Assert.ThrowsAsync<ConnectionLifetimeFailedException>(() => QuerySessionId(connection, async));
            await Assert.ThrowsAsync<ConnectionLifetimeFailedException>(() => QuerySessionId(connection, async));
        }
        finally
        {
            await ProxyHelper.EnableConnectivityAsync(instanceInfo.InstanceId);
        }

        await Assert.ThrowsAsync<ConnectionLifetimeSuccessException>(() => QuerySessionId(connection, async));
        Assert.NotNull(await QuerySessionId(connection, async));
    }

    // Pooling is off so that a replacement is a new server session rather than a pooled one, which lets the
    // session id show whether the physical connection changed.
    private static string GetConnectionString(string host, int port, string action)
    {
        return ConnectionStringHelper.GetUrl(
            Engine,
            host,
            port,
            Username,
            Password,
            DefaultDbName,
            10,
            5,
            PluginCodes.ConnectionLifetime,
            enablePooling: false)
            + $"; ConnectionLifetimeMs={LifetimeMs}; ConnectionLifetimeAction={action}";
    }

    private static Task<string> QuerySessionId(AwsWrapperConnection connection, bool async, DbTransaction? transaction = null)
    {
        string sql = IsMySqlFamily ? "SELECT CONNECTION_ID()" : "SELECT pg_backend_pid()";
        return AuroraUtils.ExecuteQuery(connection, sql, async, transaction);
    }
}
