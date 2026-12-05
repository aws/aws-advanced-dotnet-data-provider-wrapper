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

using AwsWrapperDataProvider.Dialect.MySqlClient;
using AwsWrapperDataProvider.Dialect.Npgsql;
using AwsWrapperDataProvider.Driver;
using AwsWrapperDataProvider.Driver.ConnectionProviders;
using AwsWrapperDataProvider.Driver.Plugins;
using AwsWrapperDataProvider.Driver.Plugins.AuroraConnectionTracker;
using AwsWrapperDataProvider.Driver.Plugins.AuroraInitialConnectionStrategy;
using AwsWrapperDataProvider.Driver.Plugins.ConnectionLifetime;
using AwsWrapperDataProvider.Driver.Plugins.ConnectTime;
using AwsWrapperDataProvider.Driver.Plugins.Efm;
using AwsWrapperDataProvider.Driver.Plugins.ExecutionTime;
using AwsWrapperDataProvider.Driver.Plugins.Failover;
using AwsWrapperDataProvider.Driver.TargetConnectionDialects;
using AwsWrapperDataProvider.Driver.Utils;
using AwsWrapperDataProvider.Driver.Utils.Telemetry;
using AwsWrapperDataProvider.Plugin.FederatedAuth.FederatedAuth;
using AwsWrapperDataProvider.Plugin.Iam.Iam;
using AwsWrapperDataProvider.Plugin.KmsEncryption.KmsEncryption;
using AwsWrapperDataProvider.Plugin.SecretsManager.SecretsManager;
using AwsWrapperDataProvider.Tests.Driver.Plugins.KmsEncryption;
using Moq;

namespace AwsWrapperDataProvider.Tests.Driver.Plugins;

public class ConnectionPluginChainBuilderTests
{
    private readonly Mock<IPluginService> pluginServiceMock = new();
    private readonly Mock<IConnectionProvider> connectionProviderMock = new();
    private readonly Mock<ITargetConnectionDialect> dialectMock = new();

    public ConnectionPluginChainBuilderTests()
    {
        this.pluginServiceMock.Setup(ps => ps.TargetConnectionDialect).Returns(new NpgsqlDialect());

        // FailoverPlugin (and other plugins the chain builder might construct)
        // read TelemetryFactory from the plugin service in their constructors
        // to create telemetry counters. Using the null factory singleton so
        // all created instruments are no-ops in these chain-building tests.
        this.pluginServiceMock.Setup(ps => ps.TelemetryFactory).Returns(NullTelemetryFactory.Instance);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestSortPlugins()
    {
        Dictionary<string, string> props = new() { { PropertyDefinition.Plugins.Name, "efm,failover" } };
        ConnectionPluginChainBuilder pluginChainBuilder = new();

        IList<IConnectionPlugin> plugins = pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            props,
            null);

        Assert.NotNull(plugins);
        Assert.Equal(3, plugins.Count);
        Assert.IsType<FailoverPlugin>(plugins[0]);
        Assert.IsType<HostMonitoringPlugin>(plugins[1]);
        Assert.IsType<DefaultConnectionPlugin>(plugins[2]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestGetAllPlugins()
    {
        // Loading Aws Authentication Plugins to Plugin Chain.
        ConnectionPluginChainBuilder.RegisterPluginFactory<IamAuthPluginFactory>(PluginCodes.Iam);
        ConnectionPluginChainBuilder.RegisterPluginFactory<FederatedAuthPluginFactory>(PluginCodes.FederatedAuth);
        ConnectionPluginChainBuilder.RegisterPluginFactory<OktaAuthPluginFactory>(PluginCodes.Okta);
        ConnectionPluginChainBuilder.RegisterPluginFactory<SecretsManagerAuthPluginFactory>(PluginCodes.SecretsManager);

        string allPluginCodes = string.Join(
            ",",
            PluginCodes.ExecutionTime,
            PluginCodes.AuroraConnectionTracker,
            PluginCodes.Failover,
            PluginCodes.HostMonitoring,
            PluginCodes.Iam,
            PluginCodes.InitialConnection,
            PluginCodes.FederatedAuth,
            PluginCodes.Okta);
        Dictionary<string, string> props = new() { { PropertyDefinition.Plugins.Name, allPluginCodes } };
        ConnectionPluginChainBuilder pluginChainBuilder = new();

        IList<IConnectionPlugin> plugins = pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            props,
            null);

        Assert.NotNull(plugins);
        Assert.Equal(9, plugins.Count);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestKmsEncryptionPluginIsSortedAfterAuthPlugins()
    {
        ConnectionPluginChainBuilder.RegisterPluginFactory<IamAuthPluginFactory>(PluginCodes.Iam);

        // The production KmsEncryptionPluginFactory refuses to build until metadata lookup and key
        // management exist, so this test supplies a factory that can produce an instance. Only the
        // ordering is under test here.
        ConnectionPluginChainBuilder.RegisterPluginFactory<TestKmsEncryptionPluginFactory>(PluginCodes.KmsEncryption);

        // Deliberately listed before "iam" to prove the weight, not the input order, decides the
        // position: encryption must run after the auth plugins have resolved credentials.
        Dictionary<string, string> props = new()
        {
            { PropertyDefinition.Plugins.Name, $"{PluginCodes.KmsEncryption},{PluginCodes.Iam}" },
        };
        ConnectionPluginChainBuilder pluginChainBuilder = new();

        IList<IConnectionPlugin> plugins = pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            props,
            null);

        Assert.NotNull(plugins);
        Assert.Equal(3, plugins.Count);
        Assert.IsType<IamAuthPlugin>(plugins[0]);
        Assert.IsType<KmsEncryptionPlugin>(plugins[1]);
        Assert.IsType<DefaultConnectionPlugin>(plugins[2]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestPreservePluginOrder()
    {
        Dictionary<string, string> props = new()
        {
            { PropertyDefinition.Plugins.Name, "efm,failover" },
            { PropertyDefinition.AutoSortPluginOrder.Name, "false" },
        };
        ConnectionPluginChainBuilder pluginChainBuilder = new();

        IList<IConnectionPlugin> plugins = pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            props,
            null);

        Assert.NotNull(plugins);
        Assert.Equal(3, plugins.Count);
        Assert.IsType<HostMonitoringPlugin>(plugins[0]);
        Assert.IsType<FailoverPlugin>(plugins[1]);
        Assert.IsType<DefaultConnectionPlugin>(plugins[2]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestPluginCodesWithSpaces()
    {
        Dictionary<string, string> props = new() { { PropertyDefinition.Plugins.Name, " efm ,  failover " } };
        ConnectionPluginChainBuilder pluginChainBuilder = new();

        IList<IConnectionPlugin> plugins = pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            props,
            null);

        Assert.NotNull(plugins);
        Assert.Equal(3, plugins.Count);
        Assert.IsType<FailoverPlugin>(plugins[0]);
        Assert.IsType<HostMonitoringPlugin>(plugins[1]);
        Assert.IsType<DefaultConnectionPlugin>(plugins[2]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestPluginCodesWithCommasAndSpaces()
    {
        Dictionary<string, string> props = new() { { PropertyDefinition.Plugins.Name, " efm , ,,failover" } };
        ConnectionPluginChainBuilder pluginChainBuilder = new();

        IList<IConnectionPlugin> plugins = pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            props,
            null);

        Assert.NotNull(plugins);
        Assert.Equal(3, plugins.Count);
        Assert.IsType<FailoverPlugin>(plugins[0]);
        Assert.IsType<HostMonitoringPlugin>(plugins[1]);
        Assert.IsType<DefaultConnectionPlugin>(plugins[2]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestDefaultPluginCodes()
    {
        ConnectionPluginChainBuilder pluginChainBuilder = new();

        IList<IConnectionPlugin> plugins = pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            [],
            null);

        Assert.NotNull(plugins);
        Assert.Equal(5, plugins.Count);
        Assert.IsType<AuroraInitialConnectionStrategyPlugin>(plugins[0]);
        Assert.IsType<AuroraConnectionTrackerPlugin>(plugins[1]);
        Assert.IsType<FailoverPlugin>(plugins[2]);
        Assert.IsType<HostMonitoringPlugin>(plugins[3]);
        Assert.IsType<DefaultConnectionPlugin>(plugins[4]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestEmptyPlugins()
    {
        Dictionary<string, string> props = new() { { PropertyDefinition.Plugins.Name, string.Empty } };
        ConnectionPluginChainBuilder pluginChainBuilder = new();

        IList<IConnectionPlugin> plugins = pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            props,
            null);

        Assert.NotNull(plugins);
        Assert.Single(plugins);
        Assert.IsType<DefaultConnectionPlugin>(plugins[0]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestUnknownPlugin()
    {
        Dictionary<string, string> props = new() { { PropertyDefinition.Plugins.Name, "unknown" } };
        ConnectionPluginChainBuilder pluginChainBuilder = new();

        Assert.Throws<Exception>(() => pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            props,
            null));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestMysqlDefaultPluginsCodes()
    {
        MySqlClientDialect mySqlClientDialect = new();
        this.pluginServiceMock.Setup(ps => ps.TargetConnectionDialect).Returns(mySqlClientDialect);

        ConnectionPluginChainBuilder pluginChainBuilder = new();

        IList<IConnectionPlugin> plugins = pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            [],
            null);

        Assert.NotNull(plugins);
        Assert.Equal(4, plugins.Count);
        Assert.IsType<AuroraInitialConnectionStrategyPlugin>(plugins[0]);
        Assert.IsType<AuroraConnectionTrackerPlugin>(plugins[1]);
        Assert.IsType<FailoverPlugin>(plugins[2]);
        Assert.IsType<DefaultConnectionPlugin>(plugins[3]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestMysqlPluginsCodesContainsEFM()
    {
        MySqlClientDialect mySqlClientDialect = new();
        this.pluginServiceMock.Setup(ps => ps.TargetConnectionDialect).Returns(mySqlClientDialect);

        Dictionary<string, string> props = new()
        {
            { PropertyDefinition.Plugins.Name, "efm,failover" },
            { PropertyDefinition.AutoSortPluginOrder.Name, "false" },
        };

        ConnectionPluginChainBuilder pluginChainBuilder = new();

        var exception = Assert.Throws<InvalidOperationException>(() =>
            pluginChainBuilder.GetPlugins(
                ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
                this.connectionProviderMock.Object,
                null,
                props,
                null));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestConnectionLifetimePluginIsSortedFirst()
    {
        Dictionary<string, string> props = new()
        {
            { PropertyDefinition.Plugins.Name, $"{PluginCodes.Failover},{PluginCodes.ExecutionTime},{PluginCodes.ConnectionLifetime}" },
            { PropertyDefinition.ConnectionLifetimeMs.Name, "300000" },
        };
        ConnectionPluginChainBuilder pluginChainBuilder = new();

        IList<IConnectionPlugin> plugins = pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            props,
            null);

        Assert.NotNull(plugins);
        Assert.Equal(4, plugins.Count);
        Assert.IsType<ConnectionLifetimePlugin>(plugins[0]);
        Assert.IsType<FailoverPlugin>(plugins[1]);
        Assert.IsType<ExecutionTimePlugin>(plugins[2]);
        Assert.IsType<DefaultConnectionPlugin>(plugins[3]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestConnectionLifetimePluginHasLowestWeight()
    {
        int lifetimeWeight = ConnectionPluginChainBuilder.PluginWeights[PluginCodes.ConnectionLifetime];
        IEnumerable<KeyValuePair<string, int>> otherFixedWeights = ConnectionPluginChainBuilder.PluginWeights
            .Where(entry => entry.Key != PluginCodes.ConnectionLifetime
                && entry.Value != ConnectionPluginChainBuilder.WeightRelativeToPriorPlugin);

        Assert.NotEmpty(otherFixedWeights);
        Assert.All(otherFixedWeights, entry => Assert.True(
            lifetimeWeight < entry.Value,
            $"{PluginCodes.ConnectionLifetime} ({lifetimeWeight}) must be lighter than {entry.Key} ({entry.Value})."));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void TestPluginCodesWithTwoRelativeWeight()
    {
        Dictionary<string, string> props = new() { { PropertyDefinition.Plugins.Name, "connectTime,executionTime" } };
        ConnectionPluginChainBuilder pluginChainBuilder = new();

        IList<IConnectionPlugin> plugins = pluginChainBuilder.GetPlugins(
            ServiceUtility.CreateMonitorContainer(null, this.pluginServiceMock.Object, []),
            this.connectionProviderMock.Object,
            null,
            props,
            null);

        Assert.NotNull(plugins);
        Assert.Equal(3, plugins.Count);
        Assert.IsType<ConnectTimePlugin>(plugins[0]);
        Assert.IsType<ExecutionTimePlugin>(plugins[1]);
        Assert.IsType<DefaultConnectionPlugin>(plugins[2]);
    }
}
