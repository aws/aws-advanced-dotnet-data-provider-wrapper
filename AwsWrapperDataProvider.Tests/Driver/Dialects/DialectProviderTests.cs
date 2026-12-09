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

using System.Data.Common;
using Apps72.Dev.Data.DbMocker;
using AwsWrapperDataProvider.Driver;
using AwsWrapperDataProvider.Driver.Dialects;
using AwsWrapperDataProvider.Driver.Exceptions;
using AwsWrapperDataProvider.Driver.HostInfo;
using AwsWrapperDataProvider.Driver.Utils;
using Moq;
using Npgsql;
using MySqlConnection = MySqlConnector.MySqlConnection;
using MySqlDataMySqlConnection = MySql.Data.MySqlClient.MySqlConnection;

namespace AwsWrapperDataProvider.Tests.Driver.Dialects;

public class DialectProviderTests
{
    private readonly MockDbConnection mockConnection;
    private readonly Mock<PluginService> mockPluginService;
    private readonly DialectProvider dialectProvider;
    private readonly Dictionary<string, string> defaultProps = new()
    {
        // A unique host so every test starts with an endpoint cache miss.
        { PropertyDefinition.Host.Name, $"dialect-test-{Guid.NewGuid():N}.example.com" },
        { PropertyDefinition.TargetConnectionType.Name, typeof(MySqlConnection).AssemblyQualifiedName! },
    };

    public DialectProviderTests()
    {
        this.mockPluginService = new Mock<PluginService>();
        this.mockPluginService.Object.InitialConnectionHostSpec = new HostSpecBuilder().WithHost("anyHost").Build();
        this.dialectProvider = new DialectProvider(this.mockPluginService.Object, this.defaultProps);

        // Like PluginService, guess the dialect from the endpoint before the first UpdateDialectAsync.
        this.dialectProvider.GuessDialect();

        this.mockConnection = new MockDbConnection();
        this.mockConnection.Open();
    }

    public static TheoryData<Dictionary<string, string>, Type> GuessDialectTestData =>
        new()
        {
        {
            new Dictionary<string, string>
            {
                { PropertyDefinition.TargetDialect.Name, typeof(TestCustomDialect).AssemblyQualifiedName! },
            }, typeof(TestCustomDialect)
        },
        {
            new Dictionary<string, string>
        {
            { PropertyDefinition.Host.Name, "192.168.1.1" },
            { PropertyDefinition.TargetConnectionType.Name, typeof(NpgsqlConnection).AssemblyQualifiedName! },
        }, typeof(PgDialect)
        },
        {
            new Dictionary<string, string>
        {
            { PropertyDefinition.Host.Name, "database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com" },
            { PropertyDefinition.TargetConnectionType.Name, typeof(MySqlConnection).AssemblyQualifiedName! },
        }, typeof(AuroraMySqlDialect)
        },
        {
            new Dictionary<string, string>
            {
                { PropertyDefinition.Host.Name, "database-test-name.shardgrp-XYZ.us-east-2.rds.amazonaws.com" },
                { PropertyDefinition.TargetConnectionType.Name, typeof(NpgsqlConnection).AssemblyQualifiedName! },
            }, typeof(AuroraPgDialect)
        },
        {
            new Dictionary<string, string>
            {
                { PropertyDefinition.Host.Name, "group-test-name.rw-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com" },
                { PropertyDefinition.TargetConnectionType.Name, typeof(NpgsqlConnection).AssemblyQualifiedName! },
            }, typeof(AuroraDbClusterGroupPgDialect)
        },
        {
            new Dictionary<string, string>
            {
                { PropertyDefinition.Host.Name, "group-test-name.ro-XYZ.db-cluster-group.us-east-2.rds.amazonaws.com" },
                { PropertyDefinition.TargetConnectionType.Name, typeof(MySqlConnection).AssemblyQualifiedName! },
            }, typeof(AuroraDbClusterGroupMySqlDialect)
        },
        {
            new Dictionary<string, string>
            {
                { PropertyDefinition.Host.Name, "database-test-name.XYZ.data-group.us-east-2.rds.amazonaws.com" },
                { PropertyDefinition.TargetConnectionType.Name, typeof(NpgsqlConnection).AssemblyQualifiedName! },
            }, typeof(RdsPgDialect)
        },
        {
            new Dictionary<string, string>
            {
                { PropertyDefinition.Host.Name, "database-test-name.ro-XYZ.data-group.us-east-2.rds.amazonaws.com" },
                { PropertyDefinition.TargetConnectionType.Name, typeof(MySqlConnection).AssemblyQualifiedName! },
            }, typeof(RdsMySqlDialect)
        },
        {
            new Dictionary<string, string>
            {
                { PropertyDefinition.Host.Name, "some-unknown-host.com" },
                { PropertyDefinition.TargetConnectionType.Name, typeof(MySqlDataMySqlConnection).AssemblyQualifiedName! },
            }, typeof(MySqlDialect)
        },
        {
            new Dictionary<string, string>
        {
            { PropertyDefinition.Host.Name, "some-unknown-host.com" },
            { PropertyDefinition.TargetConnectionType.Name, typeof(DbConnection).AssemblyQualifiedName! },
        }, typeof(UnknownDialect)
        },
        };

    [Theory]
    [Trait("Category", "Unit")]
    [MemberData(nameof(GuessDialectTestData))]
    public void GuessDialectTest<T>(Dictionary<string, string> props, Type dialectType)
    {
        var dialectProvider = new DialectProvider(this.mockPluginService.Object, props);
        var dialect = dialectProvider.GuessDialect();
        Assert.IsType(dialectType, dialect);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void GuessDialect_WithInvalidCustomDialect_ThrowsInvalidOperationException()
    {
        var props = new Dictionary<string, string> { { PropertyDefinition.TargetDialect.Name, "NonExistentType" }, };
        var dialectProvider = new DialectProvider(this.mockPluginService.Object, props);
        Assert.Throws<InvalidOperationException>(() => dialectProvider.GuessDialect());
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_PgToRdsPg()
    {
        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == PgDialect.PGSelect1Query)
            .ReturnsTable(MockTable.WithColumns("?column?").AddRow(1));
        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == RdsPgDialect.ExtensionsSql)
            .ReturnsTable(MockTable.WithColumns("rds_tools", "aurora_stat_utils").AddRow(true, false));
        var initialDialect = new PgDialect();
        var updatedDialect = await this.dialectProvider.UpdateDialectAsync(this.mockConnection, initialDialect);
        Assert.IsType<RdsPgDialect>(updatedDialect);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_WithNoMatchingDialectCandidate_ReturnsOriginalDialect()
    {
        var initialDialectMock = new Mock<IDialect>();
        initialDialectMock.Setup(d => d.DialectUpdateCandidates).Returns(
        [
            typeof(AuroraPgDialect),
            typeof(PgDialect),
        ]);
        initialDialectMock.Setup(d => d.IsDialect(this.mockConnection)).ReturnsAsync(true);
        var updatedDialect = await this.dialectProvider.UpdateDialectAsync(this.mockConnection, initialDialectMock.Object);

        Assert.Same(initialDialectMock.Object, updatedDialect);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_WithUnknownDialect_ThrowsArgumentException()
    {
        var unknownDialect = new UnknownDialect();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            this.dialectProvider.UpdateDialectAsync(this.mockConnection, unknownDialect));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_WithUnknownDialect_ReturnsMysqlDialect()
    {
        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == new MySqlDialect().ServerVersionQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("version_comment", "MySQL Community Server (GPL)"));

        var unknownDialect = new UnknownDialect();

        var updatedDialect = await this.dialectProvider.UpdateDialectAsync(this.mockConnection, unknownDialect);
        Assert.IsType<MySqlDialect>(updatedDialect);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_WithMysqlDialect_ReturnsAuroraMysqlDialect()
    {
        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == new MySqlDialect().ServerVersionQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("version_comment", "Source distribution"));

        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == AuroraMySqlDialect.IsDialectQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("aurora_version", "3.08.2"));

        var mysqlDialect = new MySqlDialect();

        var updatedDialect = await this.dialectProvider.UpdateDialectAsync(this.mockConnection, mysqlDialect);

        Assert.IsType<AuroraMySqlDialect>(updatedDialect);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_CalledTwice_UpdateOnce()
    {
        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == new MySqlDialect().ServerVersionQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("version_comment", "Source distribution"));

        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == AuroraMySqlDialect.IsDialectQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("aurora_version", "3.08.2"));

        var mysqlDialect = new MySqlDialect();

        var updatedDialect = await this.dialectProvider.UpdateDialectAsync(this.mockConnection, mysqlDialect);
        Assert.False(this.dialectProvider.CanUpdate);
        Assert.IsType<AuroraMySqlDialect>(updatedDialect);

        updatedDialect = await this.dialectProvider.UpdateDialectAsync(this.mockConnection, mysqlDialect);
        Assert.IsType<AuroraMySqlDialect>(updatedDialect);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_WithMysqlDialect_ReturnsRdsMysqlDialect()
    {
        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == new MySqlDialect().ServerVersionQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("version_comment", "Source distribution"));

        var mysqlDialect = new MySqlDialect();

        var updatedDialect = await this.dialectProvider.UpdateDialectAsync(this.mockConnection, mysqlDialect);

        Assert.IsType<RdsMySqlDialect>(updatedDialect);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_CannotUpdate_ReturnsSameDialect()
    {
        this.mockConnection.Mocks.WhenAny().ThrowsException(new MockDbException());

        var mysqlDialect = new MySqlDialect();
        var updatedDialect = await this.dialectProvider.UpdateDialectAsync(this.mockConnection, mysqlDialect);
        Assert.IsType<MySqlDialect>(updatedDialect);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_CurrentDialectValid_CachesEndpointDialect()
    {
        string host = $"cache-current-{Guid.NewGuid():N}.example.com";
        var props = new Dictionary<string, string>
        {
            { PropertyDefinition.Host.Name, host },
            { PropertyDefinition.TargetConnectionType.Name, typeof(MySqlConnection).AssemblyQualifiedName! },
        };
        var pluginService = new Mock<PluginService>();
        pluginService.Object.InitialConnectionHostSpec = new HostSpecBuilder().WithHost(host).Build();

        var first = new DialectProvider(pluginService.Object, props);
        first.GuessDialect();

        var confirmed = new TestCustomDialect();
        await first.UpdateDialectAsync(this.mockConnection, confirmed);

        var second = new DialectProvider(pluginService.Object, props);
        Assert.Same(confirmed, second.GuessDialect());
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_MatchingCandidate_CachesEndpointDialect()
    {
        string host = $"cache-candidate-{Guid.NewGuid():N}.example.com";
        var props = new Dictionary<string, string>
        {
            { PropertyDefinition.Host.Name, host },
            { PropertyDefinition.TargetConnectionType.Name, typeof(MySqlConnection).AssemblyQualifiedName! },
        };
        var pluginService = new Mock<PluginService>();
        pluginService.Object.InitialConnectionHostSpec = new HostSpecBuilder().WithHost(host).Build();

        var first = new DialectProvider(pluginService.Object, props);
        IDialect guessed = first.GuessDialect();

        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == new MySqlDialect().ServerVersionQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("version_comment", "Source distribution"));
        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == AuroraMySqlDialect.IsDialectQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("aurora_version", "3.08.2"));

        IDialect updated = await first.UpdateDialectAsync(this.mockConnection, guessed);

        var second = new DialectProvider(pluginService.Object, props);
        Assert.Same(updated, second.GuessDialect());
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task GuessDialect_SameHostDifferentEngine_DoesNotUseCachedDialect()
    {
        // e.g. MySQL and PostgreSQL both on localhost in one process.
        string host = $"cache-engine-{Guid.NewGuid():N}.example.com";
        this.MockMySqlCommunityServer();
        DialectProvider mysql = CreateProvider(host, typeof(MySqlConnection));
        IDialect confirmed = await mysql.UpdateDialectAsync(this.mockConnection, mysql.GuessDialect());
        Assert.IsType<MySqlDialect>(confirmed);

        DialectProvider pg = CreateProvider(host, typeof(NpgsqlConnection));

        Assert.IsType<PgDialect>(pg.GuessDialect());
        Assert.True(pg.CanUpdate);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task GuessDialect_SameHostDifferentPort_DoesNotUseCachedDialect()
    {
        // e.g. a local MySQL on 3306 and a port-forward to an Aurora cluster on 3307.
        string host = $"cache-port-{Guid.NewGuid():N}.example.com";
        this.MockAuroraMySql();
        DialectProvider aurora = CreateProvider(host, typeof(MySqlConnection), port: "3307");
        IDialect confirmed = await aurora.UpdateDialectAsync(this.mockConnection, aurora.GuessDialect());
        Assert.IsType<AuroraMySqlDialect>(confirmed);

        Assert.Same(confirmed, CreateProvider(host, typeof(MySqlConnection), port: "3307").GuessDialect());

        DialectProvider local = CreateProvider(host, typeof(MySqlConnection), port: "3306");
        Assert.IsType<MySqlDialect>(local.GuessDialect());
        Assert.True(local.CanUpdate);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task GuessDialect_HostDiffersOnlyInCase_UsesCachedDialect()
    {
        string id = Guid.NewGuid().ToString("N");
        this.MockMySqlCommunityServer();
        DialectProvider first = CreateProvider($"Cache-Case-{id}.Example.COM", typeof(MySqlConnection));
        IDialect confirmed = await first.UpdateDialectAsync(this.mockConnection, first.GuessDialect());

        DialectProvider second = CreateProvider($"cache-case-{id}.example.com", typeof(MySqlConnection));

        Assert.Same(confirmed, second.GuessDialect());
        Assert.False(second.CanUpdate);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_TargetDialectPinned_DoesNotCacheDialect()
    {
        string host = $"cache-pinned-{Guid.NewGuid():N}.example.com";
        DialectProvider pinned = CreateProvider(host, typeof(MySqlConnection), targetDialect: typeof(TestCustomDialect).AssemblyQualifiedName);
        IDialect guessed = pinned.GuessDialect();
        Assert.IsType<TestCustomDialect>(guessed);
        await pinned.UpdateDialectAsync(this.mockConnection, guessed);

        DialectProvider unpinned = CreateProvider(host, typeof(MySqlConnection));

        Assert.IsType<MySqlDialect>(unpinned.GuessDialect());
        Assert.True(unpinned.CanUpdate);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_ConfigurationProfileDialect_DoesNotCacheDialect()
    {
        // PluginService skips GuessDialect when a configuration profile supplies the dialect.
        string host = $"cache-profile-{Guid.NewGuid():N}.example.com";
        DialectProvider profile = CreateProvider(host, typeof(MySqlConnection));
        await profile.UpdateDialectAsync(this.mockConnection, new TestCustomDialect());

        DialectProvider detected = CreateProvider(host, typeof(MySqlConnection));

        Assert.IsType<MySqlDialect>(detected.GuessDialect());
        Assert.True(detected.CanUpdate);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_InitialConnectionHostSpecReassigned_CachesUnderConfiguredHost()
    {
        string id = Guid.NewGuid().ToString("N");
        string clusterHost = $"cache-reassigned-{id}.cluster-xyz.us-east-2.rds.amazonaws.com";
        string instanceHost = $"instance-1-{id}.xyz.us-east-2.rds.amazonaws.com";
        var props = new Dictionary<string, string>
        {
            { PropertyDefinition.Host.Name, clusterHost },
            { PropertyDefinition.TargetConnectionType.Name, typeof(MySqlConnection).AssemblyQualifiedName! },
        };
        var pluginService = new Mock<PluginService>();
        pluginService.Object.InitialConnectionHostSpec = new HostSpecBuilder().WithHost(clusterHost).Build();
        var first = new DialectProvider(pluginService.Object, props);
        IDialect guessed = first.GuessDialect();

        // Plugins such as read/write splitting and AuroraStaleDns reassign this to a resolved instance.
        pluginService.Object.InitialConnectionHostSpec = new HostSpecBuilder().WithHost(instanceHost).Build();
        this.MockAuroraMySql();
        IDialect confirmed = await first.UpdateDialectAsync(this.mockConnection, guessed);

        Assert.Same(confirmed, CreateProvider(clusterHost, typeof(MySqlConnection)).GuessDialect());

        DialectProvider instance = CreateProvider(instanceHost, typeof(MySqlConnection));
        instance.GuessDialect();
        Assert.True(instance.CanUpdate);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_CustomDialectPinned_UsesItWithoutDetection()
    {
        string host = $"pinned-detect-{Guid.NewGuid():N}.example.com";
        DialectProvider provider = CreateProvider(host, typeof(MySqlConnection), targetDialect: typeof(MySqlDialect).AssemblyQualifiedName);
        IDialect pinned = provider.GuessDialect();
        List<string> executed = this.MockRdsMySqlAndRecordQueries();

        IDialect updated = await provider.UpdateDialectAsync(this.mockConnection, pinned);

        // Detection would have picked RdsMySqlDialect for this server.
        Assert.Same(pinned, updated);
        Assert.Empty(executed);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_ProfileDialect_UsesItWithoutDetection()
    {
        // PluginService skips GuessDialect when a configuration profile supplies the dialect.
        var provider = new DialectProvider(this.mockPluginService.Object, this.defaultProps);
        var profileDialect = new MySqlDialect();
        List<string> executed = this.MockRdsMySqlAndRecordQueries();

        IDialect updated = await provider.UpdateDialectAsync(this.mockConnection, profileDialect);

        Assert.Same(profileDialect, updated);
        Assert.Empty(executed);
    }

    public static TheoryData<string, Type, Type> ClusterGroupRoutingEndpointData =>
        new()
        {
            { "rw-", typeof(NpgsqlConnection), typeof(AuroraDbClusterGroupPgDialect) },
            { "ro-", typeof(NpgsqlConnection), typeof(AuroraDbClusterGroupPgDialect) },
            { "rw-", typeof(MySqlConnection), typeof(AuroraDbClusterGroupMySqlDialect) },
            { "ro-", typeof(MySqlConnection), typeof(AuroraDbClusterGroupMySqlDialect) },
        };

    [Theory]
    [Trait("Category", "Unit")]
    [MemberData(nameof(ClusterGroupRoutingEndpointData))]
    public async Task UpdateDialect_ClusterGroupRoutingEndpoint_UsesDialectWithoutDetection(
        string dnsPrefix,
        Type connectionType,
        Type expectedDialect)
    {
        DialectProvider provider = CreateProvider(
            $"group-{Guid.NewGuid():N}.{dnsPrefix}xyz.db-cluster-group.us-east-2.rds.amazonaws.com",
            connectionType);
        IDialect guessed = provider.GuessDialect();
        List<string> executed = this.MockRdsMySqlAndRecordQueries();

        IDialect updated = await provider.UpdateDialectAsync(this.mockConnection, guessed);

        Assert.IsType(expectedDialect, updated);
        Assert.Empty(updated.DialectUpdateCandidates);
        Assert.Empty(executed);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task UpdateDialect_CalledAgainAfterCurrentDialectValid_ReturnsConfirmedDialect()
    {
        var confirmed = new TestCustomDialect();
        IDialect first = await this.dialectProvider.UpdateDialectAsync(this.mockConnection, confirmed);

        IDialect second = await this.dialectProvider.UpdateDialectAsync(this.mockConnection, new MySqlDialect());

        Assert.Same(confirmed, first);
        Assert.Same(confirmed, second);
    }

    private static DialectProvider CreateProvider(string host, Type connectionType, string? port = null, string? targetDialect = null)
    {
        var props = new Dictionary<string, string>
        {
            { PropertyDefinition.Host.Name, host },
            { PropertyDefinition.TargetConnectionType.Name, connectionType.AssemblyQualifiedName! },
        };
        if (port != null)
        {
            props[PropertyDefinition.Port.Name] = port;
        }

        if (targetDialect != null)
        {
            props[PropertyDefinition.TargetDialect.Name] = targetDialect;
        }

        var pluginService = new Mock<PluginService>();
        pluginService.Object.InitialConnectionHostSpec = new HostSpecBuilder().WithHost(host).Build();
        return new DialectProvider(pluginService.Object, props);
    }

    // Plain MySQL: none of the MySqlDialect candidates match, so the guessed MySqlDialect is confirmed.
    private void MockMySqlCommunityServer()
    {
        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == new MySqlDialect().ServerVersionQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("version_comment", "MySQL Community Server - GPL"));
    }

    // RDS MySQL, so detection would move a MySqlDialect to RdsMySqlDialect. Returns every query the server receives.
    private List<string> MockRdsMySqlAndRecordQueries()
    {
        var executed = new List<string>();
        this.mockConnection.Mocks
            .When(cmd =>
            {
                executed.Add(cmd.CommandText);
                return false;
            })
            .ReturnsScalar(0);
        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == new MySqlDialect().ServerVersionQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("version_comment", "Source distribution"));
        return executed;
    }

    private void MockAuroraMySql()
    {
        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == new MySqlDialect().ServerVersionQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("version_comment", "Source distribution"));
        this.mockConnection.Mocks
            .When(cmd => cmd.CommandText == AuroraMySqlDialect.IsDialectQuery)
            .ReturnsTable(MockTable.WithColumns("Variable_name", "Value").AddRow("aurora_version", "3.08.2"));
    }

    // Custom dialect class for testing
    private class TestCustomDialect : IDialect
    {
        public int DefaultPort => 1234;
        public string HostAliasQuery => "SELECT 'test'";
        public string ServerVersionQuery => "SELECT 'version'";
        public IList<Type> DialectUpdateCandidates => new List<Type>();
        public HostListProviderSupplier HostListProviderSupplier => (props, servicesContainer) => null;

        public IExceptionHandler ExceptionHandler => new GenericExceptionHandler();

        public (bool ReadOnly, bool Found) DoesStatementSetReadOnly(string query)
        {
            return (false, false);
        }

        public Task<bool> IsDialect(DbConnection conn) => Task.FromResult(true);

        public void PrepareConnectionProperties(Dictionary<string, string> props, HostSpec hostSpec)
        {
        }

        public Task<HostRole> GetHostRoleAsync(DbConnection connection)
        {
            throw new NotSupportedException();
        }
    }
}
