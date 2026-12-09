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
using AwsWrapperDataProvider.Driver.Configuration;
using AwsWrapperDataProvider.Driver.HostInfo;
using AwsWrapperDataProvider.Driver.Utils;
using AwsWrapperDataProvider.Properties;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;

namespace AwsWrapperDataProvider.Driver.Dialects;

public class DialectProvider
{
    private const string MySqlDataSource = "mysql";
    private const string PgDataSource = "postgres";
    private const string UnknownDataSource = "unknown";

    private static readonly ILogger<DialectProvider> Logger = LoggerUtils.GetLogger<DialectProvider>();
    private static readonly MemoryCache KnownEndpointDialects = new(new MemoryCacheOptions());
    private static readonly TimeSpan EndpointCacheExpiration = TimeSpan.FromHours(24);

    private static readonly Dictionary<string, string> ConnectionToDatasourceMap = new()
    {
        { "Npgsql.NpgsqlConnection", PgDataSource },
        { "MySqlConnector.MySqlConnection", MySqlDataSource },
        { "MySql.Data.MySqlClient.MySqlConnection", MySqlDataSource },
    };

    private static readonly Dictionary<Type, IDialect> KnownDialectsByType = new()
    {
        { typeof(MySqlDialect), new MySqlDialect() },
        { typeof(PgDialect), new PgDialect() },
        { typeof(RdsMySqlDialect), new RdsMySqlDialect() },
        { typeof(RdsPgDialect), new RdsPgDialect() },
        { typeof(AuroraMySqlDialect), new AuroraMySqlDialect() },
        { typeof(AuroraPgDialect), new AuroraPgDialect() },
        { typeof(GlobalAuroraMySqlDialect), new GlobalAuroraMySqlDialect() },
        { typeof(GlobalAuroraPgDialect), new GlobalAuroraPgDialect() },
        { typeof(RdsMultiAzDbClusterMySqlDialect), new RdsMultiAzDbClusterMySqlDialect() },
        { typeof(RdsMultiAzDbClusterPgDialect), new RdsMultiAzDbClusterPgDialect() },
        { typeof(AuroraDbClusterGroupMySqlDialect), new AuroraDbClusterGroupMySqlDialect() },
        { typeof(AuroraDbClusterGroupPgDialect), new AuroraDbClusterGroupPgDialect() },
        { typeof(UnknownDialect), new UnknownDialect() },
    };

    public IDialect GuessDialect(
        ConfigurationProfile? configurationProfile)
    {
        return configurationProfile?.Dialect ?? this.GuessDialect();
    }

    private static readonly Dictionary<(RdsUrlType UrlType, string DatasourceType), Type> DialectTypeMap = new()
    {
        { (RdsUrlType.IpAddress, PgDataSource), typeof(PgDialect) },
        { (RdsUrlType.RdsGlobalWriterCluster, PgDataSource), typeof(AuroraPgDialect) },
        { (RdsUrlType.RdsWriterCluster, PgDataSource), typeof(AuroraPgDialect) },
        { (RdsUrlType.RdsReaderCluster, PgDataSource), typeof(AuroraPgDialect) },
        { (RdsUrlType.RdsCustomCluster, PgDataSource), typeof(AuroraPgDialect) },
        { (RdsUrlType.RdsProxy, PgDataSource), typeof(RdsPgDialect) },
        { (RdsUrlType.RdsInstance, PgDataSource), typeof(RdsPgDialect) },
        { (RdsUrlType.RdsAuroraLimitlessDbShardGroup, PgDataSource), typeof(AuroraPgDialect) },
        { (RdsUrlType.RdsClusterGroupWriter, PgDataSource), typeof(AuroraDbClusterGroupPgDialect) },
        { (RdsUrlType.RdsClusterGroupReader, PgDataSource), typeof(AuroraDbClusterGroupPgDialect) },
        { (RdsUrlType.RdsDataGroupWriter, PgDataSource), typeof(RdsPgDialect) },
        { (RdsUrlType.RdsDataGroupReader, PgDataSource), typeof(RdsPgDialect) },
        { (RdsUrlType.Other, PgDataSource), typeof(PgDialect) },
        { (RdsUrlType.IpAddress, MySqlDataSource), typeof(MySqlDialect) },
        { (RdsUrlType.RdsGlobalWriterCluster, MySqlDataSource), typeof(AuroraMySqlDialect) },
        { (RdsUrlType.RdsWriterCluster, MySqlDataSource), typeof(AuroraMySqlDialect) },
        { (RdsUrlType.RdsReaderCluster, MySqlDataSource), typeof(AuroraMySqlDialect) },
        { (RdsUrlType.RdsCustomCluster, MySqlDataSource), typeof(AuroraMySqlDialect) },
        { (RdsUrlType.RdsProxy, MySqlDataSource), typeof(RdsMySqlDialect) },
        { (RdsUrlType.RdsInstance, MySqlDataSource), typeof(RdsMySqlDialect) },
        { (RdsUrlType.RdsClusterGroupWriter, MySqlDataSource), typeof(AuroraDbClusterGroupMySqlDialect) },
        { (RdsUrlType.RdsClusterGroupReader, MySqlDataSource), typeof(AuroraDbClusterGroupMySqlDialect) },
        { (RdsUrlType.RdsDataGroupWriter, MySqlDataSource), typeof(RdsMySqlDialect) },
        { (RdsUrlType.RdsDataGroupReader, MySqlDataSource), typeof(RdsMySqlDialect) },
        { (RdsUrlType.Other, MySqlDataSource), typeof(MySqlDialect) },
    };

    private readonly PluginService pluginService;
    private readonly Dictionary<string, string> properties;
    private IDialect? dialect;
    private string? endpointCacheKey;
    internal bool CanUpdate = false;

    public DialectProvider(PluginService pluginService, Dictionary<string, string> props)
    {
        this.pluginService = pluginService;
        this.properties = props;
    }

    public static void ResetEndpointCache()
    {
        KnownEndpointDialects.Clear();
    }

    public IDialect GuessDialect()
    {
        this.dialect = null;
        this.CanUpdate = false;
        this.endpointCacheKey = null;

        if (PropertyDefinition.TargetDialect.GetString(this.properties) is { } customDialectTypeName &&
            !string.IsNullOrEmpty(customDialectTypeName))
        {
            Type? customDialectType = Type.GetType(customDialectTypeName);
            this.dialect = GetDialectFromType(customDialectType) ??
                   throw new InvalidOperationException(string.Format(Resources.Error_FailedToInstantiateDialect, customDialectTypeName));
            return this.dialect;
        }

        string host = PropertyDefinition.Host.GetString(this.properties) ?? throw new ArgumentException(Resources.Error_ConnectionUrlMissing);
        int port = HostSpec.NoPort;
        IList<HostSpec> hosts = ConnectionPropertiesUtils.GetHostsFromProperties(
            this.properties,
            this.pluginService.HostSpecBuilder,
            true);
        if (hosts.Count != 0)
        {
            host = hosts.First().Host;
            port = hosts.First().Port;
        }

        string targetConnectionType = PropertyDefinition.TargetConnectionType.GetString(this.properties)! ?? throw new InvalidCastException("Target connection type not found.");
        string targetDatasourceType = ConnectionToDatasourceMap
            .FirstOrDefault(kvp => targetConnectionType.Contains(kvp.Key))
            .Value ?? UnknownDataSource;

        this.endpointCacheKey = GetEndpointCacheKey(targetDatasourceType, host, port);
        if (KnownEndpointDialects.TryGetValue(this.endpointCacheKey, out IDialect? cachedDialect) && cachedDialect != null)
        {
            Logger.LogDebug(Resources.DialectProvider_GuessDialect_CacheDialect, cachedDialect.GetType().FullName);
            this.dialect = cachedDialect;
            return this.dialect!;
        }

        RdsUrlType rdsUrlType = RdsUtils.IdentifyRdsType(host);
        Type dialectType = DialectTypeMap.GetValueOrDefault((rdsUrlType, targetDatasourceType), typeof(UnknownDialect));
        this.dialect = KnownDialectsByType[dialectType];
        Logger.LogDebug(Resources.DialectProvider_GuessDialect_ResultDialect, this.dialect.GetType().FullName);

        this.CanUpdate = this.dialect.DialectUpdateCandidates.Count > 0;
        return this.dialect;
    }

    public async Task<IDialect> UpdateDialectAsync(DbConnection connection, IDialect currDialect)
    {
        Logger.LogDebug(Resources.DialectProvider_UpdateDialectAsync_CurrentDialectConnectionType, currDialect.GetType().FullName, connection.GetType().FullName);

        // CanUpdate is only true after GuessDialect guessed the dialect from the endpoint. Otherwise the dialect
        // was pinned (CustomDialect or a configuration profile), came from the endpoint cache, or was already
        // confirmed, and it is used as-is without running detection queries.
        if (!this.CanUpdate)
        {
            IDialect existingDialect = this.dialect ?? currDialect;
            Logger.LogDebug(Resources.DialectProvider_UpdateDialectAsync_ExistingDialect, existingDialect.GetType().FullName, this.CanUpdate);
            return existingDialect;
        }

        IList<Type> dialectCandidates = currDialect.DialectUpdateCandidates;
        Logger.LogDebug(Resources.DialectProvider_UpdateDialectAsync_TestingDialects, dialectCandidates.Count);

        foreach (Type dialectCandidate in dialectCandidates)
        {
            Logger.LogDebug(Resources.DialectProvider_UpdateDialectAsync_TestingDialectCandidate, dialectCandidate.FullName);
            IDialect dialect = KnownDialectsByType[dialectCandidate];

            try
            {
                if (await dialect.IsDialect(connection))
                {
                    Logger.LogDebug(Resources.DialectProvider_UpdateDialectAsync_DialectMatch, dialect.GetType().FullName);
                    this.dialect = dialect;
                    this.CacheEndpointDialect(dialect);
                    this.CanUpdate = false;
                    return this.dialect;
                }

                Logger.LogDebug(Resources.DialectProvider_UpdateDialectAsync_NoMatchingDialect, dialect.GetType().FullName);
            }
            catch (Exception ex)
            {
                Logger.LogError(ex, Resources.Error_TestingDialectCandidates, dialectCandidate.FullName, ex.Message);
            }
        }

        Logger.LogDebug(Resources.DialectProvider_UpdateDialectAsync_TestingCurrentDialect, currDialect.GetType().FullName);
        try
        {
            if (await currDialect.IsDialect(connection))
            {
                Logger.LogDebug(Resources.DialectProvider_UpdateDialectAsync_CurrentDialectValid, currDialect.GetType().FullName);
                this.dialect = currDialect;
                this.CacheEndpointDialect(currDialect);
                this.CanUpdate = false;
                return currDialect;
            }
        }
        catch (Exception ex)
        {
            Logger.LogError(ex, Resources.Error_TestingCurrentDialect, currDialect.GetType().FullName, ex.Message);
        }

        Logger.LogWarning(Resources.DialectProvider_UpdateDialectAsync_InvalidDialectTypes,
            connection.GetType().FullName,
            currDialect.GetType().FullName,
            string.Join(", ", dialectCandidates.Select(d => d.FullName)));

        if (currDialect is UnknownDialect)
        {
            throw new ArgumentException(Resources.Error_UnableToFindValidDialectType);
        }

        this.dialect = currDialect;
        this.CanUpdate = false;
        return currDialect;
    }

    // The engine and port are part of the key because one host name can front different databases in
    // the same process, e.g. MySQL and PostgreSQL both on localhost, or port-forwards to different clusters.
    private static string GetEndpointCacheKey(string datasourceType, string host, int port) =>
        $"{datasourceType}://{host.ToLowerInvariant()}:{port}";

    private void CacheEndpointDialect(IDialect dialect)
    {
        // GuessDialect sets the key only when it detects the dialect from the endpoint. A dialect pinned
        // through TargetDialect or a configuration profile is never cached, so it can't leak to other
        // connections to the same endpoint that don't pin it.
        if (this.endpointCacheKey != null)
        {
            KnownEndpointDialects.Set(this.endpointCacheKey, dialect, EndpointCacheExpiration);
        }
    }

    private static IDialect? GetDialectFromType(Type? dialectType)
    {
        if (dialectType != null && typeof(IDialect).IsAssignableFrom(dialectType))
        {
            KnownDialectsByType.TryGetValue(dialectType, out IDialect? dialect);

            if (dialect == null)
            {
                dialect = (IDialect)Activator.CreateInstance(dialectType)!;
                KnownDialectsByType[dialectType] = dialect;
            }

            Logger.LogDebug(Resources.DialectProvider_GetDialectFromType_KnownDialect, nameof(dialect));
            return dialect;
        }

        Logger.LogDebug(Resources.DialectProvider_GetDialectFromType_UnknownDialect);
        return null;
    }
}
