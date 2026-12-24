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
using Amazon.Runtime;
using AwsWrapperDataProvider.Authentication;
using AwsWrapperDataProvider.Driver;
using AwsWrapperDataProvider.Driver.Auth;
using AwsWrapperDataProvider.Driver.HostInfo;
using AwsWrapperDataProvider.Driver.Plugins;
using AwsWrapperDataProvider.Driver.Utils;
using AwsWrapperDataProvider.Driver.Utils.Telemetry;
using AwsWrapperDataProvider.Plugin.Iam.Utils;
using AwsWrapperDataProvider.Properties;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging;

namespace AwsWrapperDataProvider.Plugin.Iam.Iam;

public class IamAuthPlugin(IPluginService pluginService, Dictionary<string, string> props, IIamTokenUtility iamTokenUtility) : AbstractConnectionPlugin
{
    private static readonly ILogger<IamAuthPlugin> Logger = LoggerUtils.GetLogger<IamAuthPlugin>();

    public override IReadOnlySet<string> SubscribedMethods { get; } = new HashSet<string> { "DbConnection.Open", "DbConnection.OpenAsync", "DbConnection.ForceOpen" };

    internal static readonly MemoryCache IamTokenCache = new(new MemoryCacheOptions());

    private readonly IPluginService pluginService = pluginService;

    private readonly Dictionary<string, string> props = props;

    private readonly IIamTokenUtility iamTokenUtility = iamTokenUtility;

    private readonly ITelemetryCounter fetchTokenCounter =
        pluginService.TelemetryFactory.CreateCounter("iam.fetchToken.count");

    private readonly ITelemetryGauge tokenCacheSizeGauge =
        pluginService.TelemetryFactory.CreateGauge(
            "iam.tokenCache.size",
            () => (long)IamTokenCache.Count);

    /// <summary>
    /// Region resolver. Reassigned per call: a <see cref="GdbRegionUtils"/> for Global Aurora
    /// Database endpoints, otherwise the base <see cref="RegionUtils"/>.
    /// </summary>
    protected RegionUtils regionUtils = new();

    public static readonly int DefaultIamExpirationSeconds = 870;

    public static void ClearCache()
    {
        IamTokenCache.Clear();
    }

    public override async Task<DbConnection> OpenConnection(HostSpec? hostSpec, Dictionary<string, string> props, bool isInitialConnection, ADONetDelegate<DbConnection> methodFunc, bool async)
    {
        return await this.ConnectInternal(hostSpec, props, methodFunc);
    }

    public override async Task<DbConnection> ForceOpenConnection(HostSpec? hostSpec, Dictionary<string, string> props, bool isInitialConnection, ADONetDelegate<DbConnection> methodFunc, bool async)
    {
        // For ForceOpenConnection, we need to create a DbConnection-returning delegate from the void delegate
        return await this.ConnectInternal(hostSpec, props, methodFunc);
    }

    private async Task<DbConnection> ConnectInternal(HostSpec? hostSpec, Dictionary<string, string> props, ADONetDelegate<DbConnection> methodFunc)
    {
        string iamUser = PropertyDefinition.User.GetString(props) ??
            throw new Exception(Resources.IamAuthPlugin_CouldNotDetermineUser);

        // If an IamHost override is provided, build a new HostSpec by copying from the source HostSpec and overriding the host;
        // otherwise return the source HostSpec.
        string? iamHostOverride = PropertyDefinition.IamHost.GetString(props);
        HostSpec iamHostSpec;
        if (!string.IsNullOrEmpty(iamHostOverride))
        {
            iamHostSpec = hostSpec != null
                ? new HostSpecBuilder().CopyFrom(hostSpec).WithHost(iamHostOverride).Build()
                : new HostSpecBuilder().WithHost(iamHostOverride).Build();
        }
        else
        {
            iamHostSpec = hostSpec ?? throw new Exception(Resources.IamAuthPlugin_CouldNotDetermineHost);
        }

        string iamHost = iamHostSpec.Host;

        // IamDefaultPort defaults to -1, so a non-positive value means it was not set.
        int iamPort = PropertyDefinition.IamDefaultPort.GetInt(props) is int iamDefaultPort && iamDefaultPort > 0
            ? iamDefaultPort
            : iamHostSpec.IsPortSpecified ? iamHostSpec.Port : this.pluginService.Dialect.DefaultPort;

        // Pick the right RegionUtils implementation based on the URL type so global endpoints
        // are resolved via the RDS DescribeGlobalClusters API. For a Global Aurora Database endpoint
        // the region cannot be parsed from the hostname, so we resolve the consumer-supplied
        // credentials up front and use them both to authenticate the DescribeGlobalClusters call and,
        // later, to generate the database authentication token.
        RdsUrlType urlType = RdsUtils.IdentifyRdsType(iamHost);
        AWSCredentials? credentials = null;
        if (urlType == RdsUrlType.RdsGlobalWriterCluster)
        {
            credentials = AwsCredentialsManager.GetCredentials(iamHostSpec, props);
            this.regionUtils = new GdbRegionUtils(credentials);
        }
        else
        {
            this.regionUtils = new RegionUtils();
        }

        string iamRegion = await this.regionUtils.GetRegionAsync(iamHostSpec, props, PropertyDefinition.IamRegion)
            ?? throw new Exception(Resources.IamAuthPlugin_CouldNotDetermineRegion);

        credentials ??= AwsCredentialsManager.GetCredentials(iamHostSpec, props);
        string cacheKey = this.iamTokenUtility.GetCacheKey(
            iamUser, iamHost, iamPort, iamRegion, await AwsCredentialsManager.GetCredentialsIdentityAsync(credentials));
        int tokenExpirationSeconds = PropertyDefinition.IamExpiration.GetInt(props) ?? DefaultIamExpirationSeconds;
        (string token, bool isCachedToken) = await this.GetOrFetchTokenAsync(
            iamUser, iamHost, iamPort, iamRegion, cacheKey, tokenExpirationSeconds, credentials, forceRefresh: false);

        // When the target driver supports a native password provider, keep the token out of the
        // connection string (and therefore out of the driver's pool key) and instead register a
        // durable provider keyed by the cache key. The driver fetches the current token from the
        // shared IamTokenCache on each new physical connection, so token rotation no longer
        // fragments the connection pool.
        bool useProvider = this.pluginService.TargetConnectionDialect?.SupportsPasswordProvider == true;
        if (useProvider)
        {
            // Snapshot the properties so the refresh delegate can re-resolve the consumer credentials
            // on any future physical open.
            this.RegisterPasswordProvider(cacheKey, iamUser, iamHost, iamPort, iamRegion, tokenExpirationSeconds, new Dictionary<string, string>(props));
            props[PasswordProviderRegistry.ProviderKeyPropertyName] = cacheKey;
            PropertyDefinition.Password.Set(props, null);
        }
        else
        {
            PropertyDefinition.Password.Set(props, token);
        }

        try
        {
            return await methodFunc();
        }
        catch (Exception ex)
        {
            if (!this.pluginService.IsLoginException(ex) || !isCachedToken)
            {
                throw;
            }

            // The cached token was rejected, so force a fresh one (overwriting the cache) and retry,
            // signed by the same credentials the cache key names.
            (token, _) = await this.GetOrFetchTokenAsync(
                iamUser, iamHost, iamPort, iamRegion, cacheKey, tokenExpirationSeconds, credentials, forceRefresh: true);

            // For the provider path the registered delegate reads the refreshed token from the cache
            // on the next physical open, so only the legacy path needs to re-set the password here.
            if (!useProvider)
            {
                PropertyDefinition.Password.Set(props, token);
            }

            return await methodFunc();
        }
    }

    /// <summary>
    /// Returns the current token for the endpoint, serving it from the shared
    /// <see cref="IamTokenCache"/> on a hit and generating (and caching) a new one on a miss or when
    /// <paramref name="forceRefresh"/> is set. The login-failure retry passes
    /// <paramref name="forceRefresh"/> so it never reuses the rejected cached token. Never writes to
    /// the connection properties — the caller decides whether the token goes into the connection
    /// string or is served via the registered provider.
    /// <para>
    /// The caller resolves <paramref name="credentials"/> and derives <paramref name="cacheKey"/>
    /// from them, so a token read from or written to that key is always one those credentials signed.
    /// </para>
    /// </summary>
    /// <returns>The current token and whether it came from the cache.</returns>
    private async Task<(string Token, bool WasCached)> GetOrFetchTokenAsync(
        string iamUser, string iamHost, int iamPort, string iamRegion, string cacheKey, int tokenExpirationSeconds, AWSCredentials? credentials, bool forceRefresh)
    {
        if (!forceRefresh && IamTokenCache.TryGetValue(cacheKey, out string? cached) && cached != null)
        {
            Logger.LogTrace(Resources.IamAuthPlugin_UseCachedToken);
            return (cached, true);
        }

        string token = await this.FetchTokenAsync(iamUser, iamHost, iamPort, iamRegion, credentials);
        IamTokenCache.Set(cacheKey, token, TimeSpan.FromSeconds(tokenExpirationSeconds));
        Logger.LogTrace(Resources.IamAuthPlugin_GeneratedNewToken);
        return (token, false);
    }

    /// <summary>
    /// Registers a durable <see cref="WrapperPasswordProvider"/> for the given endpoint in the
    /// <see cref="PasswordProviderRegistry"/>. The delegate serves the token from the shared
    /// <see cref="IamTokenCache"/> and only fetches a new token on a cache miss, so it is safe to be
    /// invoked by the target driver on any future physical connection open.
    /// <para>
    /// Every invocation re-resolves the consumer-supplied credentials and rebuilds the cache key from
    /// them, so credentials that have changed since registration read and write their own entry
    /// rather than one holding a token the previous credentials signed.
    /// </para>
    /// </summary>
    private void RegisterPasswordProvider(string cacheKey, string iamUser, string iamHost, int iamPort, string iamRegion, int tokenExpirationSeconds, Dictionary<string, string> propsSnapshot)
    {
        HostSpec iamHostSpec = new HostSpecBuilder().WithHost(iamHost).WithPort(iamPort).Build();
        PasswordProviderRegistry.Register(
            cacheKey,
            new PasswordProviderRegistration(
                async _ =>
                {
                    AWSCredentials? credentials = AwsCredentialsManager.GetCredentials(iamHostSpec, propsSnapshot);
                    string currentKey = this.iamTokenUtility.GetCacheKey(
                        iamUser, iamHost, iamPort, iamRegion, await AwsCredentialsManager.GetCredentialsIdentityAsync(credentials));
                    return (await this.GetOrFetchTokenAsync(
                        iamUser, iamHost, iamPort, iamRegion, currentKey, tokenExpirationSeconds, credentials, forceRefresh: false)).Token;
                }));
    }

    /// <summary>
    /// Wraps a single <see cref="IIamTokenUtility.GenerateAuthenticationTokenAsync"/>
    /// API call in the <c>"fetch IAM token"</c> nested telemetry span and
    /// increments the <c>iam.fetchToken.count</c> counter.
    /// </summary>
    private async Task<string> FetchTokenAsync(string iamUser, string iamHost, int iamPort, string iamRegion, AWSCredentials? credentials)
    {
        ITelemetryContext fetchContext = this.pluginService.TelemetryFactory
            .OpenTelemetryContext("fetch IAM token", TelemetryTraceLevel.Nested);
        this.fetchTokenCounter.Inc();
        try
        {
            string token = await this.iamTokenUtility.GenerateAuthenticationTokenAsync(iamRegion, iamHost, iamPort, iamUser, credentials);
            fetchContext.SetSuccess(true);
            return token;
        }
        catch (Exception ex)
        {
            // Record the underlying exception on the span for root-cause
            // visibility before we wrap it for the caller.
            fetchContext.SetException(ex);
            fetchContext.SetSuccess(false);
            throw new Exception(string.Format(Resources.IamAuthPlugin_CouldNotGenerateToken, iamUser), ex);
        }
        finally
        {
            fetchContext.CloseContext();
        }
    }
}
