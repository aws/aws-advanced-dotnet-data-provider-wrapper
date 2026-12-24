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
using Amazon;
using Amazon.Runtime;
using Amazon.SecretsManager;
using AwsWrapperDataProvider.Authentication;
using AwsWrapperDataProvider.Driver;
using AwsWrapperDataProvider.Driver.Auth;
using AwsWrapperDataProvider.Driver.HostInfo;
using AwsWrapperDataProvider.Driver.Plugins;
using AwsWrapperDataProvider.Driver.Utils;
using AwsWrapperDataProvider.Driver.Utils.Telemetry;
using AwsWrapperDataProvider.Plugin.SecretsManager.Utils;
using Microsoft.Extensions.Caching.Memory;

namespace AwsWrapperDataProvider.Plugin.SecretsManager.SecretsManager;

public class SecretsManagerAuthPlugin : AbstractConnectionPlugin
{
    public override IReadOnlySet<string> SubscribedMethods { get; } = new HashSet<string> { "DbConnection.Open", "DbConnection.OpenAsync", "DbConnection.ForceOpen" };

    // Distinguishes these keys from those of the other authentication plugins, which register their
    // password providers in the same process-wide PasswordProviderRegistry.
    private const string CacheKeyScope = "secretsmanager";

    private static readonly MemoryCache SecretValueCache = new(new MemoryCacheOptions());
    private static readonly Dictionary<string, AmazonSecretsManagerClient> Clients = new();

    private readonly IPluginService pluginService;
    private readonly Dictionary<string, string> props;
    private readonly string secretId;
    private readonly string region;
    private readonly int secretValueExpirySecs;
    private readonly string usernameKey;
    private readonly string passwordKey;
    private readonly AmazonSecretsManagerClient client;
    private readonly AWSCredentials? credentials;

    // Telemetry — counts each AWS Secrets Manager
    // GetSecretValue fetch; increment sits inside the "fetch credentials"
    // span's try so the counter and span pair cleanly.
    private readonly ITelemetryCounter fetchCredentialsCounter;

    public SecretsManagerAuthPlugin(IPluginService pluginService, Dictionary<string, string> props) : this(pluginService, props, null)
    { }

    public SecretsManagerAuthPlugin(IPluginService pluginService, Dictionary<string, string> props, AmazonSecretsManagerClient? client)
    {
        this.pluginService = pluginService;
        this.props = props;

        this.secretId = PropertyDefinition.SecretsManagerSecretId.GetString(props) ??
                        throw new ArgumentException("Secret ID not provided.");
        this.region = RegionUtils.GetRegionFromSecretId(this.secretId) ??
                      PropertyDefinition.SecretsManagerRegion.GetString(props) ??
                      throw new ArgumentException("Can't determine secret region.");
        this.usernameKey = PropertyDefinition.SecretsManagerSecretUsernameProperty.GetString(props) ?? "username";
        this.passwordKey = PropertyDefinition.SecretsManagerSecretPasswordProperty.GetString(props) ?? "password";
        this.secretValueExpirySecs = PropertyDefinition.SecretsManagerExpirationSecs.GetInt(props) ?? 870;

        // Resolve consumer-supplied credentials (if a handler is registered). Secrets Manager access is
        // scoped by secret/region rather than by database host, so no HostSpec is passed. Held so the
        // cache key can name them: see GetCacheKeyAsync.
        this.credentials = AwsCredentialsManager.GetCredentials(null, props);

        this.client = client ?? CreateClient(this.region, PropertyDefinition.SecretsManagerEndpoint.GetString(props) ?? string.Empty, this.credentials);

        this.fetchCredentialsCounter = pluginService.TelemetryFactory
            .CreateCounter("secretsManager.fetchCredentials.count");
    }

    private static AmazonSecretsManagerClient CreateClient(string region, string endpoint, AWSCredentials? credentials)
    {
        try
        {
            RegionEndpoint regionEndpoint = RegionEndpoint.GetBySystemName(region);

            // When the consumer supplies their own credentials, build a dedicated client for them and
            // do NOT store it in the shared per-region cache: the cache is keyed by region only, so
            // caching a credential-bound client there would leak one consumer's credentials to another
            // connection targeting the same region.
            if (credentials != null)
            {
                return BuildClient(regionEndpoint, endpoint, credentials);
            }

            if (!Clients.TryGetValue(region, out var client))
            {
                client = BuildClient(regionEndpoint, endpoint, null);
                Clients[region] = client;
            }

            return client;
        }
        catch (Exception ex)
        {
            throw new Exception("Couldn't create AWS Secrets Manager client.", ex);
        }
    }

    private static AmazonSecretsManagerClient BuildClient(RegionEndpoint regionEndpoint, string endpoint, AWSCredentials? credentials)
    {
        var config = new AmazonSecretsManagerConfig { RegionEndpoint = regionEndpoint };

        if (!string.IsNullOrEmpty(endpoint))
        {
            config.ServiceURL = endpoint;
        }

        return credentials != null
            ? new AmazonSecretsManagerClient(credentials, config)
            : new AmazonSecretsManagerClient(config);
    }

    private SecretsManagerUtility.AwsRdsSecrets? secret;

    /// <summary>
    /// Builds the cache key for the secret value, naming the credentials the value was fetched with
    /// alongside the secret itself: a cached value may only be served to a connection that would
    /// fetch it again, which holds only when that connection reads the secret with the same
    /// credentials. The credentials are named by a digest rather than carried, because the key is
    /// written into the connection properties for the registered password provider.
    /// </summary>
    private async Task<string> GetCacheKeyAsync()
    {
        return AuthCacheKey.Build(
            CacheKeyScope,
            this.region,
            this.secretId,
            await AwsCredentialsManager.GetCredentialsIdentityAsync(this.credentials));
    }

    public static void ClearCache()
    {
        SecretValueCache.Clear();
    }

    public override async Task<DbConnection> OpenConnection(HostSpec? hostSpec, Dictionary<string, string> props, bool isInitialConnection, ADONetDelegate<DbConnection> methodFunc, bool async)
    {
        return await this.ConnectInternal(hostSpec, props, methodFunc);
    }

    public override async Task<DbConnection> ForceOpenConnection(HostSpec? hostSpec, Dictionary<string, string> props, bool isInitialConnection, ADONetDelegate<DbConnection> methodFunc, bool async)
    {
        // For ForceOpenConnection, we can reuse the same logic as OpenConnection
        return await this.ConnectInternal(hostSpec, props, methodFunc);
    }

    private async Task<DbConnection> ConnectInternal(HostSpec? hostSpec, Dictionary<string, string> props, ADONetDelegate<DbConnection> methodFunc)
    {
        string cacheKey = await this.GetCacheKeyAsync();
        bool secretsWasFetched = await this.UpdateSecrets(false, cacheKey);

        // When the target driver supports a native password provider, keep the password out of the
        // connection string (and therefore out of the driver's pool key) and instead register a
        // durable provider keyed by the secret cache key. The username is still written into the
        // connection string: a username change does produce a new pool, but RDS-managed rotation
        // keeps the username stable and rotates only the password, so password rotation stays
        // pool-stable.
        bool useProvider = this.pluginService.TargetConnectionDialect?.SupportsPasswordProvider == true;

        this.ApplySecretToProperties(props, useProvider);
        if (useProvider)
        {
            this.RegisterPasswordProvider(cacheKey);
            props[PasswordProviderRegistry.ProviderKeyPropertyName] = cacheKey;
        }

        try
        {
            return await methodFunc();
        }
        catch (Exception ex)
        {
            if (!this.pluginService.IsLoginException(ex) || secretsWasFetched)
            {
                throw;
            }

            // should the token not work (login exception + is cached token), generate a new one and try again
            await this.UpdateSecrets(true, cacheKey);
            this.ApplySecretToProperties(props, useProvider);
            return await methodFunc();
        }
    }

    private async Task<bool> UpdateSecrets(bool forceReFetch, string cacheKey)
    {
        bool secretsWasFetched = false;

        if (forceReFetch || !SecretValueCache.TryGetValue(cacheKey, out SecretsManagerUtility.AwsRdsSecrets? secret))
        {
            // Scope a "fetch credentials" Nested span around the AWS
            // Secrets Manager API call. The counter increment
            // sits inside the span's try so the counter and span pair
            // cleanly even on API failure.
            ITelemetryContext fetchContext = this.pluginService.TelemetryFactory
                .OpenTelemetryContext("fetch credentials", TelemetryTraceLevel.Nested);
            this.fetchCredentialsCounter.Inc();
            try
            {
                secret = await SecretsManagerUtility.GetRdsSecretFromAwsSecretsManager(this.secretId, this.usernameKey, this.passwordKey, this.client);
                fetchContext.SetSuccess(true);
            }
            catch (Exception ex)
            {
                fetchContext.SetException(ex);
                fetchContext.SetSuccess(false);
                throw;
            }
            finally
            {
                fetchContext.CloseContext();
            }

            SecretValueCache.Set(cacheKey, secret, TimeSpan.FromSeconds(this.secretValueExpirySecs));
            secretsWasFetched = true;
        }

        this.secret = secret;
        return secretsWasFetched;
    }

    private void ApplySecretToProperties(Dictionary<string, string> props, bool useProvider)
    {
        props[PropertyDefinition.User.Name] = this.secret?.Username ?? throw new Exception("Could not receive secrets from secrets manager.");

        // Validate that a password is present even when using the provider path, preserving the
        // original throw-on-missing-secret behavior.
        string password = this.secret?.Password ?? throw new Exception("Could not receive secrets from secrets manager.");

        if (useProvider)
        {
            PropertyDefinition.Password.Set(props, null);
        }
        else
        {
            props[PropertyDefinition.Password.Name] = password;
        }
    }

    /// <summary>
    /// Registers a durable <see cref="WrapperPasswordProvider"/> for the secret in the
    /// <see cref="PasswordProviderRegistry"/>. The delegate serves the password from the shared
    /// secret cache and only re-fetches the secret on a cache miss, so it is safe to be invoked by
    /// the target driver on any future physical connection open. The key names the credentials the
    /// secret is read with, so a refresh can only ever replace the entry with a value those same
    /// credentials fetched.
    /// </summary>
    private void RegisterPasswordProvider(string cacheKey)
    {
        PasswordProviderRegistry.Register(
            cacheKey,
            new PasswordProviderRegistration(
                async _ =>
                {
                    if (!SecretValueCache.TryGetValue(cacheKey, out SecretsManagerUtility.AwsRdsSecrets? secret) || secret == null)
                    {
                        await this.UpdateSecrets(true, cacheKey);
                        secret = this.secret;
                    }

                    return secret?.Password ?? throw new Exception("Could not receive secrets from secrets manager.");
                }));
    }
}
