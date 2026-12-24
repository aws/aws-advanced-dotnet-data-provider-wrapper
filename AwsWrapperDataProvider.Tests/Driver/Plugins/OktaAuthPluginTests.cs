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
using AwsWrapperDataProvider.Driver;
using AwsWrapperDataProvider.Driver.Auth;
using AwsWrapperDataProvider.Driver.Dialects;
using AwsWrapperDataProvider.Driver.HostInfo;
using AwsWrapperDataProvider.Driver.Plugins;
using AwsWrapperDataProvider.Driver.TargetConnectionDialects;
using AwsWrapperDataProvider.Driver.Utils;
using AwsWrapperDataProvider.Driver.Utils.Telemetry;
using AwsWrapperDataProvider.Plugin.FederatedAuth.FederatedAuth;
using Microsoft.Extensions.Caching.Memory;
using Moq;

namespace AwsWrapperDataProvider.Tests.Driver.Plugins;

public class OktaAuthPluginTests
{
    private class SimpleCredentialsProvider(AWSCredentials credentials) : AWSCredentialsProvider
    {
        private readonly AWSCredentials credentials = credentials;

        public override AWSCredentials GetAWSCredentials()
        {
            return this.credentials;
        }
    }

    private static readonly string Region = "us-east-2";
    private static readonly string Host = $"fake.host.{Region}.rds.amazonaws.com";
    private static readonly int Port = 5432;

    private readonly Mock<IPluginService> mockPluginService;
    private readonly Dictionary<string, string> props = [];
    private readonly Mock<AWSCredentials> mockCredentials;
    private readonly Mock<CredentialsProviderFactory> mockCredentialsProviderFactory;
    private readonly Mock<ITokenUtility> mockTokenUtility;
    private readonly OktaAuthPlugin oktaAuthPlugin;
    private readonly ADONetDelegate<DbConnection> methodFunc;

    private string iamTokenUtilityGeneratedToken = "generated-token";

    public OktaAuthPluginTests()
    {
        OktaAuthPlugin.IamTokenCache.Clear();
        PasswordProviderRegistry.Clear();

        this.mockPluginService = new Mock<IPluginService>();

        // OktaAuthPlugin's constructor now creates a telemetry counter via
        // pluginService.TelemetryFactory — wire the null factory singleton
        // so all counter calls are no-op.
        this.mockPluginService.Setup(s => s.TelemetryFactory).Returns(NullTelemetryFactory.Instance);

        this.props[PropertyDefinition.Plugins.Name] = "okta";
        this.props[PropertyDefinition.IamDefaultPort.Name] = Port.ToString();
        this.props[PropertyDefinition.IdpUsername.Name] = "idp-username";
        this.props[PropertyDefinition.IdpPassword.Name] = "idp-password";

        this.mockCredentials = new Mock<AWSCredentials>();
        this.mockCredentialsProviderFactory = new Mock<CredentialsProviderFactory>();
        this.mockCredentialsProviderFactory.Setup(
            factory => factory.GetAwsCredentialsProviderAsync(It.IsAny<string>(), It.IsAny<RegionEndpoint>(), It.IsAny<Dictionary<string, string>>()))
            .ReturnsAsync(new SimpleCredentialsProvider(this.mockCredentials.Object));

        this.mockTokenUtility = new Mock<ITokenUtility>();
        this.mockTokenUtility.Setup(
            utility => utility.GetCacheKey(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<int>(), It.IsAny<string>(), It.IsAny<string>()))
            .Returns((string user, string hostname, int port, string region, string idpIdentity) => CacheKey(user, hostname, port, region));
        this.mockTokenUtility.Setup(
            utility => utility.GenerateAuthenticationTokenAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<int>(), It.IsAny<string>(), It.IsAny<AWSCredentials?>()))
            .ReturnsAsync(() => this.iamTokenUtilityGeneratedToken);

        this.oktaAuthPlugin = new(this.mockPluginService.Object, this.mockCredentialsProviderFactory.Object, this.mockTokenUtility.Object);

        this.methodFunc = () => Task.FromResult(new Mock<DbConnection>().Object);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task OpenConnection_WithoutIamDefaultPort_UsesHostPort()
    {
        this.props.Remove(PropertyDefinition.IamDefaultPort.Name);
        this.props[PropertyDefinition.DbUser.Name] = "db-user";
        var mockDialect = new Mock<IDialect>();
        mockDialect.Setup(d => d.DefaultPort).Returns(HostSpec.NoPort);
        this.mockPluginService.Setup(s => s.Dialect).Returns(mockDialect.Object);

        _ = await this.oktaAuthPlugin.OpenConnection(new HostSpec(Host, 3306, HostRole.Writer, HostAvailability.Available), this.props, true, this.methodFunc, true);

        this.mockTokenUtility.Verify(
            utility => utility.GenerateAuthenticationTokenAsync(Region, Host, 3306, "db-user", It.IsAny<AWSCredentials?>()),
            Times.Once);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task OpenConnection_WithNoCachedToken_GeneratesToken()
    {
        this.props[PropertyDefinition.DbUser.Name] = "db-user";
        this.iamTokenUtilityGeneratedToken = "generated-token";

        _ = await this.oktaAuthPlugin.OpenConnection(new HostSpec(Host, Port, HostRole.Writer, HostAvailability.Available), this.props, true, this.methodFunc, true);
        Assert.Equal("db-user", this.props[PropertyDefinition.User.Name]);
        Assert.Equal("generated-token", this.props[PropertyDefinition.Password.Name]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task OpenConnection_WithCachedToken_UsesCachedToken()
    {
        OktaAuthPlugin.IamTokenCache.Set(CacheKey("db-user", Host, Port, Region), "cached-token", TimeSpan.FromDays(999)); // doesn't expire

        this.props[PropertyDefinition.DbUser.Name] = "db-user";
        this.iamTokenUtilityGeneratedToken = "incorrect-token";

        _ = await this.oktaAuthPlugin.OpenConnection(new HostSpec(Host, Port, HostRole.Writer, HostAvailability.Available), this.props, true, this.methodFunc, true);

        Assert.Equal("db-user", this.props[PropertyDefinition.User.Name]);
        Assert.Equal("cached-token", this.props[PropertyDefinition.Password.Name]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task OpenConnection_WithExpiredCachedToken_GeneratesToken()
    {
        OktaAuthPlugin.IamTokenCache.Set(CacheKey("db-user", Host, Port, Region), "expired-token", TimeSpan.FromSeconds(1)); // expires in 1 sec

        // wait 2 seconds for token to expire
        await Task.Delay(2000, TestContext.Current.CancellationToken);

        this.props[PropertyDefinition.DbUser.Name] = "db-user";
        this.iamTokenUtilityGeneratedToken = "generated-token";

        _ = await this.oktaAuthPlugin.OpenConnection(new HostSpec(Host, Port, HostRole.Writer, HostAvailability.Available), this.props, true, this.methodFunc, true);

        Assert.Equal("db-user", this.props[PropertyDefinition.User.Name]);
        Assert.Equal("generated-token", this.props[PropertyDefinition.Password.Name]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task OpenConnection_WithPasswordProviderDialect_RegistersProviderAndRemovesPassword()
    {
        var mockDialect = new Mock<ITargetConnectionDialect>();
        mockDialect.Setup(d => d.SupportsPasswordProvider).Returns(true);
        this.mockPluginService.Setup(s => s.TargetConnectionDialect).Returns(mockDialect.Object);

        this.props[PropertyDefinition.DbUser.Name] = "db-user";
        this.iamTokenUtilityGeneratedToken = "generated-token";

        _ = await this.oktaAuthPlugin.OpenConnection(new HostSpec(Host, Port, HostRole.Writer, HostAvailability.Available), this.props, true, this.methodFunc, true);

        // Database user stays in the connection props; password is removed (kept out of the pool key).
        Assert.Equal("db-user", this.props[PropertyDefinition.User.Name]);
        Assert.False(this.props.ContainsKey(PropertyDefinition.Password.Name));

        string cacheKey = CacheKey("db-user", Host, Port, Region);
        Assert.Equal(cacheKey, this.props[PasswordProviderRegistry.ProviderKeyPropertyName]);
        Assert.True(PasswordProviderRegistry.TryGet(cacheKey, out var registration));
        Assert.NotNull(registration);
        Assert.Equal("generated-token", await registration!.Provider(CancellationToken.None));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task OpenConnection_WithDifferentIdpPassword_UsesDifferentCacheKey()
    {
        List<string> identities = this.RecordIdpIdentities();
        this.props[PropertyDefinition.DbUser.Name] = "db-user";

        _ = await this.oktaAuthPlugin.OpenConnection(new HostSpec(Host, Port, HostRole.Writer, HostAvailability.Available), this.props, true, this.methodFunc, true);

        this.props[PropertyDefinition.IdpPassword.Name] = "a-different-idp-password";
        _ = await this.oktaAuthPlugin.OpenConnection(new HostSpec(Host, Port, HostRole.Writer, HostAvailability.Available), this.props, true, this.methodFunc, true);

        Assert.Equal(2, identities.Count);
        Assert.NotEqual(identities[0], identities[1]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public async Task OpenConnection_WithSamePropsOnOtherIdpPlugin_UsesDifferentCacheKey()
    {
        List<string> identities = this.RecordIdpIdentities();
        this.props[PropertyDefinition.DbUser.Name] = "db-user";
        var federatedAuthPlugin = new FederatedAuthPlugin(
            this.mockPluginService.Object, this.mockCredentialsProviderFactory.Object, this.mockTokenUtility.Object);

        _ = await this.oktaAuthPlugin.OpenConnection(new HostSpec(Host, Port, HostRole.Writer, HostAvailability.Available), this.props, true, this.methodFunc, true);
        _ = await federatedAuthPlugin.OpenConnection(new HostSpec(Host, Port, HostRole.Writer, HostAvailability.Available), this.props, true, this.methodFunc, true);

        Assert.Equal(2, identities.Count);
        Assert.NotEqual(identities[0], identities[1]);
    }

    private static string CacheKey(string user, string hostname, int port, string region)
    {
        return $"{user}:{hostname}:{port}:{region}";
    }

    /// <summary>
    /// Re-points the mocked token utility at a key that carries the identity it was handed, and
    /// returns the list the identities are recorded in, in call order.
    /// </summary>
    private List<string> RecordIdpIdentities()
    {
        List<string> identities = [];
        this.mockTokenUtility.Setup(
            utility => utility.GetCacheKey(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<int>(), It.IsAny<string>(), It.IsAny<string>()))
            .Returns((string user, string hostname, int port, string region, string idpIdentity) =>
            {
                identities.Add(idpIdentity);
                return $"{CacheKey(user, hostname, port, region)}:{idpIdentity}";
            });
        return identities;
    }
}
