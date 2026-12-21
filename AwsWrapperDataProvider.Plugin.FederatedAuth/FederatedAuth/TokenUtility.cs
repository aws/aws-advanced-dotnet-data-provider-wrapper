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

using System.Globalization;
using Amazon;
using Amazon.RDS.Util;
using Amazon.Runtime;
using AwsWrapperDataProvider.Driver.Auth;
using AwsWrapperDataProvider.Properties;

namespace AwsWrapperDataProvider.Plugin.FederatedAuth.FederatedAuth;

public class TokenUtility : ITokenUtility
{
    // Distinguishes these keys from those of the other authentication plugins, which register their
    // password providers in the same process-wide PasswordProviderRegistry. Which identity provider
    // the key belongs to is carried by the identity component.
    private const string CacheKeyScope = "federatedauth";

    /// <inheritdoc/>
    [Obsolete("A token cached under this key can be served to a connection whose identity provider login resolves to different credentials, which the token was never generated for. Use the overload that takes an identity provider identity.")]
    public string GetCacheKey(string user, string hostname, int port, string region)
    {
        return user + ":" + hostname + ":" + port + ":" + region;
    }

    /// <inheritdoc/>
    public string GetCacheKey(string user, string hostname, int port, string region, string idpIdentity)
    {
        return AuthCacheKey.Build(CacheKeyScope, region, hostname, port.ToString(CultureInfo.InvariantCulture), user, idpIdentity);
    }

    public async Task<string> GenerateAuthenticationTokenAsync(string region, string hostname, int port, string user, AWSCredentials? credentials)
    {
        try
        {
            RegionEndpoint regionEndpoint = RegionEndpoint.GetBySystemName(region);

            if (credentials != null)
            {
                return await RDSAuthTokenGenerator.GenerateAuthTokenAsync(credentials, regionEndpoint, hostname, port, user);
            }
            else
            {
                // load aws credentials from system if possible
                return RDSAuthTokenGenerator.GenerateAuthToken(regionEndpoint, hostname, port, user);
            }
        }
        catch (Exception ex)
        {
            throw new Exception(Resources.TokenUtility_TokenGenerationFailed, ex);
        }
    }
}
