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

using Amazon.Runtime;

namespace AwsWrapperDataProvider.Plugin.FederatedAuth.FederatedAuth;

public interface ITokenUtility
{
    /// <summary>
    /// Builds the cache key for a generated token from the endpoint alone.
    /// </summary>
    /// <param name="user">The database user the token is generated for.</param>
    /// <param name="hostname">The endpoint host.</param>
    /// <param name="port">The endpoint port.</param>
    /// <param name="region">The region the token is signed for.</param>
    /// <returns>The cache key.</returns>
    [Obsolete("A token cached under this key can be served to a connection whose identity provider login resolves to different credentials, which the token was never generated for. Use the overload that takes an identity provider identity.")]
    public string GetCacheKey(string user, string hostname, int port, string region);

    /// <summary>
    /// Builds the cache key for a generated token from the endpoint and the identity of the identity
    /// provider login behind the credentials that sign it, so an entry is only served to a connection
    /// whose login resolves to those same credentials.
    /// </summary>
    /// <param name="user">The database user the token is generated for.</param>
    /// <param name="hostname">The endpoint host.</param>
    /// <param name="port">The endpoint port.</param>
    /// <param name="region">The region the token is signed for.</param>
    /// <param name="idpIdentity">The identity provider login identity, from <c>AuthCacheKey.Identity</c>.</param>
    /// <returns>The cache key.</returns>
    public string GetCacheKey(string user, string hostname, int port, string region, string idpIdentity)
    {
#pragma warning disable CS0618
        return this.GetCacheKey(user, hostname, port, region) + ":" + idpIdentity;
#pragma warning restore CS0618
    }

    public Task<string> GenerateAuthenticationTokenAsync(string region, string hostname, int port, string user, AWSCredentials? credentials);
}
