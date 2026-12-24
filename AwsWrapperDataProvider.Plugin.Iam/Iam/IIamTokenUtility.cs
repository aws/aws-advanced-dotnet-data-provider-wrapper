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

namespace AwsWrapperDataProvider.Plugin.Iam.Iam;

public interface IIamTokenUtility
{
    /// <summary>
    /// Builds the cache key for a generated token from the endpoint alone.
    /// </summary>
    /// <param name="user">The database user the token is generated for.</param>
    /// <param name="hostname">The endpoint host.</param>
    /// <param name="port">The endpoint port.</param>
    /// <param name="region">The region the token is signed for.</param>
    /// <returns>The cache key.</returns>
    [Obsolete("A token cached under this key can be served to a connection that signs with different credentials, which the token was never generated for. Use the overload that takes a credentials identity.")]
    public string GetCacheKey(string user, string hostname, int port, string region);

    /// <summary>
    /// Builds the cache key for a generated token from the endpoint and the identity of the
    /// credentials that sign it, so an entry is only served to a connection signing with those same
    /// credentials.
    /// </summary>
    /// <param name="user">The database user the token is generated for.</param>
    /// <param name="hostname">The endpoint host.</param>
    /// <param name="port">The endpoint port.</param>
    /// <param name="region">The region the token is signed for.</param>
    /// <param name="credentialsIdentity">The signing identity, from <c>AwsCredentialsManager.GetCredentialsIdentityAsync</c>.</param>
    /// <returns>The cache key.</returns>
    public string GetCacheKey(string user, string hostname, int port, string region, string credentialsIdentity)
    {
#pragma warning disable CS0618
        return this.GetCacheKey(user, hostname, port, region) + ":" + credentialsIdentity;
#pragma warning restore CS0618
    }

    /// <summary>
    /// Generates a database authentication token for the endpoint.
    /// </summary>
    /// <param name="region">The region to sign the token for.</param>
    /// <param name="hostname">The endpoint host.</param>
    /// <param name="port">The endpoint port.</param>
    /// <param name="user">The database user.</param>
    /// <param name="credentials">The credentials to sign with, or <c>null</c> for the AWS SDK default credentials chain.</param>
    /// <returns>The token.</returns>
    public Task<string> GenerateAuthenticationTokenAsync(string region, string hostname, int port, string user, AWSCredentials? credentials);
}
