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

using System.Security.Cryptography;
using System.Text;

namespace AwsWrapperDataProvider.Driver.Auth;

/// <summary>
/// Builds the keys that the authentication plugins use for their token and secret caches and for
/// their <see cref="PasswordProviderRegistry"/> registrations.
/// <para>
/// A cached token or secret may only be served to a second connection when that connection would
/// have produced the same value, so every input that decides what gets cached belongs in the key.
/// Inputs derived from credential material go in through <see cref="Identity"/>, which digests them:
/// a key travels in the connection properties under
/// <see cref="PasswordProviderRegistry.ProviderKeyPropertyName"/>, so it reaches the target driver
/// and anything that records a connection string.
/// </para>
/// </summary>
public static class AuthCacheKey
{
    /// <summary>
    /// Keying material for <see cref="Identity"/>: 32 random bytes generated once per process. A
    /// digest only has to be comparable with other digests from the same process, which is the
    /// lifetime of every cache it keys, and keying it randomly means a digest that reaches a log
    /// cannot be reproduced from a guess at the values behind it.
    /// </summary>
    private static readonly byte[] IdentityKey = RandomNumberGenerator.GetBytes(32);

    /// <summary>
    /// Joins the given components into a cache key, escaping each one so that two different component
    /// lists cannot produce the same key.
    /// </summary>
    /// <param name="components">The components, in a fixed order. A <c>null</c> component is treated as empty.</param>
    /// <returns>The cache key.</returns>
    public static string Build(params string?[] components)
    {
        return string.Join(':', components.Select(Escape));
    }

    /// <summary>
    /// Digests the given values into a single cache-key component that tells them apart from any
    /// other values without carrying them. The values are NUL-separated, so two different value
    /// lists cannot produce the same component.
    /// </summary>
    /// <param name="values">The values, in a fixed order. A <c>null</c> value is treated as empty.</param>
    /// <returns>The base64-encoded digest.</returns>
    public static string Identity(params string?[] values)
    {
        byte[] message = Encoding.UTF8.GetBytes(string.Join('\0', values.Select(value => value ?? string.Empty)));
        return Convert.ToBase64String(HMACSHA256.HashData(IdentityKey, message));
    }

    private static string Escape(string? component)
    {
        return (component ?? string.Empty)
            .Replace("\\", "\\\\", StringComparison.Ordinal)
            .Replace(":", "\\:", StringComparison.Ordinal);
    }
}
