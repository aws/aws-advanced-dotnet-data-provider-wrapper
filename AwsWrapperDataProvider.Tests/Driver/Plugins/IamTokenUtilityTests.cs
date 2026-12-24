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

using AwsWrapperDataProvider.Plugin.Iam.Iam;

namespace AwsWrapperDataProvider.Tests.Driver.Plugins;

public class IamTokenUtilityTests
{
    private static readonly string User = "iam-user";
    private static readonly string Region = "us-east-2";
    private static readonly string Host = $"fake.host.{Region}.rds.amazonaws.com";
    private static readonly int Port = 5432;

    private readonly IamTokenUtility iamTokenUtility = new();

    [Fact]
    [Trait("Category", "Unit")]
    public void GetCacheKey_WithDifferentCredentialsIdentity_ProducesDifferentKeys()
    {
        // Two connections agreeing on the endpoint but signing with different credentials must land
        // on different keys: the token under one of them was never generated for the other.
        Assert.NotEqual(
            this.iamTokenUtility.GetCacheKey(User, Host, Port, Region, "identity-of-the-first"),
            this.iamTokenUtility.GetCacheKey(User, Host, Port, Region, "identity-of-the-second"));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void GetCacheKey_WithSameArguments_IsStable()
    {
        Assert.Equal(
            this.iamTokenUtility.GetCacheKey(User, Host, Port, Region, "an-identity"),
            this.iamTokenUtility.GetCacheKey(User, Host, Port, Region, "an-identity"));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void GetCacheKey_WithSeparatorInTheUser_DoesNotCollideWithAnotherEndpoint()
    {
        // A database user may contain the component separator, so two endpoints that differ only in
        // where that separator falls must still produce different keys.
        Assert.NotEqual(
            this.iamTokenUtility.GetCacheKey($"{User}:{Host}", string.Empty, Port, Region, "an-identity"),
            this.iamTokenUtility.GetCacheKey(User, Host, Port, Region, "an-identity"));
    }
}
