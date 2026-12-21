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

using AwsWrapperDataProvider.Driver.Auth;

namespace AwsWrapperDataProvider.Tests.Driver.Auth;

public class AuthCacheKeyTests
{
    [Fact]
    [Trait("Category", "Unit")]
    public void Build_WithSeparatorInAComponent_DoesNotCollideWithAnotherComponentList()
    {
        // Without escaping both of these would join to "a:b:c".
        Assert.NotEqual(AuthCacheKey.Build("a:b", "c"), AuthCacheKey.Build("a", "b:c"));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void Build_WithEscapeCharacterInAComponent_DoesNotCollideWithAnotherComponentList()
    {
        Assert.NotEqual(AuthCacheKey.Build("a\\", "b"), AuthCacheKey.Build("a", "b"));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void Identity_WithSameValues_IsStableWithinTheProcess()
    {
        Assert.Equal(AuthCacheKey.Identity("a", "b"), AuthCacheKey.Identity("a", "b"));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void Identity_WithDifferentValues_Differs()
    {
        Assert.NotEqual(AuthCacheKey.Identity("a", "b"), AuthCacheKey.Identity("a", "c"));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void Identity_WithTheSameValuesRegrouped_Differs()
    {
        // The values are NUL-separated, so a boundary between two of them is itself part of what is
        // digested.
        Assert.NotEqual(AuthCacheKey.Identity("ab", "c"), AuthCacheKey.Identity("a", "bc"));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void Identity_DoesNotCarryTheValuesItDigests()
    {
        string identity = AuthCacheKey.Identity("an-access-key-id", "a-secret-access-key");

        Assert.DoesNotContain("an-access-key-id", identity, StringComparison.Ordinal);
        Assert.DoesNotContain("a-secret-access-key", identity, StringComparison.Ordinal);
    }
}
