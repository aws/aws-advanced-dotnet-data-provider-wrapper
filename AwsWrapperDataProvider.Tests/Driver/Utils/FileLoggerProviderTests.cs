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

using AwsWrapperDataProvider.Driver.HostInfo;
using AwsWrapperDataProvider.Driver.Utils;
using Microsoft.Extensions.Logging;

namespace AwsWrapperDataProvider.Tests.Driver.Utils;

public class FileLoggerProviderTests : IDisposable
{
    private readonly string directory = Path.Combine(Path.GetTempPath(), "file-logger-tests-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(this.directory))
        {
            Directory.Delete(this.directory, recursive: true);
        }
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void CreateLogger_LoggersCreatedInDifferentSeconds_WriteToOneFile()
    {
        var provider = new FileLoggerProvider(this.directory);

        var first = provider.CreateLogger("First");
        WaitForNextSecond();
        var second = provider.CreateLogger("Second");

        first.LogInformation("from first");
        second.LogInformation("from second");

        var file = Assert.Single(Directory.GetFiles(this.directory));
        var lines = File.ReadAllLines(file);
        Assert.Contains(lines, line => line.EndsWith("[Information] First: from first"));
        Assert.Contains(lines, line => line.EndsWith("[Information] Second: from second"));
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void CreateLogger_NamesFileWithProcessId()
    {
        var provider = new FileLoggerProvider(this.directory);

        provider.CreateLogger("Category");

        var file = Path.GetFileName(Assert.Single(Directory.GetFiles(this.directory)));
        Assert.StartsWith("aws-dotnet-data-provider-wrapper-log-", file);
        Assert.EndsWith($"-{Environment.ProcessId}.log", file);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void Log_MonitoringLogWithHostThroughLoggerFactory_WritesHostScope()
    {
        using var factory = LoggerFactory.Create(builder => builder.AddProvider(new FileLoggerProvider(this.directory)));
        var logger = factory.CreateLogger("Monitor");
        var hostSpec = new HostSpecBuilder().WithHost("monitored-host").Build();

        LoggerUtils.MonitoringLogWithHost(hostSpec, logger, LogLevel.Information, "inside scope");
        logger.LogInformation("outside scope");

        var lines = File.ReadAllLines(Assert.Single(Directory.GetFiles(this.directory)));
        Assert.Equal(2, lines.Length);
        Assert.EndsWith($"[Information] Monitor: inside scope => Monitoring node: {hostSpec}", lines[0]);
        Assert.EndsWith("[Information] Monitor: outside scope", lines[1]);
    }

    [Fact]
    [Trait("Category", "Unit")]
    public void Log_NestedScopesOnProviderLogger_WritesScopesOutermostFirst()
    {
        var logger = new FileLoggerProvider(this.directory).CreateLogger("Category");

        using (logger.BeginScope("outer"))
        using (logger.BeginScope("inner"))
        {
            logger.LogInformation("message");
        }

        logger.LogInformation("after");

        var lines = File.ReadAllLines(Assert.Single(Directory.GetFiles(this.directory)));
        Assert.Equal(2, lines.Length);
        Assert.EndsWith("[Information] Category: message => outer => inner", lines[0]);
        Assert.EndsWith("[Information] Category: after", lines[1]);
    }

    // The file name has one-second resolution, so a logger created after this returns would have been
    // given a different file name before the provider started sharing one.
    private static void WaitForNextSecond()
    {
        var start = DateTime.Now.Second;
        while (DateTime.Now.Second == start)
        {
            Thread.Sleep(20);
        }
    }
}
