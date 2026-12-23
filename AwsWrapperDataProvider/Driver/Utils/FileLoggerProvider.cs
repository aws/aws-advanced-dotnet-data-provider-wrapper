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

using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace AwsWrapperDataProvider.Driver.Utils;

public class FileLoggerProvider : ILoggerProvider, ISupportExternalScope
{
    private readonly Lazy<string> filePath;
    private readonly object lockObject = new();
    private readonly ConcurrentDictionary<string, FileLogger> loggers = new();
    private IExternalScopeProvider scopeProvider = new LoggerExternalScopeProvider();

    public FileLoggerProvider(string directory)
    {
        // Every logger of this provider writes to this one file. Loggers are created as each wrapper
        // type is first used, so a file named per logger would split one run across many files.
        // The path is resolved on first use rather than here: LoggerUtils constructs this provider
        // even when file logging is off, and an unusable LOG_DIRECTORY_PATH must not fail that.
        this.filePath = new Lazy<string>(() => FileLogger.CreateFilePath(directory));
    }

    public ILogger CreateLogger(string categoryName) =>
        this.loggers.GetOrAdd(
            categoryName,
            name => new FileLogger(name, this.filePath.Value, this.lockObject, this.scopeProvider));

    /// <summary>
    /// Called by a <see cref="LoggerFactory"/> when the provider is added to it. From then on the
    /// factory pushes <c>BeginScope</c> state into <paramref name="scopeProvider"/> instead of calling
    /// <see cref="FileLogger.BeginScope{TState}"/>, so the loggers have to read their scopes from it.
    /// </summary>
    public void SetScopeProvider(IExternalScopeProvider scopeProvider)
    {
        this.scopeProvider = scopeProvider;
        foreach (var logger in this.loggers.Values)
        {
            logger.ScopeProvider = scopeProvider;
        }
    }

    public void Dispose() { }
}
