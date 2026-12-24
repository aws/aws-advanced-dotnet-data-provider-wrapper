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

using System.Text;
using Microsoft.Extensions.Logging;

namespace AwsWrapperDataProvider.Driver.Utils;

public class FileLogger : ILogger
{
    private readonly string categoryName;
    private readonly string filePath;
    private readonly object lockObject;

    /// <summary>
    /// Initializes a new instance of the <see cref="FileLogger"/> class, which writes to a file of its
    /// own in <paramref name="directory"/>. The loggers that <see cref="FileLoggerProvider"/> creates
    /// share one file instead.
    /// </summary>
    public FileLogger(string categoryName, string directory, object lockObject)
        : this(categoryName, CreateFilePath(directory), lockObject, new LoggerExternalScopeProvider())
    {
    }

    internal FileLogger(string categoryName, string filePath, object lockObject, IExternalScopeProvider scopeProvider)
    {
        this.categoryName = categoryName;
        this.filePath = filePath;
        this.lockObject = lockObject;
        this.ScopeProvider = scopeProvider;
        this.EnsureDirectoryAndFileExists();
    }

    internal IExternalScopeProvider ScopeProvider { get; set; }

    public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull
    {
        return this.ScopeProvider.Push(state);
    }

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        if (!this.IsEnabled(logLevel))
        {
            return;
        }

        var message = new StringBuilder()
            .Append($"{DateTime.UtcNow:yyyy-MM-dd HH:mm:ss.fff} [{logLevel}] {this.categoryName}: {formatter(state, exception)}");

        // The scopes follow the message, so every line still starts "<timestamp> [<level>] <category>: ".
        this.ScopeProvider.ForEachScope((scope, builder) => builder.Append(" => ").Append(scope), message);

        if (exception != null)
        {
            message.Append(Environment.NewLine).Append(exception);
        }

        message.Append(Environment.NewLine);

        lock (this.lockObject)
        {
            File.AppendAllText(this.filePath, message.ToString());
        }
    }

    /// <summary>
    /// The log file path for a logger or provider created now. The process id keeps processes that
    /// start in the same second from sharing a file, for example test projects that run together and
    /// write to the same <c>LOG_DIRECTORY_PATH</c>.
    /// </summary>
    internal static string CreateFilePath(string directory) =>
        Path.Combine(
            Path.GetFullPath(directory),
            $"aws-dotnet-data-provider-wrapper-log-{DateTime.Now:yyyyMMdd-HHmmss}-{Environment.ProcessId}.log");

    private void EnsureDirectoryAndFileExists()
    {
        lock (this.lockObject)
        {
            var directory = Path.GetDirectoryName(this.filePath);
            if (!string.IsNullOrEmpty(directory) && !Directory.Exists(directory))
            {
                Directory.CreateDirectory(directory);
            }

            if (!File.Exists(this.filePath))
            {
                File.Create(this.filePath).Dispose();
            }
        }
    }
}
