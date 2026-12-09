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

using AwsWrapperDataProvider.Driver.Configuration;
using AwsWrapperDataProvider.Driver.ConnectionProviders;
using AwsWrapperDataProvider.Driver.Plugins.AuroraConnectionTracker;
using AwsWrapperDataProvider.Driver.Plugins.AuroraInitialConnectionStrategy;
using AwsWrapperDataProvider.Driver.Plugins.BlueGreenConnection;
using AwsWrapperDataProvider.Driver.Plugins.ConnectionLifetime;
using AwsWrapperDataProvider.Driver.Plugins.ConnectTime;
using AwsWrapperDataProvider.Driver.Plugins.Efm;
using AwsWrapperDataProvider.Driver.Plugins.ExecutionTime;
using AwsWrapperDataProvider.Driver.Plugins.Failover;
using AwsWrapperDataProvider.Driver.Plugins.GdbFailover;
using AwsWrapperDataProvider.Driver.Plugins.Limitless;
using AwsWrapperDataProvider.Driver.Plugins.ReadWriteSplitting;
using AwsWrapperDataProvider.Driver.Utils;
using Microsoft.Extensions.Logging;

namespace AwsWrapperDataProvider.Driver.Plugins;

public class ConnectionPluginChainBuilder
{
    internal const int WeightRelativeToPriorPlugin = -1;

    private static readonly ILogger<ConnectionPluginChainBuilder> Logger = LoggerUtils.GetLogger<ConnectionPluginChainBuilder>();

    private static readonly Dictionary<string, Lazy<IConnectionPluginFactory>?> PluginFactoryTypesByCode = new()
    {
            { PluginCodes.ConnectionLifetime, new Lazy<IConnectionPluginFactory>(() => new ConnectionLifetimePluginFactory()) },
            { PluginCodes.CustomEndpoint, null },
            { PluginCodes.BlueGreenConnection, new Lazy<IConnectionPluginFactory>(() => new BlueGreenConnectionPluginFactory()) },
            { PluginCodes.InitialConnection, new Lazy<IConnectionPluginFactory>(() => new AuroraInitialConnectionStrategyPluginFactory()) },
            { PluginCodes.AuroraConnectionTracker, new Lazy<IConnectionPluginFactory>(() => new AuroraConnectionTrackerPluginFactory()) },
            { PluginCodes.ReadWriteSplitting, new Lazy<IConnectionPluginFactory>(() => new ReadWriteSplittingPluginFactory()) },
            { PluginCodes.GdbReadWriteSplitting, new Lazy<IConnectionPluginFactory>(() => new GdbReadWriteSplittingPluginFactory()) },
            { PluginCodes.Failover, new Lazy<IConnectionPluginFactory>(() => new FailoverPluginFactory()) },
            { PluginCodes.GdbFailover, new Lazy<IConnectionPluginFactory>(() => new GdbFailoverPluginFactory()) },
            { PluginCodes.HostMonitoring, new Lazy<IConnectionPluginFactory>(() => new HostMonitoringPluginFactory()) },
            { PluginCodes.Limitless, new Lazy<IConnectionPluginFactory>(() => new LimitlessConnectionPluginFactory()) },
            { PluginCodes.Iam, null },
            { PluginCodes.SecretsManager, null },
            { PluginCodes.FederatedAuth, null },
            { PluginCodes.Okta, null },
            { PluginCodes.KmsEncryption, null },
            { PluginCodes.ConnectTime, new Lazy<IConnectionPluginFactory>(() => new ConnectTimePluginFactory()) },
            { PluginCodes.ExecutionTime, new Lazy<IConnectionPluginFactory>(() => new ExecutionTimePluginFactory()) },
    };

    private static readonly Dictionary<string, int> PluginWeightByPluginFactoryType = new()
    {
        { PluginCodes.ConnectionLifetime, 50 },
        { PluginCodes.BlueGreenConnection, 200 },
        { PluginCodes.CustomEndpoint, 380 },
        { PluginCodes.InitialConnection, 390 },
        { PluginCodes.AuroraConnectionTracker, 400 },
        { PluginCodes.ReadWriteSplitting, 600 },
        { PluginCodes.GdbReadWriteSplitting, 650 },
        { PluginCodes.Failover, 700 },
        { PluginCodes.GdbFailover, 750 },
        { PluginCodes.HostMonitoring, 800 },
        { PluginCodes.Limitless, 950 },
        { PluginCodes.Iam, 1000 },
        { PluginCodes.SecretsManager, 1100 },
        { PluginCodes.FederatedAuth, 1200 },
        { PluginCodes.Okta, 1300 },
        { PluginCodes.KmsEncryption, 1400 },
        { PluginCodes.ConnectTime, WeightRelativeToPriorPlugin },
        { PluginCodes.ExecutionTime, WeightRelativeToPriorPlugin },
    };

    internal static IReadOnlyDictionary<string, int> PluginWeights => PluginWeightByPluginFactoryType;

    public string[] GetPluginCodes(FullServicesContainer servicesContainer, Dictionary<string, string> props)
    {
        string pluginsCodes = servicesContainer.PluginService.TargetConnectionDialect.GetPluginCodesOrDefault(props);
        string[] pluginsCodesArray = [.. pluginsCodes.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries)];
        return pluginsCodesArray;
    }

    public IList<IConnectionPlugin> GetPlugins(
        FullServicesContainer servicesContainer,
        IConnectionProvider defaultConnectionProvider,
        IConnectionProvider? effectiveConnectionProvider,
        Dictionary<string, string> props,
        ConfigurationProfile? configurationProfile)
    {
        List<IConnectionPluginFactory> pluginFactories;

        if (configurationProfile is { PluginFactories: not null })
        {
            pluginFactories = configurationProfile.PluginFactories;
        }
        else
        {
            string[] pluginsCodesArray = this.GetPluginCodes(servicesContainer, props);

            Dictionary<IConnectionPluginFactory, int> pluginWeightByPluginFactory = [];

            foreach (string pluginCode in pluginsCodesArray)
            {
                if (!PluginFactoryTypesByCode.TryGetValue(pluginCode, out Lazy<IConnectionPluginFactory>? factory))
                {
                    throw new Exception(string.Format(Properties.Resources.Error_UnknownPluginCode, pluginCode));
                }

                if (factory == null)
                {
                    throw new Exception(string.Format(Properties.Resources.Error_UnableToLoadPlugin, pluginCode));
                }

                int factoryWeight = PluginWeightByPluginFactoryType.GetValueOrDefault(pluginCode, WeightRelativeToPriorPlugin);
                pluginWeightByPluginFactory.Add(factory.Value, factoryWeight);
            }

            if (pluginWeightByPluginFactory.Count > 1 && PropertyDefinition.AutoSortPluginOrder.GetBoolean(props))
            {
                pluginFactories = this.SortPluginFactories(pluginWeightByPluginFactory);
            }
            else
            {
                pluginFactories = [.. pluginWeightByPluginFactory.Keys];
            }
        }

        List<IConnectionPlugin> plugins = [
            .. pluginFactories.Select(factory => factory.GetInstance(servicesContainer, props)),
            new DefaultConnectionPlugin(servicesContainer.PluginService, defaultConnectionProvider, effectiveConnectionProvider)
        ];

        return plugins;
    }

    private List<IConnectionPluginFactory> SortPluginFactories(Dictionary<IConnectionPluginFactory, int> pluginWeightByPluginFactory)
    {
        int lastWeight = 0;
        return [.. pluginWeightByPluginFactory.OrderBy(pluginWeightFactoryPair =>
            {
                int pluginWeight = pluginWeightFactoryPair.Value;

                if (pluginWeight == WeightRelativeToPriorPlugin)
                {
                    lastWeight++;
                    return lastWeight;
                }

                lastWeight = pluginWeight;
                return pluginWeight;
            })
            .Select(pluginWeightFactoryPair => pluginWeightFactoryPair.Key)];
    }

    public static void RegisterPluginFactory<T>(string pluginCode)
        where T : IConnectionPluginFactory, new()
    {
        PluginFactoryTypesByCode[pluginCode] = new Lazy<IConnectionPluginFactory>(() => new T());
    }
}
