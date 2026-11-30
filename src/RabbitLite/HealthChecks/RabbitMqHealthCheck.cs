using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitLite.Configuration;
using RabbitLite.Connections;

namespace RabbitLite.HealthChecks;

/// <summary>
/// ASP.NET Core <see cref="IHealthCheck"/> verifying that configured RabbitMQ connections are open.
/// </summary>
public sealed class RabbitMqHealthCheck(
    IRabbitConnectionManager connectionManager,
    IOptions<RabbitMqOptions> options,
    string? connectionName = null) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var opts = options.Value;
        var data = new Dictionary<string, object>(StringComparer.Ordinal);

        try
        {
            IReadOnlyCollection<string> targetNames;
            if (connectionName is not null)
            {
                if (!opts.Connections.ContainsKey(connectionName))
                    return HealthCheckResult.Unhealthy($"RabbitMQ connection '{connectionName}' is not configured.");

                targetNames = [connectionName];
            }
            else
            {
                if (opts.Connections.Count == 0)
                    return HealthCheckResult.Unhealthy("No RabbitMQ connections are configured.");

                targetNames = opts.Connections.Keys;
            }

            var active = connectionManager.GetActiveConnections();
            var allOpen = true;

            foreach (var cfgName in targetNames)
            {
                var foundActive = false;

                foreach (var (key, conn) in active)
                {
                    if (!BelongsToConfig(key, cfgName))
                        continue;

                    foundActive = true;
                    data[key] = conn.IsOpen ? "Open" : "Closed";
                    if (!conn.IsOpen)
                        allOpen = false;
                }

                if (!foundActive)
                {
                    var role = InferRole(opts, cfgName);
                    var conn = await connectionManager
                        .GetConnectionAsync(cfgName, role, cancellationToken)
                        .ConfigureAwait(false);

                    var effectiveKey = opts.SeparatePublisherAndConsumerConnections
                        ? role switch
                        {
                            RabbitConnectionRole.Publisher => $"{cfgName}_pub",
                            RabbitConnectionRole.Consumer => $"{cfgName}_sub",
                            _ => cfgName
                        }
                        : cfgName;

                    data[effectiveKey] = conn.IsOpen ? "Open" : "Closed";
                    if (!conn.IsOpen)
                        allOpen = false;
                }
            }

            return allOpen
                ? HealthCheckResult.Healthy("RabbitMQ connection(s) are open.", data)
                : HealthCheckResult.Unhealthy("One or more RabbitMQ connections are closed.", data: data);
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy("RabbitMQ health check failed.", ex, data);
        }
    }

    private static bool BelongsToConfig(string activeKey, string configName)
        => string.Equals(activeKey, configName, StringComparison.Ordinal)
           || string.Equals(activeKey, $"{configName}_pub", StringComparison.Ordinal)
           || string.Equals(activeKey, $"{configName}_sub", StringComparison.Ordinal);

    private static RabbitConnectionRole InferRole(RabbitMqOptions opts, string connectionName)
    {
        if (opts.Publishers.Values.Any(p => string.Equals(p.Connection, connectionName, StringComparison.Ordinal)))
            return RabbitConnectionRole.Publisher;

        if (opts.Topology.Queues.Values.Any(q => string.Equals(q.Connection, connectionName, StringComparison.Ordinal)))
            return RabbitConnectionRole.Consumer;

        return RabbitConnectionRole.Default;
    }
}
