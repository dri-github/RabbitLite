using RabbitMQ.Client;

namespace RabbitLite.Connections;

/// <summary>
/// Manages named RabbitMQ TCP connections with optional publisher/consumer isolation.
/// </summary>
public interface IRabbitConnectionManager : IAsyncDisposable
{
    /// <summary>
    /// Gets or creates an open RabbitMQ connection for the given configuration name.
    /// </summary>
    Task<IConnection> GetConnectionAsync(string connectionName = "Default", CancellationToken ct = default);

    /// <summary>
    /// Gets or creates an open RabbitMQ connection for the given configuration name and role.
    /// </summary>
    Task<IConnection> GetConnectionAsync(
        string connectionName,
        RabbitConnectionRole role,
        CancellationToken ct = default);

    /// <summary>
    /// Returns a snapshot of currently tracked connections keyed by effective connection name.
    /// </summary>
    IReadOnlyDictionary<string, IConnection> GetActiveConnections();
}
