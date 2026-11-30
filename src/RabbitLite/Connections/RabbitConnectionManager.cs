using System.Collections.Concurrent;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitLite.Configuration;

namespace RabbitLite.Connections;

/// <summary>
/// Thread-safe manager for RabbitMQ connections supporting separate publisher (<c>_pub</c>)
/// and consumer (<c>_sub</c>) TCP connections to prevent TCP backpressure deadlocks.
/// </summary>
public sealed class RabbitConnectionManager : IRabbitConnectionManager
{
    private readonly RabbitMqOptions _options;
    private readonly Func<ConnectionOptions, string, CancellationToken, Task<IConnection>> _connectionFactory;
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _locks = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, IConnection> _connections = new(StringComparer.Ordinal);
    private int _disposed;

    public RabbitConnectionManager(IOptions<RabbitMqOptions> options)
        : this(options, CreateRabbitConnectionAsync)
    {
    }

    internal RabbitConnectionManager(
        IOptions<RabbitMqOptions> options,
        Func<ConnectionOptions, string, CancellationToken, Task<IConnection>> connectionFactory)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(connectionFactory);

        _options = options.Value;
        _connectionFactory = connectionFactory;
    }

    public Task<IConnection> GetConnectionAsync(string connectionName = "Default", CancellationToken ct = default)
        => GetConnectionAsync(connectionName, RabbitConnectionRole.Default, ct);

    public async Task<IConnection> GetConnectionAsync(
        string connectionName,
        RabbitConnectionRole role,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        var effectiveKey = ResolveConnectionKey(connectionName, role);

        if (_connections.TryGetValue(effectiveKey, out var existing) && existing.IsOpen)
            return existing;

        var semaphore = _locks.GetOrAdd(effectiveKey, static _ => new SemaphoreSlim(1, 1));
        await semaphore.WaitAsync(ct).ConfigureAwait(false);

        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            if (_connections.TryGetValue(effectiveKey, out existing) && existing.IsOpen)
                return existing;

            if (existing is not null)
            {
                await SafeDisposeConnectionAsync(existing).ConfigureAwait(false);
            }

            if (!_options.Connections.TryGetValue(connectionName, out var connOpts))
                throw new InvalidOperationException($"RabbitMQ connection '{connectionName}' is not configured.");

            var clientProvidedName = ResolveClientProvidedName(connOpts, effectiveKey, role);
            var connection = await _connectionFactory(connOpts, clientProvidedName, ct).ConfigureAwait(false);
            _connections[effectiveKey] = connection;
            return connection;
        }
        finally
        {
            semaphore.Release();
        }
    }

    public IReadOnlyDictionary<string, IConnection> GetActiveConnections()
        => new Dictionary<string, IConnection>(_connections, StringComparer.Ordinal);

    internal string ResolveConnectionKey(string connectionName, RabbitConnectionRole role)
    {
        if (!_options.SeparatePublisherAndConsumerConnections)
            return connectionName;

        return role switch
        {
            RabbitConnectionRole.Publisher => $"{connectionName}_pub",
            RabbitConnectionRole.Consumer => $"{connectionName}_sub",
            _ => connectionName
        };
    }

    private string ResolveClientProvidedName(ConnectionOptions connOpts, string effectiveKey, RabbitConnectionRole role)
    {
        if (string.IsNullOrWhiteSpace(connOpts.ClientProvidedName))
            return effectiveKey;

        if (!_options.SeparatePublisherAndConsumerConnections)
            return connOpts.ClientProvidedName;

        return role switch
        {
            RabbitConnectionRole.Publisher => $"{connOpts.ClientProvidedName}_pub",
            RabbitConnectionRole.Consumer => $"{connOpts.ClientProvidedName}_sub",
            _ => connOpts.ClientProvidedName
        };
    }

    private static Task<IConnection> CreateRabbitConnectionAsync(
        ConnectionOptions connOpts,
        string clientProvidedName,
        CancellationToken ct)
    {
        var factory = new ConnectionFactory
        {
            HostName = connOpts.HostName,
            Port = connOpts.Port,
            VirtualHost = connOpts.VirtualHost,
            UserName = connOpts.UserName,
            Password = connOpts.Password,
            AutomaticRecoveryEnabled = connOpts.AutomaticRecoveryEnabled,
            TopologyRecoveryEnabled = connOpts.TopologyRecoveryEnabled,
            NetworkRecoveryInterval = connOpts.NetworkRecoveryInterval
        };

        if (connOpts.RequestedHeartbeat.HasValue)
            factory.RequestedHeartbeat = connOpts.RequestedHeartbeat.Value;

        return factory.CreateConnectionAsync(clientProvidedName, ct);
    }

    private static async ValueTask SafeDisposeConnectionAsync(IConnection connection)
    {
        try
        {
            if (connection.IsOpen)
                await connection.CloseAsync().ConfigureAwait(false);
        }
        catch
        {
            // Ignore close errors when tearing down an already broken connection.
        }

        try
        {
            await connection.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
            // Ignore dispose errors on teardown.
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        foreach (var connection in _connections.Values)
        {
            await SafeDisposeConnectionAsync(connection).ConfigureAwait(false);
        }

        _connections.Clear();

        foreach (var semaphore in _locks.Values)
        {
            semaphore.Dispose();
        }

        _locks.Clear();
    }
}
