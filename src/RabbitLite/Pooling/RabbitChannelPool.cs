using System.Collections.Concurrent;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitLite.Configuration;
using RabbitLite.Connections;

namespace RabbitLite.Pooling;

/// <summary>
/// Bounded channel pool backed by a <see cref="SemaphoreSlim"/> gate and lock-free <see cref="ConcurrentStack{T}"/>.
/// Guarantees slot release even when faulted channels are discarded, preventing pool starvation or deadlocks.
/// </summary>
public sealed class RabbitChannelPool : IRabbitChannelPool
{
    private sealed class PoolState(int maxPoolSize)
    {
        public SemaphoreSlim Gate { get; } = new(maxPoolSize, maxPoolSize);
        public ConcurrentStack<IChannel> Channels { get; } = new();
    }

    private readonly IRabbitConnectionManager _connectionManager;
    private readonly int _maxPoolSize;
    private readonly ConcurrentDictionary<string, PoolState> _pools = new(StringComparer.Ordinal);
    private int _disposed;

    public RabbitChannelPool(IRabbitConnectionManager connectionManager, IOptions<RabbitMqOptions> options)
    {
        ArgumentNullException.ThrowIfNull(connectionManager);
        ArgumentNullException.ThrowIfNull(options);

        _connectionManager = connectionManager;
        _maxPoolSize = Math.Max(1, options.Value.ChannelPoolSize);
    }

    public ValueTask<IChannel> RentAsync(string connectionName = "Default", CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        var state = _pools.GetOrAdd(connectionName, _ => new PoolState(_maxPoolSize));

        if (state.Gate.Wait(0))
        {
            if (state.Channels.TryPop(out var candidate))
            {
                if (candidate.IsOpen)
                    return ValueTask.FromResult(candidate);

                return RentSlowAsync(state, connectionName, gateAcquired: true, candidate, ct);
            }

            return RentSlowAsync(state, connectionName, gateAcquired: true, closedCandidate: null, ct);
        }

        return RentSlowAsync(state, connectionName, gateAcquired: false, closedCandidate: null, ct);
    }

    private async ValueTask<IChannel> RentSlowAsync(
        PoolState state,
        string connectionName,
        bool gateAcquired,
        IChannel? closedCandidate,
        CancellationToken ct)
    {
        if (!gateAcquired)
        {
            await state.Gate.WaitAsync(ct).ConfigureAwait(false);
        }

        try
        {
            if (closedCandidate is not null)
                await SafeDisposeChannelAsync(closedCandidate).ConfigureAwait(false);

            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            while (state.Channels.TryPop(out var candidate))
            {
                if (candidate.IsOpen)
                    return candidate;

                await SafeDisposeChannelAsync(candidate).ConfigureAwait(false);
            }

            var connection = await _connectionManager
                .GetConnectionAsync(connectionName, RabbitConnectionRole.Publisher, ct)
                .ConfigureAwait(false);

            var channelOptions = new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true);

            return await connection.CreateChannelAsync(channelOptions, ct).ConfigureAwait(false);
        }
        catch
        {
            ReleaseGateSafely(state);
            throw;
        }
    }

    public async ValueTask ReturnAsync(IChannel channel, string connectionName = "Default", bool isFaulted = false)
    {
        ArgumentNullException.ThrowIfNull(channel);

        var hasState = _pools.TryGetValue(connectionName, out var state);

        if (!isFaulted && Volatile.Read(ref _disposed) == 0 && channel.IsOpen && hasState)
        {
            state!.Channels.Push(channel);

            if (Volatile.Read(ref _disposed) != 0 && state.Channels.TryPop(out var leaked))
            {
                await SafeDisposeChannelAsync(leaked).ConfigureAwait(false);
            }
        }
        else
        {
            await SafeDisposeChannelAsync(channel).ConfigureAwait(false);
        }

        if (hasState)
        {
            ReleaseGateSafely(state!);
        }
    }

    private static void ReleaseGateSafely(PoolState state)
    {
        try
        {
            state.Gate.Release();
        }
        catch (ObjectDisposedException)
        {
            // Pool was disposed concurrently.
        }
    }

    private static async ValueTask SafeDisposeChannelAsync(IChannel channel)
    {
        try
        {
            if (channel.IsOpen)
                await channel.CloseAsync().ConfigureAwait(false);
        }
        catch
        {
            // Ignore close errors on a broken channel.
        }

        try
        {
            await channel.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
            // Ignore dispose errors on a broken channel.
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        foreach (var state in _pools.Values)
        {
            while (state.Channels.TryPop(out var channel))
            {
                await SafeDisposeChannelAsync(channel).ConfigureAwait(false);
            }

            state.Gate.Dispose();

            while (state.Channels.TryPop(out var lateChannel))
            {
                await SafeDisposeChannelAsync(lateChannel).ConfigureAwait(false);
            }
        }

        _pools.Clear();
    }
}
