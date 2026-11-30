using RabbitMQ.Client;

namespace RabbitLite.Pooling;

/// <summary>
/// Thread-safe bounded pool of publisher <see cref="IChannel"/> instances with publisher confirmations enabled.
/// </summary>
public interface IRabbitChannelPool : IAsyncDisposable
{
    ValueTask<IChannel> RentAsync(string connectionName = "Default", CancellationToken ct = default);
    ValueTask ReturnAsync(IChannel channel, string connectionName = "Default", bool isFaulted = false);
}
