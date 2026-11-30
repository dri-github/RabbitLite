using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitLite.Configuration;
using RabbitLite.Connections;

namespace RabbitLite.Topology;

/// <summary>
/// Declares configured exchanges, queues, dead-letter topology (DLX/DLQ), and bindings on application startup.
/// </summary>
public sealed class RabbitTopologyInitializer(
    IRabbitConnectionManager connectionManager,
    IOptions<RabbitMqOptions> options) : IHostedService
{
    private readonly RabbitMqOptions _rootOptions = options.Value;
    private readonly TopologyOptions _topology = options.Value.Topology;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var exchangeRole = _rootOptions.Publishers.Count > 0 || _topology.Queues.Count == 0
            ? RabbitConnectionRole.Publisher
            : RabbitConnectionRole.Consumer;

        foreach (var group in _topology.Exchanges.GroupBy(static x => x.Value.Connection, StringComparer.Ordinal))
        {
            var conn = await connectionManager
                .GetConnectionAsync(group.Key, exchangeRole, cancellationToken)
                .ConfigureAwait(false);
            await using var channel = await conn
                .CreateChannelAsync(cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            foreach (var (exchangeName, exOpts) in group)
            {
                await channel.ExchangeDeclareAsync(
                    exchange: exchangeName,
                    type: exOpts.Type,
                    durable: exOpts.Durable,
                    autoDelete: exOpts.AutoDelete,
                    arguments: exOpts.Arguments,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
            }
        }

        foreach (var group in _topology.Queues.GroupBy(static x => x.Value.Connection, StringComparer.Ordinal))
        {
            var conn = await connectionManager
                .GetConnectionAsync(group.Key, RabbitConnectionRole.Consumer, cancellationToken)
                .ConfigureAwait(false);
            await using var channel = await conn
                .CreateChannelAsync(cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            foreach (var (queueName, qOpts) in group)
            {
                var args = qOpts.Arguments is { Count: > 0 }
                    ? new Dictionary<string, object?>(qOpts.Arguments, StringComparer.Ordinal)
                    : null;

                if (qOpts.EnableDeadLetter)
                {
                    var dlxName = $"{queueName}.dlx";
                    var dlqName = $"{queueName}.dlq";

                    await channel.ExchangeDeclareAsync(
                        exchange: dlxName,
                        type: ExchangeType.Fanout,
                        durable: true,
                        autoDelete: false,
                        cancellationToken: cancellationToken).ConfigureAwait(false);

                    await channel.QueueDeclareAsync(
                        queue: dlqName,
                        durable: true,
                        exclusive: false,
                        autoDelete: false,
                        cancellationToken: cancellationToken).ConfigureAwait(false);

                    await channel.QueueBindAsync(
                        queue: dlqName,
                        exchange: dlxName,
                        routingKey: string.Empty,
                        cancellationToken: cancellationToken).ConfigureAwait(false);

                    args ??= new Dictionary<string, object?>(StringComparer.Ordinal);
                    args.TryAdd("x-dead-letter-exchange", dlxName);
                }

                await channel.QueueDeclareAsync(
                    queue: queueName,
                    durable: qOpts.Durable,
                    exclusive: qOpts.Exclusive,
                    autoDelete: qOpts.AutoDelete,
                    arguments: args,
                    cancellationToken: cancellationToken).ConfigureAwait(false);

                foreach (var binding in qOpts.Bindings)
                {
                    await channel.QueueBindAsync(
                        queue: queueName,
                        exchange: binding.Exchange,
                        routingKey: binding.RoutingKey,
                        cancellationToken: cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
