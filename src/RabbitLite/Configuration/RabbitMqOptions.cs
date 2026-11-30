using System.ComponentModel.DataAnnotations;

namespace RabbitLite.Configuration;

/// <summary>
/// Root configuration options for RabbitLite.
/// </summary>
public sealed class RabbitMqOptions
{
    public const string SectionName = "RabbitMQ";

    public Dictionary<string, ConnectionOptions> Connections { get; init; } = new();
    public TopologyOptions Topology { get; init; } = new();
    public Dictionary<string, PublisherRouteOptions> Publishers { get; init; } = new();
    public int ChannelPoolSize { get; init; } = 32;

    /// <summary>
    /// Opens separate TCP connections for publishers (<c>_pub</c>) and consumers (<c>_sub</c>)
    /// to prevent TCP backpressure deadlocks under peak load. Enabled by default.
    /// </summary>
    public bool SeparatePublisherAndConsumerConnections { get; init; } = true;

    /// <summary>
    /// Maximum duration to wait for in-flight messages to finish processing during consumer shutdown.
    /// </summary>
    public TimeSpan ConsumerShutdownTimeout { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Enables automatic generation and propagation of trace IDs and W3C trace context headers.
    /// </summary>
    public bool EnableTracing { get; init; } = true;
}

public sealed class ConnectionOptions
{
    [Required] public string HostName { get; init; } = "localhost";
    public int Port { get; init; } = 5672;
    public string VirtualHost { get; init; } = "/";
    [Required] public string UserName { get; init; } = "guest";
    [Required] public string Password { get; init; } = "guest";
    public bool AutomaticRecoveryEnabled { get; init; } = true;
    public bool TopologyRecoveryEnabled { get; init; } = true;
    public TimeSpan NetworkRecoveryInterval { get; init; } = TimeSpan.FromSeconds(10);
    public TimeSpan? RequestedHeartbeat { get; init; }
    public string? ClientProvidedName { get; init; }
}

public sealed class TopologyOptions
{
    public Dictionary<string, ExchangeOptions> Exchanges { get; init; } = new();
    public Dictionary<string, QueueOptions> Queues { get; init; } = new();
}

public sealed class ExchangeOptions
{
    public string Connection { get; init; } = "Default";
    public string Type { get; init; } = "topic";
    public bool Durable { get; init; } = true;
    public bool AutoDelete { get; init; } = false;
    public Dictionary<string, object?>? Arguments { get; init; }
}

public sealed class PublisherRouteOptions
{
    public string Connection { get; init; } = "Default";
    public string Exchange { get; init; } = string.Empty;
    public string RoutingKey { get; init; } = string.Empty;
    public string Serializer { get; init; } = "json"; // Ключ сериализатора
    public string? ContentType { get; init; }
    public bool Persistent { get; init; } = true;
    public bool Mandatory { get; init; } = false;
}

public sealed class QueueOptions
{
    public string Connection { get; init; } = "Default";
    public bool Durable { get; init; } = true;
    public bool Exclusive { get; init; } = false;
    public bool AutoDelete { get; init; } = false;
    public ushort PrefetchCount { get; init; } = 10;
    public ushort ConsumerDispatchConcurrency { get; init; } = 1;
    public bool EnableDeadLetter { get; init; } = true;
    public string Serializer { get; init; } = "json"; // Ключ сериализатора
    public TimeSpan? ShutdownTimeout { get; init; }
    public Dictionary<string, object?>? Arguments { get; init; }
    public List<BindingOptions> Bindings { get; init; } = [];
}

public sealed class BindingOptions
{
    [Required] public string Exchange { get; init; } = string.Empty;
    [Required] public string RoutingKey { get; init; } = string.Empty;
}
