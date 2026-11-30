using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitLite.Abstractions.Consuming;
using RabbitLite.Abstractions.Publishing;
using RabbitLite.Abstractions.Serialization;
using RabbitLite.Configuration;
using RabbitLite.Connections;
using RabbitLite.Consuming;
using RabbitLite.HealthChecks;
using RabbitLite.Pooling;
using RabbitLite.Publishing;
using RabbitLite.Serialization;
using RabbitLite.Topology;

namespace RabbitLite.DependencyInjection;

/// <summary>
/// Dependency injection registration extensions for RabbitLite.
/// </summary>
public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddRabbitMq(this IServiceCollection services, IConfigurationSection section)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(section);

        services.AddOptions<RabbitMqOptions>()
            .Bind(section)
            .ValidateOnStart();

        // Register built-in "json" and "raw" serializers by default without overwriting user overrides.
        services.TryAddKeyedSingleton<IMessageSerializer>(JsonMessageSerializer.DefaultKey, (sp, k) =>
        {
            var resolvers = sp.GetKeyedServices<IJsonTypeInfoResolver>(k);
            return new JsonMessageSerializer(resolvers);
        });
        services.TryAddKeyedSingleton<IMessageSerializer, RawMessageSerializer>(RawMessageSerializer.DefaultKey);

        services.AddSingleton<ISerializerProvider, KeyedSerializerProvider>();
        services.AddSingleton<IRabbitConnectionManager, RabbitConnectionManager>();
        services.AddSingleton<IRabbitChannelPool, RabbitChannelPool>();
        services.AddSingleton<IMessagePublisher, RabbitMessagePublisher>();
        services.AddHostedService<RabbitTopologyInitializer>();

        return services;
    }

    public static IServiceCollection AddConsumer<TMessage, THandler>(this IServiceCollection services, string queueName)
        where THandler : class, IMessageHandler<TMessage>
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(queueName);

        services.AddScoped<THandler>();
        services.AddHostedService(sp => new RabbitConsumerWorker<TMessage, THandler>(
            queueName,
            sp.GetRequiredService<IRabbitConnectionManager>(),
            sp.GetRequiredService<ISerializerProvider>(),
            sp.GetRequiredService<IServiceScopeFactory>(),
            sp.GetRequiredService<IOptions<RabbitMqOptions>>(),
            sp.GetRequiredService<ILogger<RabbitConsumerWorker<TMessage, THandler>>>()));

        return services;
    }

    public static IServiceCollection AddSerializer<TSerializer>(
        this IServiceCollection services, string key) where TSerializer : class, IMessageSerializer
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        services.AddKeyedSingleton<IMessageSerializer, TSerializer>(key);
        return services;
    }

    public static IServiceCollection AddJsonSerializerContext<TContext>(
        this IServiceCollection services, string key = JsonMessageSerializer.DefaultKey)
        where TContext : JsonSerializerContext, new()
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        services.AddKeyedSingleton<IJsonTypeInfoResolver>(key, (_, _) => new TContext());

        services.TryAddKeyedSingleton<IMessageSerializer>(key, (sp, k) =>
        {
            var resolvers = sp.GetKeyedServices<IJsonTypeInfoResolver>(k);
            return new JsonMessageSerializer(resolvers);
        });

        return services;
    }

    /// <summary>
    /// Registers <see cref="RabbitMqHealthCheck"/> with the health check builder.
    /// </summary>
    public static IHealthChecksBuilder AddRabbitMqHealthCheck(
        this IHealthChecksBuilder builder,
        string? name = null,
        string? connectionName = null,
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var checkName = name ?? (connectionName is null ? "rabbitmq" : $"rabbitmq-{connectionName}");

        return builder.Add(new HealthCheckRegistration(
            checkName,
            sp => new RabbitMqHealthCheck(
                sp.GetRequiredService<IRabbitConnectionManager>(),
                sp.GetRequiredService<IOptions<RabbitMqOptions>>(),
                connectionName),
            failureStatus,
            tags,
            timeout));
    }

    /// <summary>
    /// Registers ASP.NET Core HealthChecks and adds <see cref="RabbitMqHealthCheck"/> directly on <see cref="IServiceCollection"/>.
    /// </summary>
    public static IServiceCollection AddRabbitMqHealthCheck(
        this IServiceCollection services,
        string? name = null,
        string? connectionName = null,
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddHealthChecks().AddRabbitMqHealthCheck(name, connectionName, failureStatus, tags, timeout);
        return services;
    }
}
