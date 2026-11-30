using System.Diagnostics;
using System.Text;
using RabbitMQ.Client;
using RabbitLite.Abstractions.Tracing;

namespace RabbitLite.Diagnostics;

/// <summary>
/// OpenTelemetry-compatible diagnostics and W3C/header trace propagation helpers for RabbitLite.
/// </summary>
public static class RabbitLiteDiagnostics
{
    /// <summary>
    /// Name of the <see cref="System.Diagnostics.ActivitySource"/> used by RabbitLite.
    /// Register this name in OpenTelemetry via <c>.AddSource(RabbitLiteDiagnostics.ActivitySourceName)</c>.
    /// </summary>
    public const string ActivitySourceName = "RabbitLite";

    internal static readonly ActivitySource ActivitySource = new(
        ActivitySourceName,
        typeof(RabbitLiteDiagnostics).Assembly.GetName().Version?.ToString() ?? "1.0.0");

    internal static string ResolveTraceId(string? explicitTraceId)
    {
        if (!string.IsNullOrWhiteSpace(explicitTraceId))
            return explicitTraceId;

        if (Activity.Current is { TraceId: var currentTraceId } && currentTraceId != default)
            return currentTraceId.ToString();

        if (!string.IsNullOrWhiteSpace(RabbitTraceContext.CurrentTraceId))
            return RabbitTraceContext.CurrentTraceId;

        return ActivityTraceId.CreateRandom().ToString();
    }

    internal static string? TryResolveAmbientTraceId(string? explicitTraceId)
    {
        if (!string.IsNullOrWhiteSpace(explicitTraceId))
            return explicitTraceId;

        if (Activity.Current is { TraceId: var currentTraceId } && currentTraceId != default)
            return currentTraceId.ToString();

        if (!string.IsNullOrWhiteSpace(RabbitTraceContext.CurrentTraceId))
            return RabbitTraceContext.CurrentTraceId;

        return null;
    }

    internal static Activity? StartPublishActivity(string exchange, string routingKey, string messageId)
    {
        if (!ActivitySource.HasListeners())
            return null;

        var destination = string.IsNullOrEmpty(exchange) ? routingKey : exchange;
        var activity = ActivitySource.StartActivity($"{destination} publish", ActivityKind.Producer);

        if (activity is { IsAllDataRequested: true })
        {
            activity.SetTag("messaging.system", "rabbitmq");
            activity.SetTag("messaging.operation.type", "publish");
            activity.SetTag("messaging.destination.name", exchange);
            activity.SetTag("messaging.rabbitmq.destination.routing_key", routingKey);
            activity.SetTag("messaging.message.id", messageId);
        }

        return activity;
    }

    internal static void InjectTraceHeaders(BasicProperties props, Activity? activity, string traceId)
    {
        props.Headers ??= new Dictionary<string, object?>(StringComparer.Ordinal);

        if (!props.Headers.ContainsKey(RabbitLiteHeaders.TraceId))
            props.Headers[RabbitLiteHeaders.TraceId] = traceId;

        var traceParent = activity?.Id ?? Activity.Current?.Id;
        if (string.IsNullOrEmpty(traceParent) && IsValidW3CTraceId(traceId))
        {
            traceParent = $"00-{traceId.ToLowerInvariant()}-{ActivitySpanId.CreateRandom()}-00";
        }

        if (!string.IsNullOrEmpty(traceParent) && !props.Headers.ContainsKey(RabbitLiteHeaders.TraceParent))
            props.Headers[RabbitLiteHeaders.TraceParent] = traceParent;

        var traceState = activity?.TraceStateString ?? Activity.Current?.TraceStateString;
        if (!string.IsNullOrEmpty(traceState) && !props.Headers.ContainsKey(RabbitLiteHeaders.TraceState))
            props.Headers[RabbitLiteHeaders.TraceState] = traceState;
    }

    internal static (string TraceId, ActivityContext ParentContext) ExtractTraceContext(IReadOnlyBasicProperties props)
    {
        var traceParent = TryReadHeaderString(props.Headers, RabbitLiteHeaders.TraceParent);
        var traceState = TryReadHeaderString(props.Headers, RabbitLiteHeaders.TraceState);
        var xTraceId = TryReadHeaderString(props.Headers, RabbitLiteHeaders.TraceId);

        ActivityContext.TryParse(traceParent, traceState, isRemote: true, out var parentContext);

        string traceId;
        if (!string.IsNullOrWhiteSpace(xTraceId))
        {
            traceId = xTraceId;
        }
        else if (parentContext != default && parentContext.TraceId != default)
        {
            traceId = parentContext.TraceId.ToString();
        }
        else if (!string.IsNullOrWhiteSpace(props.CorrelationId))
        {
            traceId = props.CorrelationId;
        }
        else
        {
            traceId = ActivityTraceId.CreateRandom().ToString();
        }

        return (traceId, parentContext);
    }

    internal static Activity? StartConsumeActivity(
        string queueName,
        string exchange,
        string routingKey,
        string messageId,
        ActivityContext parentContext)
    {
        if (!ActivitySource.HasListeners())
            return null;

        var activity = ActivitySource.StartActivity($"{queueName} process", ActivityKind.Consumer, parentContext);

        if (activity is { IsAllDataRequested: true })
        {
            activity.SetTag("messaging.system", "rabbitmq");
            activity.SetTag("messaging.operation.type", "process");
            activity.SetTag("messaging.destination.name", queueName);
            activity.SetTag("messaging.rabbitmq.destination.routing_key", routingKey);
            activity.SetTag("messaging.message.id", messageId);
        }

        return activity;
    }

    internal static void RecordException(Activity? activity, Exception ex)
    {
        if (activity is null)
            return;

        activity.SetStatus(ActivityStatusCode.Error, ex.Message);
        activity.SetTag("exception.type", ex.GetType().FullName);
        activity.SetTag("exception.message", ex.Message);
    }

    private static bool IsValidW3CTraceId(string value)
    {
        if (value.Length != 32)
            return false;

        var hasNonZero = false;
        foreach (var ch in value)
        {
            if (!char.IsAsciiHexDigit(ch))
                return false;

            if (ch != '0')
                hasNonZero = true;
        }

        return hasNonZero;
    }

    private static string? TryReadHeaderString(IDictionary<string, object?>? headers, string key)
    {
        if (headers is null || !headers.TryGetValue(key, out var raw) || raw is null)
            return null;

        return raw switch
        {
            string str => str,
            byte[] bytes => Encoding.UTF8.GetString(bytes),
            ReadOnlyMemory<byte> memory => Encoding.UTF8.GetString(memory.Span),
            _ => raw.ToString()
        };
    }
}
