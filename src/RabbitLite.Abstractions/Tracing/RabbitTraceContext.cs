namespace RabbitLite.Abstractions.Tracing;

/// <summary>
/// Provides ambient trace ID propagation across async execution flows when consuming and publishing messages.
/// </summary>
public static class RabbitTraceContext
{
    private static readonly AsyncLocal<string?> Current = new();

    /// <summary>
    /// Gets the trace ID bound to the current async execution flow, if any.
    /// </summary>
    public static string? CurrentTraceId => Current.Value;

    /// <summary>
    /// Sets <paramref name="traceId"/> for the current async execution scope and restores the previous value on disposal.
    /// </summary>
    public static TraceScope BeginScope(string? traceId) => new(traceId);

    /// <summary>
    /// Zero-allocation disposable scope that restores the previous <see cref="CurrentTraceId"/>.
    /// </summary>
    public readonly struct TraceScope : IDisposable
    {
        private readonly string? _previous;

        internal TraceScope(string? traceId)
        {
            _previous = Current.Value;
            Current.Value = traceId;
        }

        /// <summary>
        /// Restores the previous trace ID in the async flow.
        /// </summary>
        public void Dispose() => Current.Value = _previous;
    }
}
