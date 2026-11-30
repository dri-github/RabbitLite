using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using RabbitLite.Abstractions.Serialization;

namespace RabbitLite.Serialization;

public sealed class JsonMessageSerializer : IMessageSerializer
{
    public const string DefaultKey = "json";

    private readonly JsonSerializerOptions _options;

    public string ContentType => "application/json";

    public JsonMessageSerializer(IEnumerable<IJsonTypeInfoResolver> resolvers)
    {
        _options = new JsonSerializerOptions();

        foreach (var resolver in resolvers)
        {
            _options.TypeInfoResolverChain.Add(resolver);
        }

        // Lock in the settings (important for performance and thread safety).
        // When no source-generated JsonSerializerContext is registered, populate the default reflection resolver.
        if (_options.TypeInfoResolverChain.Count == 0)
            _options.MakeReadOnly(populateMissingResolver: true);
        else
            _options.MakeReadOnly();
    }

    public ReadOnlyMemory<byte> Serialize<T>(T message)
    {
        var typeInfo = _options.GetTypeInfo(typeof(T)) 
            ?? throw new InvalidOperationException($"Type {typeof(T).FullName} is not registered in any JsonSerializerContext.");

        return JsonSerializer.SerializeToUtf8Bytes(message, typeInfo);
    }

    public T Deserialize<T>(ReadOnlyMemory<byte> body)
    {
        var typeInfo = _options.GetTypeInfo(typeof(T)) 
            ?? throw new InvalidOperationException($"Type {typeof(T).FullName} is not registered in any JsonSerializerContext.");

        return (T)(JsonSerializer.Deserialize(body.Span, typeInfo) 
            ?? throw new JsonException($"Failed to deserialize {typeof(T).FullName}."));
    }
}
