using Microsoft.Extensions.DependencyInjection;
using RabbitLite.Abstractions.Serialization;

namespace RabbitLite.Serialization;

public sealed class KeyedSerializerProvider(IServiceProvider serviceProvider) : ISerializerProvider
{
    public IMessageSerializer GetSerializer(string key)
    {
        return serviceProvider.GetKeyedService<IMessageSerializer>(key)
               ?? throw new InvalidOperationException($"Message serializer with key '{key}' is not registered in DI.");
    }
}
