using RabbitLite.Abstractions.Serialization;

namespace RabbitLite.Serialization;

public interface ISerializerProvider
{
    IMessageSerializer GetSerializer(string key);
}
