using System.Text.Json;
using Reliable.Messaging;
using Reliable.Sample;
using RabbitMQ.Client;

// Usage:
//   Reliable.Producer [--count 10] [--kind normal|slow|fail-once|poison] [--slow-ms 5000]
//                     [--id fixed-id] [--prefix ids-prefix] [--interval-ms 0]
// --id publishes every message with the same message id (the duplicate drill).
var options = ParseArgs(args);
var count = int.Parse(options.GetValueOrDefault("count", "10"));
var kind = options.GetValueOrDefault("kind", "normal");
var slowMs = int.Parse(options.GetValueOrDefault("slow-ms", "5000"));
var intervalMs = int.Parse(options.GetValueOrDefault("interval-ms", "0"));
var fixedId = options.GetValueOrDefault("id");
var prefix = options.GetValueOrDefault("prefix", Guid.NewGuid().ToString("N")[..6]);

var factory = RabbitSettings.CreateFactory("reliable-producer");
await using var connection = await factory.CreateConnectionAsync();
await using var publisher = await ReliablePublisher.CreateAsync(connection);
var names = TopologyNames.Default;
await Topology.DeclareAsync(publisher.Channel, RetryPolicy.FromEnvironment(), names);

var json = new JsonSerializerOptions(JsonSerializerDefaults.Web);
for (var i = 1; i <= count; i++)
{
    var messageId = fixedId ?? $"{prefix}-{i:000}";
    var body = JsonSerializer.SerializeToUtf8Bytes(new OrderMessage(kind, $"SKU-{i % 7 + 1}", i, slowMs), json);
    var properties = new BasicProperties
    {
        MessageId = messageId,
        Type = OrderMessage.TypeName,
        ContentType = "application/json",
        Persistent = true,
        Headers = new Dictionary<string, object?> { [MessageHeaders.Attempt] = 0 },
    };

    await publisher.PublishAsync(names.WorkExchange, names.WorkRoutingKey, properties, body);
    JsonLog.Write("confirmed", messageId, new { kind, n = i });
    if (intervalMs > 0 && i < count) await Task.Delay(intervalMs);
}

static Dictionary<string, string> ParseArgs(string[] args)
{
    var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
    for (var i = 0; i < args.Length - 1; i += 2)
    {
        if (!args[i].StartsWith("--")) throw new ArgumentException($"Unexpected argument {args[i]}");
        result[args[i][2..]] = args[i + 1];
    }
    return result;
}
