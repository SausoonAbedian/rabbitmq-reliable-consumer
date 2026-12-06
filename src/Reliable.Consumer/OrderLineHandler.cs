using System.Text.Json;
using Microsoft.Data.SqlClient;
using Reliable.Messaging;
using Reliable.Sample;

namespace Reliable.Consumer;

/// <summary>
/// The sample business effect: one row in dbo.order_lines per message. It is the only IMessageHandler here;
/// another project copies src/Reliable.Messaging and supplies its own handler instead.
/// </summary>
public sealed class OrderLineHandler : IMessageHandler
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public async Task HandleAsync(InboundMessage message, SqlConnection connection, SqlTransaction transaction,
        CancellationToken ct)
    {
        var order = JsonSerializer.Deserialize<OrderMessage>(message.Body, Json)
                    ?? throw new InvalidOperationException("empty body");

        switch (order.Kind)
        {
            case "slow":
                // Inside the transaction on purpose: if the process is killed here, SQL rolls the inbox row back.
                await Task.Delay(order.SlowMs, ct);
                break;
            case "fail-once" when message.Attempt == 0:
                throw new InvalidOperationException("simulated transient failure on the first delivery");
            case "poison":
                throw new InvalidOperationException("simulated poison message: the handler always fails");
        }

        await using var insert = new SqlCommand(
            "INSERT INTO dbo.order_lines (message_id, sku, quantity) VALUES (@id, @sku, @quantity);",
            connection, transaction);
        insert.Parameters.Add("@id", System.Data.SqlDbType.VarChar, 100).Value = message.MessageId;
        insert.Parameters.Add("@sku", System.Data.SqlDbType.VarChar, 50).Value = order.Sku;
        insert.Parameters.Add("@quantity", System.Data.SqlDbType.Int).Value = order.Quantity;
        await insert.ExecuteNonQueryAsync(ct);
    }
}
