using Microsoft.Data.SqlClient;

namespace Reliable.Messaging;

/// <summary>
/// The seam another project replaces. The handler does the business work for one message using the connection
/// and transaction it is given; the inbox row is written in the same transaction, so the effect and the
/// "processed" mark commit or roll back together. Throw to fail the message: it is retried through the delay
/// tiers and parked when they are used up.
/// </summary>
public interface IMessageHandler
{
    Task HandleAsync(InboundMessage message, SqlConnection connection, SqlTransaction transaction,
        CancellationToken ct);
}

/// <param name="MessageId">The message-id property, the inbox key.</param>
/// <param name="MessageType">The type property, recorded in the inbox.</param>
/// <param name="Attempt">Retries already made: 0 on the first delivery.</param>
/// <param name="Redelivered">The broker's redelivered flag: this delivery was handed out before and not acked.</param>
/// <param name="Body">A copy of the body, safe to keep after the delivery handler returns.</param>
/// <param name="CorrelationId">The correlation-id property, if the publisher set one.</param>
/// <param name="Headers">All headers as the broker delivered them (string values arrive as UTF-8 bytes;
/// read them with <see cref="MessageHeaders.ReadString"/> and <see cref="MessageHeaders.ReadInt"/>).</param>
public sealed record InboundMessage(
    string MessageId,
    string MessageType,
    int Attempt,
    bool Redelivered,
    byte[] Body,
    string? CorrelationId = null,
    IDictionary<string, object?>? Headers = null);
