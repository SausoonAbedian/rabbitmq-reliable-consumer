using Microsoft.Data.SqlClient;

namespace Reliable.Messaging;

public enum InboxOutcome
{
    /// <summary>The handler ran and its effect committed together with the inbox row.</summary>
    Processed,

    /// <summary>The inbox already held this message id: nothing was done.</summary>
    Duplicate,
}

/// <summary>
/// Wraps a handler in one SQL transaction with the inbox insert. The insert goes first, so a duplicate is
/// detected before any work is done, and the primary key settles a race between two deliveries of the same id.
/// </summary>
public sealed class Inbox(string connectionString, IMessageHandler handler)
{
    private const int UniqueKeyViolation = 2627;
    private const int UniqueIndexViolation = 2601;

    /// <summary>Called after the commit, before the caller acks. Used only to inject a crash for the drill.</summary>
    public Action<InboundMessage>? AfterCommit { get; set; }

    public async Task<InboxOutcome> ProcessAsync(InboundMessage message, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(ct);

        try
        {
            await using (var insert = new SqlCommand(
                "INSERT INTO dbo.inbox (message_id, message_type) VALUES (@id, @type);", connection, transaction))
            {
                insert.Parameters.Add("@id", System.Data.SqlDbType.VarChar, 100).Value = message.MessageId;
                insert.Parameters.Add("@type", System.Data.SqlDbType.VarChar, 100).Value = message.MessageType;
                await insert.ExecuteNonQueryAsync(ct);
            }
        }
        catch (SqlException ex) when (ex.Number is UniqueKeyViolation or UniqueIndexViolation)
        {
            await transaction.RollbackAsync(ct);
            return InboxOutcome.Duplicate;
        }

        // Any exception from here on leaves the transaction uncommitted; disposing it rolls back,
        // so neither the inbox row nor the effect is kept.
        await handler.HandleAsync(message, connection, transaction, ct);
        await transaction.CommitAsync(ct);

        AfterCommit?.Invoke(message);
        return InboxOutcome.Processed;
    }
}
