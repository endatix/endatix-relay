using Endatix.Outbox.Engine;

namespace Endatix.Outbox.Engine.Tests;

public class OutboxMessageTests
{
    [Fact]
    public void MessageBody_ImplementationWrittenBeforeIt_IsNull()
    {
        // Arrange
        IOutboxMessage message = new FakeOutboxMessage(1);

        // Act
        var body = message.MessageBody;

        // Assert
        Assert.Null(body);
    }
}
