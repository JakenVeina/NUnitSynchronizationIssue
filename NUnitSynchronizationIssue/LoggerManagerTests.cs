using System;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

using NUnit.Framework;

using Shouldly;

namespace NUnitSynchronizationIssue;

[TestFixture]
public class LoggerManagerTests
{
    [Test]
    public async Task Test()
    {
        var systemClock         = new FakeSystemClock()
        {
            Now = DateTimeOffset.FromUnixTimeSeconds(0)
        };
        var entryChannelReader  = new FakeChannelReader<int>();

        var uut = new LoggerManager(
            entryChannelReader: entryChannelReader,
            systemClock:        systemClock);
        
        using var stopTokenSource = new CancellationTokenSource();
        uut.EnsureStarted(stopTokenSource.Token);

        
        // First entry/entries should always get delivered immediately.
        var initialEntry = 1;
        entryChannelReader.Write(initialEntry);

        await Task.Yield();

        entryChannelReader.Items.ShouldBeEmpty();
        uut.DeliveredPayloads.Count.ShouldBe(1);
        uut.DeliveredPayloads[0].ShouldBe([ initialEntry ]);


        // The next entry/entries should get queued up, but not delivered, until at least MinDeliveryInterval has passed.
        var items = Enumerable.Range(2, 10).ToArray();
        entryChannelReader.Write(items);

        await Task.Yield();

        entryChannelReader.Items.ShouldBeEmpty();
        uut.DeliveredPayloads.Count.ShouldBe(1);
    }
}
