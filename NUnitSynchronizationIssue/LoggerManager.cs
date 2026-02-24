using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace NUnitSynchronizationIssue;

public class LoggerManager
{
    public static readonly TimeSpan MaxDeliveryInterval
        = TimeSpan.FromSeconds(10);

    public static readonly int MaxPayloadCapacity
        = 100;

    public static readonly TimeSpan MinDeliveryInterval
        = TimeSpan.FromSeconds(1);

    public LoggerManager(
        ChannelReader<int>  entryChannelReader,
        ISystemClock        systemClock)
    {
        _entryChannelReader = entryChannelReader;
        _systemClock        = systemClock;

        _deliveredPayloads  = new();
        _whenStoppedSource  = new();
    }

    public IReadOnlyList<IReadOnlyList<int>> DeliveredPayloads
        => _deliveredPayloads;

    public Task WhenStopped
        => _whenStoppedSource.Task;

    public void EnsureStarted(CancellationToken stopToken)
    {
        var hasStarted = Interlocked.Exchange(ref _hasStarted, 1);
        if (hasStarted is not 0)
            return;

        // Start the manager process, and let it run in the background
        // This was originally async void, since this is basically the exact use-case for it,
        // but that resulted in an application deadlock in [REDACTED], during startup,
        // for which the solution is to call .ConfigureAwait(), which requires that the method return a Task.
        _ = RunAsync(stopToken).ConfigureAwait(continueOnCapturedContext: false);
    }

    private async Task RunAsync(CancellationToken stopToken)
    {
        List<int>? payload = null;
        try
        {
            var lastDelivery = default(DateTimeOffset?);

            // When stop is requested, don't stop immediately. Make sure we flush all available entries first
            while (!stopToken.IsCancellationRequested || (_entryChannelReader.Count is not 0))
            {
                payload ??= new();

                try
                {
                    // Figure out whether we should wait for more payload data, or go ahead and deliver what we have.
                    // If we're stopping, we don't wait.
                    // If there's already data available, we don't wait.
                    // If we have a pending payload, and it's been too long since the last delivery, we don't wait.
                    if (!stopToken.IsCancellationRequested && (_entryChannelReader.Count is 0))
                    {
                        if (lastDelivery.HasValue)
                        {
                            if (payload.Count is 0)
                                await _entryChannelReader.WaitToReadAsync(stopToken).ConfigureAwait(continueOnCapturedContext: false);
                            else
                            {
                                var remainingInterval = MaxDeliveryInterval - (_systemClock.Now - lastDelivery.Value);
                                // If MaxDeliveryInterval has been exceeded, we actually skip this and exit this "wait" block entirely
                                if (remainingInterval >= TimeSpan.Zero)
                                    await Task.WhenAny(
                                            _entryChannelReader.WaitToReadAsync(stopToken).AsTask(),
                                            _systemClock.WaitAsync(remainingInterval, stopToken))
                                        .ConfigureAwait(continueOnCapturedContext: false);
                            }

                        }
                        else
                            await _entryChannelReader.WaitToReadAsync(stopToken).ConfigureAwait(continueOnCapturedContext: false);
                    }
                }
                catch (OperationCanceledException) { }

                // If there's actually no data processing to do, there's no point continuing this iteration.
                // This can happen when stopToken is triggered while we're waiting in the above block, in which case the loop is about to terminate
                if ((payload.Count is 0) && (_entryChannelReader.Count is 0))
                    continue;

                // Read entries from the channel into the payload, until the payload fills up, or the channel is empty.
                while (payload.Count < MaxPayloadCapacity)
                {
                    if (!_entryChannelReader.TryRead(out var entry))
                        break;

                    payload.Add(entry);
                }

                // If this is the first delivery, we can't do interval calculations, so just skip that and deliver immediately.
                if (lastDelivery.HasValue)
                {
                    var elapsedSinceLastDelivery = _systemClock.Now - lastDelivery.Value;

                    // Only send the payload if...
                    //      a stop is in progress,
                    //      it's full,
                    //      we've had it queued for longer than the max interval.
                    if (!stopToken.IsCancellationRequested
                            && (payload.Count < MaxPayloadCapacity)
                            && (elapsedSinceLastDelivery < MaxDeliveryInterval))
                        continue;

                    // If we've decided to deliver what we have, make sure we wait at least the minimum interval since the last one.
                    if (lastDelivery.HasValue)
                    {
                        var remainingInterval = MinDeliveryInterval - elapsedSinceLastDelivery;
                        if (remainingInterval > TimeSpan.Zero)
                            await _systemClock.WaitAsync(remainingInterval, CancellationToken.None).ConfigureAwait(continueOnCapturedContext: false);
                    }
                }

                _deliveredPayloads.Add(payload);
                payload = null;

                lastDelivery = _systemClock.Now;
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            _whenStoppedSource.SetResult(null);
        }
    }

    private readonly List<IReadOnlyList<int>>       _deliveredPayloads;
    private readonly ChannelReader<int>             _entryChannelReader;
    private readonly ISystemClock                   _systemClock;
    private readonly TaskCompletionSource<object?>  _whenStoppedSource;

    private int _hasStarted; // Interlocked doesn't support bool
}
