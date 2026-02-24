using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace NUnitSynchronizationIssue;

public class FakeChannelReader<T>
    : ChannelReader<T>
{
    public FakeChannelReader()
    {
        _completionSource   = new();
        _currentWaitSource  = new();
        _items              = new();
    }

    public override bool CanCount
        => true;

    public override Task Completion
        => _completionSource.Task;

    public override int Count
        => _items.Count;

    public IReadOnlyList<T> Items
        => _items;

    public void CompleteWriting()
    {
        _isWritingCompleted = true;

        if (_items.Count is 0)
            _completionSource.TrySetResult(null);
    }

    public void Write(T item)
    {
        _items.Add(item);

        _currentWaitSource.TrySetResult(null);
    }

    public void Write(IEnumerable<T> items)
    {
        _items.AddRange(items);

        _currentWaitSource.TrySetResult(null);
    }

    public override bool TryRead([MaybeNullWhen(false)]out T item)
    {
        if (_items.Count is 0)
        {
            item = default;
            return false;
        }

        item = _items[0];
        _items.RemoveAt(0);

        if (_items.Count is 0)
        {
            if (_isWritingCompleted)
                _completionSource.TrySetResult(null);
            else
                _currentWaitSource = new();
        }

        return true;
    }
        
    public override async ValueTask<bool> WaitToReadAsync(CancellationToken cancellationToken = default)
    {
        if (_isWritingCompleted)
            return true;

        await await Task.WhenAny(
            _currentWaitSource.Task,
            Task.Delay(Timeout.Infinite, cancellationToken));

        return false;
    }

    private readonly List<T> _items;

    private TaskCompletionSource<object?>   _completionSource;
    private TaskCompletionSource<object?>   _currentWaitSource;
    private bool                            _isWritingCompleted;
}
