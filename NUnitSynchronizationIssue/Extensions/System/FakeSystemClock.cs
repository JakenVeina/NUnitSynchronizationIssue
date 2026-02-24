using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace System
{
    public class FakeSystemClock
        : ISystemClock
    {
        public FakeSystemClock()
            => _waits = new();

        public DateTimeOffset Now
        {
            get => _now;
            set
            {
                _now = value;

                _waits.RemoveAll(wait =>
                {
                    if (wait.source.Task.IsCompleted)
                        return true;

                    if (wait.until <= _now)
                    {
                        wait.source.SetResult(null);
                        return true;
                    }

                    return false;
                });
            }
        }

        public Task WaitAsync(TimeSpan duration, CancellationToken cancellationToken)
        {
            var source = new TaskCompletionSource<object?>();

            cancellationToken.Register(() => source.TrySetCanceled(cancellationToken));

            _waits.Add(new Wait()
            {
                source  = source,
                until   = _now + duration
            });

            return source.Task;
        }

        private readonly List<Wait> _waits;

        private DateTimeOffset _now;

        private struct Wait
        {
            public TaskCompletionSource<object?>    source;
            public DateTimeOffset                   until;
        }
    }
}
