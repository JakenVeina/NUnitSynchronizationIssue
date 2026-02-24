using System.Threading;
using System.Threading.Tasks;

namespace System
{
    public interface ISystemClock
    {
        DateTimeOffset Now { get; }

        Task WaitAsync(TimeSpan delay, CancellationToken cancellationToken);
    }
}
