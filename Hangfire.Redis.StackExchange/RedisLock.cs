// Copyright © 2013-2015 Sergey Odinokov, Marco Casamento 
// This software is based on https://github.com/HangfireIO/Hangfire.Redis 

// Hangfire.Redis.StackExchange is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as 
// published by the Free Software Foundation, either version 3 
// of the License, or any later version.
// 
// Hangfire.Redis.StackExchange is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Lesser General Public License for more details.
// 
// You should have received a copy of the GNU Lesser General Public 
// License along with Hangfire.Redis.StackExchange. If not, see <http://www.gnu.org/licenses/>.

using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;
using Hangfire.Annotations;
using Hangfire.Logging;
using Hangfire.Server;
using Hangfire.States;
using Hangfire.Storage;
using StackExchange.Redis;

namespace Hangfire.Redis.StackExchange
{
    internal class RedisLock : IDisposable
    {
        private static readonly ILog Logger = LogProvider.For<RedisLock>();
        private static readonly TimeSpan DefaultHoldDuration = TimeSpan.FromSeconds(30);

        private static ThreadLocal<ConcurrentDictionary<RedisKey, LockState>> _heldLocks = new ThreadLocal<ConcurrentDictionary<RedisKey, LockState>>();

        private class LockState
        {
            public LockState(IDatabase redis, RedisKey key, RedisValue ownerId, TimeSpan holdDuration, PerformingContext performingContext, int acquisitionThreadId)
            {
                Redis = redis;
                Key = key;
                OwnerId = ownerId;
                HoldDuration = holdDuration;
                PerformingContext = performingContext;
                AcquisitionThreadId = acquisitionThreadId;
                AcquisitionId = Guid.NewGuid().ToString("N");
                JobId = performingContext?.BackgroundJob?.Id;

                var halfLockHoldDuration = TimeSpan.FromTicks(holdDuration.Ticks / 2);
                SlidingExpirationTimer = new Timer(ExpirationTimerTick, this, halfLockHoldDuration, halfLockHoldDuration);
            }

            public IDatabase Redis { get; }
            public RedisKey Key { get; }
            public RedisValue OwnerId { get; }
            public TimeSpan HoldDuration { get; }
            public PerformingContext PerformingContext { get; }
            public int AcquisitionThreadId { get; }
            public string AcquisitionId { get; }
            public string JobId { get; }
            public Timer SlidingExpirationTimer { get; }
            public int RenewalRunning;
            public volatile bool RenewalStopped;
            public int RefCount;
            public int Released;
        }

        private static ConcurrentDictionary<RedisKey, LockState> HeldLocks
        {
            get
            {
                var value = _heldLocks.Value;
                if (value == null)
                    _heldLocks.Value = value = new ConcurrentDictionary<RedisKey, LockState>();
                return value;
            }
        }

        private readonly LockState _lockState;
        private int _isDisposed;

        private RedisLock([NotNull] LockState lockState)
        {
            _lockState = lockState;
        }

        private static void ExpirationTimerTick(object state)
        {
            var lockState = (LockState)state;

            if (Volatile.Read(ref lockState.Released) != 0 || lockState.RenewalStopped || Interlocked.CompareExchange(ref lockState.RenewalRunning, 1, 0) != 0)
                return;

            try
            {
                // Disposal or a terminal failure may race with entering the callback.
                if (Volatile.Read(ref lockState.Released) != 0 || lockState.RenewalStopped) return;

                Exception redisEx = null;
                bool lockSuccesfullyExtended = false;
                int retryCount = 10;
                while (Volatile.Read(ref lockState.Released) == 0 && !lockSuccesfullyExtended && retryCount >= 0)
                {
                    try
                    {
                        lockSuccesfullyExtended = lockState.Redis.LockExtend(lockState.Key, lockState.OwnerId, lockState.HoldDuration);
                        // False means this owner lost the lock; repeating renewal cannot recover it.
                        break;
                    }
                    catch (Exception ex)
                    {
                        redisEx = ex;
                        Logger.WarnException(
                            "Redis lock renew command threw; retrying.",
                            ex);
                        if (Volatile.Read(ref lockState.Released) != 0) return;
                        Thread.Sleep(3000);
                        retryCount--;
                    }
                }

                if (Volatile.Read(ref lockState.Released) == 0 && !lockSuccesfullyExtended)
                {
                    lockState.RenewalStopped = true;
                    lockState.SlidingExpirationTimer.Dispose();

                    Logger.WarnFormat(
                        "RedisLock renew failed permanently. event=renew_failed key={0} owner={1} jobId={2} acquisitionId={3} threadId={4} acquisitionThreadId={5} refCount={6} released={7}",
                        lockState.Key,
                        lockState.OwnerId,
                        lockState.JobId ?? "n/a",
                        lockState.AcquisitionId,
                        Thread.CurrentThread.ManagedThreadId,
                        lockState.AcquisitionThreadId,
                        Volatile.Read(ref lockState.RefCount),
                        Volatile.Read(ref lockState.Released));

                    // Scheduler/storage locks do not have a performing job context.
                    if (lockState.PerformingContext == null) return;

                    new BackgroundJobClient(lockState.PerformingContext.Storage)
                        .ChangeState(
                            lockState.PerformingContext.BackgroundJob.Id,
                            new FailedState(new Exception($"Unable to extend a distributed lock with Key {lockState.Key} and OwnerId {lockState.OwnerId}", redisEx)),
                            ProcessingState.StateName
                        );
                }
            }
            finally
            {
                Interlocked.Exchange(ref lockState.RenewalRunning, 0);
            }
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _isDisposed, 1) != 0) return;

            var refCount = Interlocked.Decrement(ref _lockState.RefCount);
            Logger.DebugFormat(
                "RedisLock dispose. event=dispose key={0} owner={1} jobId={2} acquisitionId={3} threadId={4} refCount={5}",
                _lockState.Key,
                _lockState.OwnerId,
                _lockState.JobId ?? "n/a",
                _lockState.AcquisitionId,
                Thread.CurrentThread.ManagedThreadId,
                refCount);

            if (refCount > 0) return;
            if (Interlocked.Exchange(ref _lockState.Released, 1) != 0) return;

            _lockState.SlidingExpirationTimer.Dispose();

            var released = _lockState.Redis.LockRelease(_lockState.Key, _lockState.OwnerId);
            if (!released)
            {
                Logger.WarnFormat(
                    "RedisLock release reported false. event=release_false key={0} owner={1} jobId={2} acquisitionId={3} threadId={4}",
                    _lockState.Key,
                    _lockState.OwnerId,
                    _lockState.JobId ?? "n/a",
                    _lockState.AcquisitionId,
                    Thread.CurrentThread.ManagedThreadId);
                Debug.WriteLine("Lock {0} already timed out", _lockState.Key);
            }
            else
            {
                Logger.DebugFormat(
                    "RedisLock released. event=released key={0} owner={1} jobId={2} acquisitionId={3} threadId={4}",
                    _lockState.Key,
                    _lockState.OwnerId,
                    _lockState.JobId ?? "n/a",
                    _lockState.AcquisitionId,
                    Thread.CurrentThread.ManagedThreadId);
            }

            HeldLocks.TryRemove(_lockState.Key, out _);
        }

        public static IDisposable Acquire([NotNull] IDatabase redis, RedisKey key, TimeSpan timeOut)
        {
            return Acquire(redis, key, timeOut, DefaultHoldDuration);
        }

        internal static IDisposable Acquire([NotNull] IDatabase redis, RedisKey key, TimeSpan timeOut, TimeSpan holdDuration)
        {
            if (redis == null)
                throw new ArgumentNullException(nameof(redis));

            if (HeldLocks.TryGetValue(key, out var heldLock))
            {
                // lock is already held
                var refCount = Interlocked.Increment(ref heldLock.RefCount);
                Logger.DebugFormat(
                    "RedisLock reentrant acquire. event=reentrant_acquire key={0} owner={1} jobId={2} acquisitionId={3} threadId={4} refCount={5}",
                    heldLock.Key,
                    heldLock.OwnerId,
                    heldLock.JobId ?? "n/a",
                    heldLock.AcquisitionId,
                    Thread.CurrentThread.ManagedThreadId,
                    refCount);
                return new RedisLock(heldLock);
            }

            var performingContext = HangfireSubscriber.Value;
            var jobId = performingContext?.BackgroundJob?.Id;
            Logger.DebugFormat(
                "RedisLock acquire start. event=acquire_start key={0} holdMs={1} timeoutMs={2} threadId={3} jobId={4}",
                key,
                holdDuration.TotalMilliseconds,
                timeOut.TotalMilliseconds,
                Thread.CurrentThread.ManagedThreadId,
                jobId ?? "n/a");

            // The comparison below uses timeOut as a max timeSpan in waiting Lock
            var i = 0;
            var startedAt = DateTime.UtcNow;
            var lockExpirationTime = startedAt + timeOut;
            var ownerId = Guid.NewGuid().ToString("N");
            do
            {
                if (redis.LockTake(key, ownerId, holdDuration))
                {
                    // we have successfully acquired the lock
                    LockState lockState = null;
                    try
                    {
                        lockState = new LockState(redis, key, ownerId, holdDuration, performingContext, Thread.CurrentThread.ManagedThreadId)
                        {
                            RefCount = 1
                        };
                        if (!HeldLocks.TryAdd(key, lockState))
                            throw new InvalidOperationException($"Unable to track held lock {key} on current thread.");

                        Logger.DebugFormat(
                            "RedisLock acquire success. event=acquire_success key={0} owner={1} jobId={2} acquisitionId={3} threadId={4} elapsedMs={5}",
                            key,
                            ownerId,
                            jobId ?? "n/a",
                            lockState.AcquisitionId,
                            Thread.CurrentThread.ManagedThreadId,
                            (DateTime.UtcNow - startedAt).TotalMilliseconds);

                        return new RedisLock(lockState);
                    }
                    catch
                    {
                        lockState?.SlidingExpirationTimer.Dispose();
                        redis.LockRelease(key, ownerId);
                        Logger.WarnFormat(
                            "RedisLock acquire cleanup after setup failure. event=acquire_cleanup key={0} owner={1} jobId={2} threadId={3}",
                            key,
                            ownerId,
                            jobId ?? "n/a",
                            Thread.CurrentThread.ManagedThreadId);
                        throw;
                    }
                }

                SleepBackOffMultiplier(i++, (int)(lockExpirationTime - DateTime.UtcNow).TotalMilliseconds);
            }
            while (DateTime.UtcNow < lockExpirationTime);

            var lockDiagnostics = TryGetLockDiagnostics(redis, key);
            Logger.WarnFormat(
                "RedisLock acquire timeout. event=acquire_timeout key={0} owner={1} jobId={2} threadId={3} elapsedMs={4} timeoutMs={5} attempts={6} localHeld={7} redisTtl={8} redisOwner={9}",
                key,
                ownerId,
                jobId ?? "n/a",
                Thread.CurrentThread.ManagedThreadId,
                (DateTime.UtcNow - startedAt).TotalMilliseconds,
                timeOut.TotalMilliseconds,
                i,
                HeldLocks.TryGetValue(key, out _),
                lockDiagnostics.Ttl ?? "n/a",
                lockDiagnostics.Owner ?? "n/a");

            throw new DistributedLockTimeoutException($"Failed to acquire lock on {key} within given timeout ({timeOut})");
        }

        private static (string Owner, string Ttl) TryGetLockDiagnostics(IDatabase redis, RedisKey key)
        {
            try
            {
                var redisOwner = redis.StringGet(key);
                var ttl = redis.KeyTimeToLive(key);
                return (
                    redisOwner.HasValue ? redisOwner.ToString() : null,
                    ttl.HasValue ? ttl.Value.ToString() : null);
            }
            catch (Exception ex)
            {
                Logger.WarnException($"Unable to collect Redis lock diagnostics for key '{key}'.", ex);
                return (null, null);
            }
        }

        private static void SleepBackOffMultiplier(int i, int maxWait)
        {
            if (maxWait <= 0) return;

            // exponential/random retry back-off.
            var rand = new Random(Guid.NewGuid().GetHashCode());
            var nextTry = rand.Next(
                (int)Math.Pow(i, 2), (int)Math.Pow(i + 1, 2) + 1);

            nextTry = Math.Min(nextTry, maxWait);

            Thread.Sleep(nextTry);
        }
    }
}
