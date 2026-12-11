using System;
using System.Diagnostics;
using System.Threading;
using Hangfire.Redis.StackExchange;
using Hangfire.Redis.Tests.Utils;
using Xunit;

namespace Hangfire.Redis.Tests
{
    [Collection("Sequential")]
    public class RedisConnectionFetchJitterFacts
    {
        [Fact, CleanRedis]
        public void FetchNextJob_ReturnsTheQueuedJob_WithinTheJitterBound()
        {
            var storage = CreateStorage(TimeSpan.FromMilliseconds(200));
            RedisUtils.CreateClient().ListLeftPush(storage.GetRedisKey("queue:default"), "job-1");

            UseConnection(storage, connection =>
            {
                var stopwatch = Stopwatch.StartNew();
                var fetched = connection.FetchNextJob(new[] { "default" }, CancellationToken.None);
                stopwatch.Stop();

                Assert.Equal("job-1", fetched.JobId);
                Assert.True(stopwatch.Elapsed < TimeSpan.FromMilliseconds(1000), $"Fetch took {stopwatch.Elapsed}");
            });
        }

        [Fact, CleanRedis]
        public void FetchNextJob_StopsWaiting_WhenCancelledDuringTheJitter()
        {
            var storage = CreateStorage(TimeSpan.FromDays(1));
            RedisUtils.CreateClient().ListLeftPush(storage.GetRedisKey("queue:default"), "job-1");

            UseConnection(storage, connection =>
            {
                using (var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100)))
                {
                    var stopwatch = Stopwatch.StartNew();
                    Assert.ThrowsAny<OperationCanceledException>(() => connection.FetchNextJob(new[] { "default" }, cts.Token));
                    Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(5), $"Cancellation took {stopwatch.Elapsed}");
                }
            });
        }

        [Fact]
        public void FetchJitter_IsOffByDefault()
        {
            Assert.Equal(TimeSpan.Zero, new RedisStorageOptions().FetchJitter);
        }

        private static RedisStorage CreateStorage(TimeSpan fetchJitter)
        {
            return new RedisStorage(RedisUtils.GetHostAndPort(), new RedisStorageOptions
            {
                Db = RedisUtils.GetDb(),
                FetchJitter = fetchJitter,
            });
        }

        private static void UseConnection(RedisStorage storage, Action<RedisConnection> action)
        {
            var subscription = new RedisSubscription(storage, RedisUtils.CreateSubscriber());
            using (var connection = new RedisConnection(storage, RedisUtils.GetFirstServer(), RedisUtils.CreateClient(), subscription, new RedisStorageOptions().FetchTimeout))
            {
                action(connection);
            }
        }
    }
}
