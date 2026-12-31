using System.Net.Http.Headers;
using Google.Protobuf;
using OpenTelemetry.Proto.Common.V1;
using OpenTelemetry.Proto.Logs.V1;
using OpenTelemetry.Proto.Metrics.V1;
using OpenTelemetry.Proto.Resource.V1;
using OpenTelemetry.Proto.Trace.V1;

namespace OtelTap.Tests;

[TestClass]
public class OtelTapHttpProtobufReceiverTests
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);

    private static readonly HttpClient HttpClient = new();

    [TestMethod]
    public async Task Start_WithPortZero_ListensOnOsAssignedPort()
    {
        // Act

        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        // Assert

        Assert.IsGreaterThan(0, receiver.HttpPort);

        // An empty export request is valid OTLP, so the receiver should accept it
        await PostAsync(receiver.HttpPort, "/v1/traces");
    }

    [TestMethod]
    public async Task StartAsync_WithPortZero_ListensOnOsAssignedPort()
    {
        // Act

        using var receiver = await OtelTapHttpProtobufReceiver.StartAsync(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        // Assert

        Assert.IsGreaterThan(0, receiver.HttpPort);

        await PostAsync(receiver.HttpPort, "/v1/traces");
    }

    [TestMethod]
    public void Start_OnPortAlreadyInUse_ThrowsPortTaken()
    {
        // Arrange

        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        // Act

        var exception = Assert.ThrowsExactly<OtelTapInitializationException>(() =>
            OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: receiver.HttpPort)));

        // Assert

        Assert.AreEqual(OtelTapStatus.PortTaken, exception.ErrorCode);
    }

    [TestMethod]
    public void Start_WithPortOutOfRange_ThrowsArgumentOutOfRange()
    {
        Assert.ThrowsExactly<ArgumentOutOfRangeException>(() =>
            OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: -1)));

        Assert.ThrowsExactly<ArgumentOutOfRangeException>(() =>
            OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 65536)));
    }

    [TestMethod]
    public async Task StreamTraces_YieldsReceivedResourceSpansAsIs()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        var resourceSpans1 = new ResourceSpans
        {
            Resource = CreateResource("service-1"),
            ScopeSpans =
            {
                new ScopeSpans { Scope = new InstrumentationScope { Name = "scope-1" }, Spans = { new Span { Name = "span-1" } } },
                new ScopeSpans { Scope = new InstrumentationScope { Name = "scope-2" }, Spans = { new Span { Name = "span-2" }, new Span { Name = "span-3" } } },
            }
        };
        var resourceSpans2 = new ResourceSpans
        {
            Resource = CreateResource("service-2"),
            ScopeSpans = { new ScopeSpans { Spans = { new Span { Name = "span-4" } } } }
        };

        // Subscribing before sending anything (the stream only yields what arrives after subscription)
        await using var traces = receiver.StreamTraces(cts.Token).GetAsyncEnumerator();
        var firstMoveNext = traces.MoveNextAsync();

        // Act

        await PostAsync(receiver.HttpPort, "/v1/traces", resourceSpans1, resourceSpans2);

        // Assert

        Assert.IsTrue(await firstMoveNext);
        Assert.AreEqual(resourceSpans1, traces.Current);

        Assert.IsTrue(await traces.MoveNextAsync());
        Assert.AreEqual(resourceSpans2, traces.Current);
    }

    [TestMethod]
    public async Task StreamLogs_YieldsReceivedResourceLogsAsIs()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        var resourceLogs1 = new ResourceLogs
        {
            Resource = CreateResource("service-1"),
            ScopeLogs =
            {
                new ScopeLogs { Scope = new InstrumentationScope { Name = "scope-1" }, LogRecords = { new LogRecord { Body = new AnyValue { StringValue = "log-1" } } } },
                new ScopeLogs { Scope = new InstrumentationScope { Name = "scope-2" }, LogRecords = { new LogRecord { Body = new AnyValue { StringValue = "log-2" } } } },
            }
        };
        var resourceLogs2 = new ResourceLogs
        {
            Resource = CreateResource("service-2"),
            ScopeLogs = { new ScopeLogs { LogRecords = { new LogRecord { Body = new AnyValue { StringValue = "log-3" } } } } }
        };

        await using var logs = receiver.StreamLogs(cts.Token).GetAsyncEnumerator();
        var firstMoveNext = logs.MoveNextAsync();

        // Act

        await PostAsync(receiver.HttpPort, "/v1/logs", resourceLogs1, resourceLogs2);

        // Assert

        Assert.IsTrue(await firstMoveNext);
        Assert.AreEqual(resourceLogs1, logs.Current);

        Assert.IsTrue(await logs.MoveNextAsync());
        Assert.AreEqual(resourceLogs2, logs.Current);
    }

    [TestMethod]
    public async Task StreamMetrics_YieldsReceivedResourceMetricsAsIs()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        var resourceMetrics1 = new ResourceMetrics
        {
            Resource = CreateResource("service-1"),
            ScopeMetrics =
            {
                new ScopeMetrics { Scope = new InstrumentationScope { Name = "scope-1" }, Metrics = { new Metric { Name = "metric-1" } } },
                new ScopeMetrics { Scope = new InstrumentationScope { Name = "scope-2" }, Metrics = { new Metric { Name = "metric-2" } } },
            }
        };
        var resourceMetrics2 = new ResourceMetrics
        {
            Resource = CreateResource("service-2"),
            ScopeMetrics = { new ScopeMetrics { Metrics = { new Metric { Name = "metric-3" } } } }
        };

        await using var metrics = receiver.StreamMetrics(cts.Token).GetAsyncEnumerator();
        var firstMoveNext = metrics.MoveNextAsync();

        // Act

        await PostAsync(receiver.HttpPort, "/v1/metrics", resourceMetrics1, resourceMetrics2);

        // Assert

        Assert.IsTrue(await firstMoveNext);
        Assert.AreEqual(resourceMetrics1, metrics.Current);

        Assert.IsTrue(await metrics.MoveNextAsync());
        Assert.AreEqual(resourceMetrics2, metrics.Current);
    }

    [TestMethod]
    public async Task StreamTraces_WithMultipleSubscribers_EachSubscriberReceivesEverything()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        var resourceSpans = new ResourceSpans { ScopeSpans = { new ScopeSpans { Spans = { new Span { Name = "span-1" } } } } };

        await using var traces1 = receiver.StreamTraces(cts.Token).GetAsyncEnumerator();
        await using var traces2 = receiver.StreamTraces(cts.Token).GetAsyncEnumerator();
        var moveNext1 = traces1.MoveNextAsync();
        var moveNext2 = traces2.MoveNextAsync();

        // Act

        await PostAsync(receiver.HttpPort, "/v1/traces", resourceSpans);

        // Assert

        Assert.IsTrue(await moveNext1);
        Assert.AreEqual(resourceSpans, traces1.Current);

        Assert.IsTrue(await moveNext2);
        Assert.AreEqual(resourceSpans, traces2.Current);
    }

    [TestMethod]
    public async Task AwaitTraceAsync_PassesSpanWithItsResourceAndScopeToPredicate()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        var resource = CreateResource("my-service");
        var scope1 = new InstrumentationScope { Name = "scope-1" };
        var scope2 = new InstrumentationScope { Name = "scope-2" };

        var resourceSpans = new ResourceSpans
        {
            Resource = resource,
            ScopeSpans =
            {
                new ScopeSpans { Scope = scope1, Spans = { new Span { Name = "my-span", Flags = 1 } } },
                new ScopeSpans { Scope = scope2, Spans = { new Span { Name = "my-span", Flags = 2 } } },
            }
        };

        Resource? receivedResource = null;

        var spanTask = receiver.AwaitTraceAsync((span, res, scope) =>
        {
            if (span.Name == "my-span" && scope2.Equals(scope))
            {
                receivedResource = res;
                return true;
            }

            return false;

        }, cts.Token);

        // Act

        await PostAsync(receiver.HttpPort, "/v1/traces", resourceSpans);

        var receivedSpan = await spanTask;

        // Assert

        Assert.AreEqual(resourceSpans.ScopeSpans[1].Spans[0], receivedSpan);
        Assert.AreEqual(resource, receivedResource);
    }

    [TestMethod]
    public async Task AwaitLogAsync_PassesLogRecordWithItsResourceAndScopeToPredicate()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        var resource = CreateResource("my-service");
        var scope1 = new InstrumentationScope { Name = "scope-1" };
        var scope2 = new InstrumentationScope { Name = "scope-2" };

        var resourceLogs = new ResourceLogs
        {
            Resource = resource,
            ScopeLogs =
            {
                new ScopeLogs { Scope = scope1, LogRecords = { new LogRecord { Body = new AnyValue { StringValue = "my-log" }, Flags = 1 } } },
                new ScopeLogs { Scope = scope2, LogRecords = { new LogRecord { Body = new AnyValue { StringValue = "my-log" }, Flags = 2 } } },
            }
        };

        Resource? receivedResource = null;

        var logTask = receiver.AwaitLogAsync((log, res, scope) =>
        {
            if (log.Body.StringValue == "my-log" && scope2.Equals(scope))
            {
                receivedResource = res;
                return true;
            }

            return false;

        }, cts.Token);

        // Act

        await PostAsync(receiver.HttpPort, "/v1/logs", resourceLogs);

        var receivedLog = await logTask;

        // Assert

        Assert.AreEqual(resourceLogs.ScopeLogs[1].LogRecords[0], receivedLog);
        Assert.AreEqual(resource, receivedResource);
    }

    [TestMethod]
    public async Task AwaitMetricAsync_PassesMetricWithItsResourceAndScopeToPredicate()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        var resource = CreateResource("my-service");
        var scope1 = new InstrumentationScope { Name = "scope-1" };
        var scope2 = new InstrumentationScope { Name = "scope-2" };

        var resourceMetrics = new ResourceMetrics
        {
            Resource = resource,
            ScopeMetrics =
            {
                new ScopeMetrics { Scope = scope1, Metrics = { new Metric { Name = "my-metric", Unit = "1" } } },
                new ScopeMetrics { Scope = scope2, Metrics = { new Metric { Name = "my-metric", Unit = "2" } } },
            }
        };

        Resource? receivedResource = null;

        var metricTask = receiver.AwaitMetricAsync((metric, res, scope) =>
        {
            if (metric.Name == "my-metric" && scope2.Equals(scope))
            {
                receivedResource = res;
                return true;
            }

            return false;

        }, cts.Token);

        // Act

        await PostAsync(receiver.HttpPort, "/v1/metrics", resourceMetrics);

        var receivedMetric = await metricTask;

        // Assert

        Assert.AreEqual(resourceMetrics.ScopeMetrics[1].Metrics[0], receivedMetric);
        Assert.AreEqual(resource, receivedResource);
    }

    [TestMethod]
    public async Task AwaitTraceAsync_WhenResourceAndScopeAreMissing_PassesNulls()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        var resourceSpans = new ResourceSpans { ScopeSpans = { new ScopeSpans { Spans = { new Span { Name = "my-span" } } } } };

        bool resourceWasNull = false;
        bool scopeWasNull = false;

        var spanTask = receiver.AwaitTraceAsync((span, resource, scope) =>
        {
            resourceWasNull = resource == null;
            scopeWasNull = scope == null;
            return true;

        }, cts.Token);

        // Act

        await PostAsync(receiver.HttpPort, "/v1/traces", resourceSpans);

        var receivedSpan = await spanTask;

        // Assert

        Assert.AreEqual("my-span", receivedSpan.Name);
        Assert.IsTrue(resourceWasNull);
        Assert.IsTrue(scopeWasNull);
    }

    [TestMethod]
    public async Task AwaitTraceAsync_WithMultipleMatchingAwaiters_EachSpanCompletesOnlyOneAwaiterInOrder()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        var resourceSpans = new ResourceSpans
        {
            ScopeSpans = { new ScopeSpans { Spans = { new Span { Name = "my-span", Flags = 1 }, new Span { Name = "my-span", Flags = 2 } } } }
        };

        var spanTask1 = receiver.AwaitTraceAsync((span, resource, scope) => span.Name == "my-span", cts.Token);
        var spanTask2 = receiver.AwaitTraceAsync((span, resource, scope) => span.Name == "my-span", cts.Token);

        // Act

        await PostAsync(receiver.HttpPort, "/v1/traces", resourceSpans);

        // Assert

        Assert.AreEqual(1u, (await spanTask1).Flags);
        Assert.AreEqual(2u, (await spanTask2).Flags);
    }

    [TestMethod]
    public async Task AwaitTraceAsync_WithNonMatchingSpans_DoesNotComplete()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        var resourceSpans = new ResourceSpans
        {
            ScopeSpans = { new ScopeSpans { Spans = { new Span { Name = "other-span" }, new Span { Name = "last-span" } } } }
        };

        var nonMatchingTask = receiver.AwaitTraceAsync((span, resource, scope) => span.Name == "my-span", cts.Token);
        var lastSpanTask = receiver.AwaitTraceAsync((span, resource, scope) => span.Name == "last-span", cts.Token);

        // Act

        await PostAsync(receiver.HttpPort, "/v1/traces", resourceSpans);

        // Spans are dispatched in order, so once the last one has arrived, all of them have been checked
        await lastSpanTask;

        // Assert

        Assert.IsFalse(nonMatchingTask.IsCompleted);
    }

    [TestMethod]
    public async Task AwaitTraceAsync_WhenCancelled_ThrowsOperationCanceled()
    {
        // Arrange

        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));
        using var cts = new CancellationTokenSource();

        var spanTask = receiver.AwaitTraceAsync((span, resource, scope) => true, cts.Token);

        // Act

        await cts.CancelAsync();

        // Assert

        await Assert.ThrowsAsync<OperationCanceledException>(() => spanTask);
    }

    [TestMethod]
    public async Task AwaitTraceAsync_WhenPredicateThrows_FailsThatAwaitAndKeepsDelivering()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        await using var traces = receiver.StreamTraces(cts.Token).GetAsyncEnumerator();
        var firstMoveNext = traces.MoveNextAsync();

        // Throws on a span without the "http.route" attribute
        var failingTask = receiver.AwaitTraceAsync((span, resource, scope) => span.Attributes.First(a => a.Key == "http.route") != null, cts.Token);
        var firstSpanTask = receiver.AwaitTraceAsync((span, resource, scope) => span.Name == "first", cts.Token);
        var secondSpanTask = receiver.AwaitTraceAsync((span, resource, scope) => span.Name == "second", cts.Token);

        // Act

        await PostAsync(receiver.HttpPort, "/v1/traces",
            new ResourceSpans { ScopeSpans = { new ScopeSpans { Spans = { new Span { Name = "first" } } } } });

        await PostAsync(receiver.HttpPort, "/v1/traces",
            new ResourceSpans { ScopeSpans = { new ScopeSpans { Spans = { new Span { Name = "second" } } } } });

        // Assert

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() => failingTask);

        // The span the failing predicate threw on still reaches other awaiters
        Assert.AreEqual("first", (await firstSpanTask).Name);

        // Polling goes on
        Assert.AreEqual("second", (await secondSpanTask).Name);

        Assert.IsTrue(await firstMoveNext);
        Assert.IsTrue(await traces.MoveNextAsync());
        Assert.AreEqual("second", traces.Current.ScopeSpans[0].Spans[0].Name);
    }

    [TestMethod]
    public async Task AwaitLogAsync_WhenPredicateThrows_FailsThatAwaitAndKeepsDelivering()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        await using var logs = receiver.StreamLogs(cts.Token).GetAsyncEnumerator();
        var firstMoveNext = logs.MoveNextAsync();

        var failingTask = receiver.AwaitLogAsync((log, resource, scope) => log.Attributes.First(a => a.Key == "user.id") != null, cts.Token);
        var firstLogTask = receiver.AwaitLogAsync((log, resource, scope) => log.Body.StringValue == "first", cts.Token);
        var secondLogTask = receiver.AwaitLogAsync((log, resource, scope) => log.Body.StringValue == "second", cts.Token);

        // Act

        await PostAsync(receiver.HttpPort, "/v1/logs",
            new ResourceLogs { ScopeLogs = { new ScopeLogs { LogRecords = { new LogRecord { Body = new AnyValue { StringValue = "first" } } } } } });

        await PostAsync(receiver.HttpPort, "/v1/logs",
            new ResourceLogs { ScopeLogs = { new ScopeLogs { LogRecords = { new LogRecord { Body = new AnyValue { StringValue = "second" } } } } } });

        // Assert

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() => failingTask);

        Assert.AreEqual("first", (await firstLogTask).Body.StringValue);
        Assert.AreEqual("second", (await secondLogTask).Body.StringValue);

        Assert.IsTrue(await firstMoveNext);
        Assert.IsTrue(await logs.MoveNextAsync());
        Assert.AreEqual("second", logs.Current.ScopeLogs[0].LogRecords[0].Body.StringValue);
    }

    [TestMethod]
    public async Task AwaitMetricAsync_WhenPredicateThrows_FailsThatAwaitAndKeepsDelivering()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        await using var metrics = receiver.StreamMetrics(cts.Token).GetAsyncEnumerator();
        var firstMoveNext = metrics.MoveNextAsync();

        var failingTask = receiver.AwaitMetricAsync((metric, resource, scope) => metric.Metadata.First(a => a.Key == "unit.kind") != null, cts.Token);
        var firstMetricTask = receiver.AwaitMetricAsync((metric, resource, scope) => metric.Name == "first", cts.Token);
        var secondMetricTask = receiver.AwaitMetricAsync((metric, resource, scope) => metric.Name == "second", cts.Token);

        // Act

        await PostAsync(receiver.HttpPort, "/v1/metrics",
            new ResourceMetrics { ScopeMetrics = { new ScopeMetrics { Metrics = { new Metric { Name = "first" } } } } });

        await PostAsync(receiver.HttpPort, "/v1/metrics",
            new ResourceMetrics { ScopeMetrics = { new ScopeMetrics { Metrics = { new Metric { Name = "second" } } } } });

        // Assert

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() => failingTask);

        Assert.AreEqual("first", (await firstMetricTask).Name);
        Assert.AreEqual("second", (await secondMetricTask).Name);

        Assert.IsTrue(await firstMoveNext);
        Assert.IsTrue(await metrics.MoveNextAsync());
        Assert.AreEqual("second", metrics.Current.ScopeMetrics[0].Metrics[0].Name);
    }

    [TestMethod]
    public async Task ReemitToUrls_ForwardTelemetryToGivenEndpoints()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        using var target = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        using var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(
            HttpPort: 0,
            ReemitTracesToUrl: $"http://127.0.0.1:{target.HttpPort}/v1/traces",
            ReemitLogsToUrl: $"http://127.0.0.1:{target.HttpPort}/v1/logs",
            ReemitMetricsToUrl: $"http://127.0.0.1:{target.HttpPort}/v1/metrics"));

        var spanTask = target.AwaitTraceAsync((span, resource, scope) => span.Name == "my-span", cts.Token);
        var logTask = target.AwaitLogAsync((log, resource, scope) => log.Body.StringValue == "my-log", cts.Token);
        var metricTask = target.AwaitMetricAsync((metric, resource, scope) => metric.Name == "my-metric", cts.Token);

        // Act

        await PostAsync(receiver.HttpPort, "/v1/traces",
            new ResourceSpans { ScopeSpans = { new ScopeSpans { Spans = { new Span { Name = "my-span" } } } } });

        await PostAsync(receiver.HttpPort, "/v1/logs",
            new ResourceLogs { ScopeLogs = { new ScopeLogs { LogRecords = { new LogRecord { Body = new AnyValue { StringValue = "my-log" } } } } } });

        await PostAsync(receiver.HttpPort, "/v1/metrics",
            new ResourceMetrics { ScopeMetrics = { new ScopeMetrics { Metrics = { new Metric { Name = "my-metric" } } } } });

        // Assert

        Assert.AreEqual("my-span", (await spanTask).Name);
        Assert.AreEqual("my-log", (await logTask).Body.StringValue);
        Assert.AreEqual("my-metric", (await metricTask).Name);
    }

    [TestMethod]
    public async Task Dispose_CompletesActiveStreams()
    {
        // Arrange

        using var cts = new CancellationTokenSource(TestTimeout);
        var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        await using var traces = receiver.StreamTraces(cts.Token).GetAsyncEnumerator();
        await using var logs = receiver.StreamLogs(cts.Token).GetAsyncEnumerator();
        await using var metrics = receiver.StreamMetrics(cts.Token).GetAsyncEnumerator();

        var tracesMoveNext = traces.MoveNextAsync();
        var logsMoveNext = logs.MoveNextAsync();
        var metricsMoveNext = metrics.MoveNextAsync();

        // Act

        receiver.Dispose();

        // Assert

        Assert.IsFalse(await tracesMoveNext);
        Assert.IsFalse(await logsMoveNext);
        Assert.IsFalse(await metricsMoveNext);
    }

    [TestMethod]
    public void Dispose_ReleasesThePort()
    {
        // Arrange

        var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));
        int port = receiver.HttpPort;

        // Act

        receiver.Dispose();

        // Assert

        using var newReceiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: port));

        Assert.AreEqual(port, newReceiver.HttpPort);
    }

    [TestMethod]
    public void Dispose_CalledTwice_DoesNotThrow()
    {
        // Arrange

        var receiver = OtelTapHttpProtobufReceiver.Start(new OtelTapHttpProtobufReceiverSettings(HttpPort: 0));

        // Act

        receiver.Dispose();
        receiver.Dispose();
    }

    private static Resource CreateResource(string serviceName)
    {
        return new Resource
        {
            Attributes = { new KeyValue { Key = "service.name", Value = new AnyValue { StringValue = serviceName } } }
        };
    }

    /// <summary>
    /// Sends an OTLP/HTTP protobuf export request containing the given ResourceSpans/ResourceLogs/ResourceMetrics.
    /// </summary>
    private static async Task PostAsync(int port, string path, params IMessage[] resourceGroups)
    {
        // ExportTraceServiceRequest, ExportLogsServiceRequest and ExportMetricsServiceRequest all consist of
        // a single repeated field #1, holding ResourceSpans/ResourceLogs/ResourceMetrics respectively.
        using var stream = new MemoryStream();
        using (var output = new CodedOutputStream(stream, leaveOpen: true))
        {
            foreach (var group in resourceGroups)
            {
                output.WriteTag(1, WireFormat.WireType.LengthDelimited);
                output.WriteMessage(group);
            }
        }

        using var content = new ByteArrayContent(stream.ToArray());
        content.Headers.ContentType = new MediaTypeHeaderValue("application/x-protobuf");

        using var response = await HttpClient.PostAsync($"http://127.0.0.1:{port}{path}", content);
        response.EnsureSuccessStatusCode();
    }
}
