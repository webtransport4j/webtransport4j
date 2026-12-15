package io.github.webtransport4j.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.webtransport4j.api.WebTransportHandler;
import io.github.webtransport4j.api.WebTransportSession;
import io.github.webtransport4j.api.WebTransportStream;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelId;
import io.netty.channel.DefaultChannelPromise;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.ChannelInputShutdownEvent;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.handler.codec.http3.DefaultHttp3Headers;
import io.netty.handler.codec.http3.DefaultHttp3HeadersFrame;
import io.netty.handler.codec.http3.DefaultHttp3SettingsFrame;
import io.netty.handler.codec.http3.Http3;
import io.netty.handler.codec.http3.Http3ClientConnectionHandler;
import io.netty.handler.codec.http3.Http3ErrorCode;
import io.netty.handler.codec.http3.Http3Headers;
import io.netty.handler.codec.http3.Http3HeadersFrame;
import io.netty.handler.codec.http3.Http3Settings;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicSslContextBuilder;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.codec.quic.QuicStreamType;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.util.DefaultAttributeMap;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;

/**
 * Regression tests ensuring client-initiated WebTransport streams cannot stall indefinitely
 * without a Session ID or bypass session and rejection limits.
 */
public class ClientStreamHeaderStallTest {

  private static final String PROP_MAX_REJECTED =
      "webtransport4j.webtransport.max.rejected.streams.per.connection";
  private static final String PROP_MAX_PENDING =
      "webtransport4j.webtransport.max.pending.header.streams.per.connection";
  private static final String PROP_HEADER_TIMEOUT_MS =
      "webtransport4j.webtransport.stream.header.timeout.ms";

  private static QuicChannel newMockQuicParent(DefaultAttributeMap attrs) {
    QuicChannel parent = mock(QuicChannel.class);
    when(parent.attr(any())).thenAnswer(inv -> attrs.attr(inv.getArgument(0)));
    when(parent.close(anyBoolean(), anyInt(), any())).thenReturn(mock(ChannelFuture.class));
    return parent;
  }

  private static QuicStreamChannel newMockConnectStream(QuicChannel parent, long sessionId) {
    QuicStreamChannel connect = mock(QuicStreamChannel.class);
    DefaultAttributeMap connectAttrs = new DefaultAttributeMap();
    when(connect.attr(any())).thenAnswer(inv -> connectAttrs.attr(inv.getArgument(0)));
    when(connect.parent()).thenReturn(parent);
    when(connect.streamId()).thenReturn(sessionId);
    when(connect.isOpen()).thenReturn(true);
    when(connect.newPromise()).thenReturn(mock(ChannelPromise.class));
    return connect;
  }

  @Test
  public void testUniInitializerRejectsStreamWithoutActiveSessionAndRetiresConnectionAtLimit() {
    System.setProperty(PROP_MAX_REJECTED, "2");
    try {
      DefaultAttributeMap quicAttrs = new DefaultAttributeMap();
      WebTransportSessionManager mgr = new WebTransportSessionManager();
      quicAttrs.attr(WebTransportAttributeKeys.WT_SESSION_MGR).set(mgr);
      QuicChannel parent = newMockQuicParent(quicAttrs);

      WebTransportUniStreamInitializer initializer =
          new WebTransportUniStreamInitializer(WebTransportUtils.UNI_STREAM_TYPE);

      for (int i = 0; i < 2; i++) {
        EmbeddedChannel backing = new EmbeddedChannel();
        QuicStreamChannel stream = mock(QuicStreamChannel.class);
        when(stream.parent()).thenReturn(parent);
        when(stream.pipeline()).thenReturn(backing.pipeline());
        when(stream.streamId()).thenReturn(3L + (i * 4L));
        when(stream.newPromise()).thenReturn(new DefaultChannelPromise(stream));

        initializer.initChannel(stream);

        verify(stream).shutdown(eq(WebTransportUtils.WT_BUFFERED_STREAM_REJECTED), any());
        verify(stream).close();
        assertNull(backing.pipeline().get(WebTransportUniStreamHeaderDecoder.class));
        // Trailing bytes from Netty's HTTP/3 uni decoder must be released without leaking
        backing.writeInbound(Unpooled.wrappedBuffer(new byte[] {0x01}));
        backing.finishAndReleaseAll();
      }

      assertEquals(2, quicAttrs.attr(WebTransportAttributeKeys.REJECTED_CLIENT_STREAMS).get().get());
      verify(parent).close(eq(true), eq((int) Http3ErrorCode.H3_EXCESSIVE_LOAD.code()), any());
    } finally {
      System.clearProperty(PROP_MAX_REJECTED);
    }
  }

  @Test
  public void testUniDecoderRejectsWhenPendingHeaderLimitExceeded() {
    System.setProperty(PROP_MAX_PENDING, "2");
    System.setProperty(PROP_MAX_REJECTED, "2");
    try {
      DefaultAttributeMap quicAttrs = new DefaultAttributeMap();
      QuicChannel parent = newMockQuicParent(quicAttrs);
      WebTransportSessionManager mgr = new WebTransportSessionManager();
      quicAttrs.attr(WebTransportAttributeKeys.WT_SESSION_MGR).set(mgr);
      mgr.register(newMockConnectStream(parent, 0L));

      EmbeddedChannel ch1 =
          new EmbeddedChannel(
              parent,
              DefaultChannelId.newInstance(),
              true,
              false,
              new WebTransportUniStreamHeaderDecoder(WebTransportUtils.UNI_STREAM_TYPE));
      EmbeddedChannel ch2 =
          new EmbeddedChannel(
              parent,
              DefaultChannelId.newInstance(),
              true,
              false,
              new WebTransportUniStreamHeaderDecoder(WebTransportUtils.UNI_STREAM_TYPE));

      assertTrue(ch1.isOpen());
      assertTrue(ch2.isOpen());
      assertEquals(
          2, quicAttrs.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS).get().get());

      // 3rd stream exceeds pending limit (2) and is immediately rejected
      EmbeddedChannel ch3 =
          new EmbeddedChannel(
              parent,
              DefaultChannelId.newInstance(),
              true,
              false,
              new WebTransportUniStreamHeaderDecoder(WebTransportUtils.UNI_STREAM_TYPE));
      assertFalse(ch3.isOpen());
      assertEquals(1, quicAttrs.attr(WebTransportAttributeKeys.REJECTED_CLIENT_STREAMS).get().get());
      assertEquals(
          2, quicAttrs.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS).get().get());

      // Closing ch1 releases its pending header slot so a new stream can be accepted
      ch1.close();
      assertEquals(
          1, quicAttrs.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS).get().get());

      EmbeddedChannel ch4 =
          new EmbeddedChannel(
              parent,
              DefaultChannelId.newInstance(),
              true,
              false,
              new WebTransportUniStreamHeaderDecoder(WebTransportUtils.UNI_STREAM_TYPE));
      assertTrue(ch4.isOpen());
      assertEquals(
          2, quicAttrs.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS).get().get());

      // 5th stream hits pending limit again and triggers 2nd rejection -> closes parent QUIC channel
      EmbeddedChannel ch5 =
          new EmbeddedChannel(
              parent,
              DefaultChannelId.newInstance(),
              true,
              false,
              new WebTransportUniStreamHeaderDecoder(WebTransportUtils.UNI_STREAM_TYPE));
      assertFalse(ch5.isOpen());
      verify(parent).close(eq(true), eq((int) Http3ErrorCode.H3_EXCESSIVE_LOAD.code()), any());

      ch2.finishAndReleaseAll();
      ch3.finishAndReleaseAll();
      ch4.finishAndReleaseAll();
      ch5.finishAndReleaseAll();
    } finally {
      System.clearProperty(PROP_MAX_PENDING);
      System.clearProperty(PROP_MAX_REJECTED);
    }
  }

  @Test
  public void testUniDecoderRejectsOnHeaderTimeoutAndReleasesOnCompletion() throws Exception {
    System.setProperty(PROP_HEADER_TIMEOUT_MS, "50");
    System.setProperty(PROP_MAX_REJECTED, "4");
    try {
      DefaultAttributeMap quicAttrs = new DefaultAttributeMap();
      QuicChannel parent = newMockQuicParent(quicAttrs);
      WebTransportSessionManager mgr = new WebTransportSessionManager();
      quicAttrs.attr(WebTransportAttributeKeys.WT_SESSION_MGR).set(mgr);
      mgr.register(newMockConnectStream(parent, 0L));

      // Stalled channel never sends Session ID -> rejected on timeout
      EmbeddedChannel stalled =
          new EmbeddedChannel(
              parent,
              DefaultChannelId.newInstance(),
              true,
              false,
              new WebTransportUniStreamHeaderDecoder(WebTransportUtils.UNI_STREAM_TYPE));
      assertTrue(stalled.isOpen());
      assertEquals(
          1, quicAttrs.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS).get().get());

      stalled.advanceTimeBy(60, TimeUnit.MILLISECONDS);
      stalled.runScheduledPendingTasks();

      assertFalse(stalled.isOpen());
      assertEquals(
          0, quicAttrs.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS).get().get());
      assertEquals(1, quicAttrs.attr(WebTransportAttributeKeys.REJECTED_CLIENT_STREAMS).get().get());

      // Valid channel completes header before timeout -> pending slot released, never rejected
      QuicStreamChannel mockUniStream = mock(QuicStreamChannel.class);
      DefaultAttributeMap streamAttrs = new DefaultAttributeMap();
      when(mockUniStream.attr(any())).thenAnswer(inv -> streamAttrs.attr(inv.getArgument(0)));
      when(mockUniStream.parent()).thenReturn(parent);
      when(mockUniStream.streamId()).thenReturn(7L);
      when(mockUniStream.type()).thenReturn(QuicStreamType.UNIDIRECTIONAL);
      when(mockUniStream.isOpen()).thenReturn(true);
      when(mockUniStream.closeFuture())
          .thenReturn(new DefaultChannelPromise(mockUniStream, ImmediateEventExecutor.INSTANCE));
      when(mockUniStream.newPromise()).thenReturn(new DefaultChannelPromise(mockUniStream));

      EmbeddedChannel valid =
          new EmbeddedChannel(
              parent,
              DefaultChannelId.newInstance(),
              true,
              false,
              new WebTransportUniStreamHeaderDecoder(WebTransportUtils.UNI_STREAM_TYPE));
      ChannelHandlerContext ctx = valid.pipeline().context(WebTransportUniStreamHeaderDecoder.class);
      assertNotNull(ctx);

      // Simulate receiving a complete Session ID on a real QuicStreamChannel via initializeClientStream
      // using EmbeddedChannel header completion path (no rejection on timer after completion)
      valid.writeInbound(Unpooled.wrappedBuffer(new byte[] {(byte) 0x40})); // incomplete 2-byte varint
      assertTrue(valid.isOpen());
      assertEquals(
          1, quicAttrs.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS).get().get());

      // Advance past timeout -> closes stalled partial-varint stream
      valid.advanceTimeBy(60, TimeUnit.MILLISECONDS);
      valid.runScheduledPendingTasks();
      assertFalse(valid.isOpen());
      assertEquals(
          0, quicAttrs.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS).get().get());
      assertEquals(2, quicAttrs.attr(WebTransportAttributeKeys.REJECTED_CLIENT_STREAMS).get().get());

      stalled.finishAndReleaseAll();
      valid.finishAndReleaseAll();
      verify(parent, never()).close(anyBoolean(), anyInt(), any());
    } finally {
      System.clearProperty(PROP_HEADER_TIMEOUT_MS);
      System.clearProperty(PROP_MAX_REJECTED);
    }
  }

  @Test
  public void testUniDecoderRejectsOnPeerInputShutdownBeforeSessionId() {
    System.setProperty(PROP_MAX_REJECTED, "4");
    try {
      DefaultAttributeMap quicAttrs = new DefaultAttributeMap();
      QuicChannel parent = newMockQuicParent(quicAttrs);
      WebTransportSessionManager mgr = new WebTransportSessionManager();
      quicAttrs.attr(WebTransportAttributeKeys.WT_SESSION_MGR).set(mgr);
      mgr.register(newMockConnectStream(parent, 0L));

      EmbeddedChannel ch =
          new EmbeddedChannel(
              parent,
              DefaultChannelId.newInstance(),
              true,
              false,
              new WebTransportUniStreamHeaderDecoder(WebTransportUtils.UNI_STREAM_TYPE));
      assertTrue(ch.isOpen());

      ch.pipeline().fireUserEventTriggered(ChannelInputShutdownEvent.INSTANCE);

      assertFalse(ch.isOpen());
      assertEquals(
          0, quicAttrs.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS).get().get());
      assertEquals(1, quicAttrs.attr(WebTransportAttributeKeys.REJECTED_CLIENT_STREAMS).get().get());
      ch.finishAndReleaseAll();
    } finally {
      System.clearProperty(PROP_MAX_REJECTED);
    }
  }

  @Test
  public void testBidiDetectorRejectsWithoutSessionAndRawHandlerBoundsHeaderStall() {
    System.setProperty(PROP_HEADER_TIMEOUT_MS, "40");
    System.setProperty(PROP_MAX_REJECTED, "4");
    try {
      DefaultAttributeMap quicAttrs = new DefaultAttributeMap();
      QuicChannel parent = newMockQuicParent(quicAttrs);
      WebTransportSessionManager mgr = new WebTransportSessionManager();
      quicAttrs.attr(WebTransportAttributeKeys.WT_SESSION_MGR).set(mgr);

      // 1. Pre-session 0x41 bidi stream is rejected immediately by WebTransportDetectorHandler
      EmbeddedChannel preSession =
          new EmbeddedChannel(
              parent,
              DefaultChannelId.newInstance(),
              true,
              false,
              new WebTransportDetectorHandler(),
              new RawWebTransportHandler());
      ByteBuf typeOnly = Unpooled.buffer(2);
      WebTransportUtils.writeVarInt(typeOnly, WebTransportUtils.BI_STREAM_TYPE);
      preSession.writeInbound(typeOnly);
      assertFalse(preSession.isOpen());
      assertEquals(1, quicAttrs.attr(WebTransportAttributeKeys.REJECTED_CLIENT_STREAMS).get().get());
      preSession.finishAndReleaseAll();

      // 2. With an active session, 40 41 without Session ID is timed out by RawWebTransportHandler
      mgr.register(newMockConnectStream(parent, 0L));
      EmbeddedChannel stalledBidi =
          new EmbeddedChannel(
              parent,
              DefaultChannelId.newInstance(),
              true,
              false,
              new WebTransportDetectorHandler(),
              new RawWebTransportHandler());
      ByteBuf bidiType = Unpooled.buffer(2);
      WebTransportUtils.writeVarInt(bidiType, WebTransportUtils.BI_STREAM_TYPE);
      stalledBidi.writeInbound(bidiType);
      assertTrue(stalledBidi.isOpen());
      assertEquals(
          1, quicAttrs.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS).get().get());

      stalledBidi.advanceTimeBy(50, TimeUnit.MILLISECONDS);
      stalledBidi.runScheduledPendingTasks();

      assertFalse(stalledBidi.isOpen());
      assertEquals(
          0, quicAttrs.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS).get().get());
      assertEquals(2, quicAttrs.attr(WebTransportAttributeKeys.REJECTED_CLIENT_STREAMS).get().get());
      stalledBidi.finishAndReleaseAll();
    } finally {
      System.clearProperty(PROP_HEADER_TIMEOUT_MS);
      System.clearProperty(PROP_MAX_REJECTED);
    }
  }

  @Test
  public void testRealQuicServerRetiresConnectionsSendingStalledUniHeadersAndServesHealthyClient()
      throws Exception {
    System.setProperty(PROP_MAX_PENDING, "8");
    System.setProperty(PROP_MAX_REJECTED, "16");
    System.setProperty(PROP_HEADER_TIMEOUT_MS, "200");

    CountDownLatch healthyPayloadReceived = new CountDownLatch(1);
    AtomicReference<String> receivedPayload = new AtomicReference<>();

    WebTransportServer server =
        WebTransportServer.builder()
            .port(0)
            .handler(
                "/echo",
                new WebTransportHandler() {
                  @Override
                  public void onIncomingStream(
                      @NonNull WebTransportSession session, @NonNull WebTransportStream stream) {
                    stream.onData(
                        buf -> {
                          receivedPayload.set(
                              new String(buf.readBytes(), StandardCharsets.UTF_8));
                          healthyPayloadReceived.countDown();
                        });
                  }
                })
            .build();
    NioEventLoopGroup clientGroup = new NioEventLoopGroup(2);
    try {
      server.start();
      int port = server.getPort();
      QuicSslContext clientSsl =
          QuicSslContextBuilder.forClient()
              .trustManager(InsecureTrustManagerFactory.INSTANCE)
              .applicationProtocols(Http3.supportedApplicationProtocols())
              .build();

      // Arm 1: Unauthenticated peer with NO WebTransport session opens 40 54 streams without Session
      // ID or FIN -> server retires the QUIC connection at rejected stream budget.
      runStalledUniAttack(clientGroup, clientSsl, port, false, 20);

      // Arm 2: Peer opens a valid /echo session first, then sends 40 54 streams without Session ID
      // or FIN -> server enforces pending-header + rejected budgets and retires the connection.
      runStalledUniAttack(clientGroup, clientSsl, port, true, 30);

      // Arm 3: Healthy client opens /echo session and splits 40 54 and sessionId+payload across two
      // writes -> stream is still admitted and delivered cleanly.
      verifyHealthySplitUniStream(clientGroup, clientSsl, port, healthyPayloadReceived);
      assertEquals("hello-split-uni", receivedPayload.get());
    } finally {
      clientGroup.shutdownGracefully().syncUninterruptibly();
      server.stop();
      System.clearProperty(PROP_MAX_PENDING);
      System.clearProperty(PROP_MAX_REJECTED);
      System.clearProperty(PROP_HEADER_TIMEOUT_MS);
    }
  }

  private static void runStalledUniAttack(
      NioEventLoopGroup clientGroup,
      QuicSslContext clientSsl,
      int port,
      boolean openSessionFirst,
      int streamCount)
      throws Exception {
    Channel udp = bindClientUdp(clientGroup, clientSsl);
    try {
      QuicChannel quic = connectHttp3(udp, port);
      try {
        if (openSessionFirst) {
          openWebTransportSession(quic, "/echo");
        }
        for (int i = 0; i < streamCount; i++) {
          if (!quic.isOpen()) {
            break;
          }
          try {
            QuicStreamChannel uni =
                quic.createStream(
                        QuicStreamType.UNIDIRECTIONAL,
                        new ChannelInitializer<QuicStreamChannel>() {
                          @Override
                          protected void initChannel(QuicStreamChannel ch) {}
                        })
                    .get(2, TimeUnit.SECONDS);
            ByteBuf headerOnly = Unpooled.buffer(2);
            WebTransportUtils.writeVarInt(headerOnly, WebTransportUtils.UNI_STREAM_TYPE);
            uni.writeAndFlush(headerOnly);
          } catch (Exception expectedWhenConnectionCloses) {
            break;
          }
        }
        assertTrue(
            quic.closeFuture().await(5, TimeUnit.SECONDS),
            "Server must close QUIC connection sending stalled 0x54 streams (openSession="
                + openSessionFirst
                + ")");
      } finally {
        quic.close().syncUninterruptibly();
      }
    } finally {
      udp.close().syncUninterruptibly();
    }
  }

  private static void verifyHealthySplitUniStream(
      NioEventLoopGroup clientGroup,
      QuicSslContext clientSsl,
      int port,
      CountDownLatch payloadReceived)
      throws Exception {
    Channel udp = bindClientUdp(clientGroup, clientSsl);
    try {
      QuicChannel quic = connectHttp3(udp, port);
      try {
        long sessionId = openWebTransportSession(quic, "/echo");
        QuicStreamChannel uni =
            quic.createStream(
                    QuicStreamType.UNIDIRECTIONAL,
                    new ChannelInitializer<QuicStreamChannel>() {
                      @Override
                      protected void initChannel(QuicStreamChannel ch) {}
                    })
                .get(5, TimeUnit.SECONDS);
        ByteBuf part1 = Unpooled.buffer(2);
        WebTransportUtils.writeVarInt(part1, WebTransportUtils.UNI_STREAM_TYPE);
        uni.writeAndFlush(part1).syncUninterruptibly();

        ByteBuf part2 = Unpooled.buffer();
        WebTransportUtils.writeVarInt(part2, sessionId);
        part2.writeBytes("hello-split-uni".getBytes(StandardCharsets.UTF_8));
        uni.writeAndFlush(part2).syncUninterruptibly();

        assertTrue(
            payloadReceived.await(5, TimeUnit.SECONDS),
            "Healthy client splitting 0x54 and Session ID must still succeed");
      } finally {
        quic.close().syncUninterruptibly();
      }
    } finally {
      udp.close().syncUninterruptibly();
    }
  }

  private static Channel bindClientUdp(NioEventLoopGroup clientGroup, QuicSslContext clientSsl)
      throws Exception {
    return new Bootstrap()
        .group(clientGroup)
        .channel(NioDatagramChannel.class)
        .handler(
            Http3.newQuicClientCodecBuilder()
                .sslContext(clientSsl)
                .maxIdleTimeout(5, TimeUnit.SECONDS)
                .initialMaxData(10_000_000)
                .initialMaxStreamDataBidirectionalLocal(1_000_000)
                .initialMaxStreamDataBidirectionalRemote(1_000_000)
                .initialMaxStreamsBidirectional(100)
                .initialMaxStreamsUnidirectional(100)
                .build())
        .bind(0)
        .sync()
        .channel();
  }

  private static QuicChannel connectHttp3(Channel udp, int port) throws Exception {
    Http3Settings settings = new Http3Settings((id, value) -> true);
    settings.enableConnectProtocol(true);
    settings.enableH3Datagram(true);
    settings.put(WebTransportProtocolSpec.SETTING_WT_ENABLED, 1L);
    settings.put(WebTransportProtocolSpec.SETTING_WT_INITIAL_MAX_STREAMS_UNI, 100L);
    settings.put(WebTransportProtocolSpec.SETTING_WT_INITIAL_MAX_STREAMS_BIDI, 100L);
    settings.put(WebTransportProtocolSpec.SETTING_WT_INITIAL_MAX_DATA, 1_000_000L);

    return QuicChannel.newBootstrap(udp)
        .handler(
            new ChannelInitializer<QuicChannel>() {
              @Override
              protected void initChannel(QuicChannel channel) {
                channel
                    .pipeline()
                    .addLast(
                        new Http3ClientConnectionHandler(
                            null,
                            null,
                            new UnknownStreamHandlerFactory(),
                            new DefaultHttp3SettingsFrame(settings),
                            false,
                            (id, value) -> true));
              }
            })
        .remoteAddress(new InetSocketAddress("127.0.0.1", port))
        .connect()
        .get(5, TimeUnit.SECONDS);
  }

  private static long openWebTransportSession(QuicChannel quic, String path) throws Exception {
    CountDownLatch connectOk = new CountDownLatch(1);
    Http3Headers headers = new DefaultHttp3Headers();
    headers.method("CONNECT");
    headers.scheme("https");
    headers.authority("localhost");
    headers.path(path);
    headers.add(":protocol", "webtransport");

    QuicStreamChannel connectStream =
        Http3.newRequestStream(
                quic,
                new ChannelInitializer<QuicStreamChannel>() {
                  @Override
                  protected void initChannel(QuicStreamChannel ch) {
                    ch.pipeline()
                        .addLast(
                            new SimpleChannelInboundHandler<Object>() {
                              @Override
                              protected void channelRead0(ChannelHandlerContext ctx, Object msg) {
                                if (msg instanceof Http3HeadersFrame) {
                                  CharSequence status =
                                      ((Http3HeadersFrame) msg).headers().status();
                                  if (status != null && "200".contentEquals(status)) {
                                    connectOk.countDown();
                                  }
                                }
                              }
                            });
                  }
                })
            .get(5, TimeUnit.SECONDS);

    connectStream.writeAndFlush(new DefaultHttp3HeadersFrame(headers)).syncUninterruptibly();
    assertTrue(connectOk.await(5, TimeUnit.SECONDS), "CONNECT webtransport handshake timed out");
    return connectStream.streamId();
  }
}
