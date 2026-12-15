package io.github.webtransport4j.server;

import io.github.webtransport4j.api.WebTransportMetricsListener;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.handler.codec.http3.DefaultHttp3DataFrame;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.codec.quic.QuicStreamType;
import io.netty.handler.traffic.ChannelTrafficShapingHandler;
import io.netty.handler.traffic.GlobalTrafficShapingHandler;
import io.netty.util.Attribute;
import io.netty.util.AttributeKey;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.Promise;
import io.netty.util.concurrent.ScheduledFuture;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility constants and methods for WebTransport.
 *
 * @author https://github.com/sanjomo
 * @date 20/01/26 10:58 pm
 */
public class WebTransportUtils {

  private static final Logger logger = LoggerFactory.getLogger(WebTransportUtils.class);

  // WebTransport Unidirectional ID
  public static final long UNI_STREAM_TYPE = WebTransportProtocolSpec.WT_STREAM_TYPE_UNI;

  // WebTransport Bidirectional
  public static final long BI_STREAM_TYPE = WebTransportProtocolSpec.WT_STREAM_TYPE_BIDI;

  // WebTransport HTTP/3 Error Codes (Section 9.5 of draft-16 / RFC 9297 spec)
  public static final int WT_BUFFERED_STREAM_REJECTED =
      WebTransportProtocolSpec.WT_BUFFERED_STREAM_REJECTED;

  public static final int WT_SESSION_GONE = WebTransportProtocolSpec.WT_SESSION_GONE;

  public static final int WT_FLOW_CONTROL_ERROR = WebTransportProtocolSpec.WT_FLOW_CONTROL_ERROR;

  public static final int WT_ALPN_ERROR = WebTransportProtocolSpec.WT_ALPN_ERROR;

  public static final int WT_REQUIREMENTS_NOT_MET =
      WebTransportProtocolSpec.WT_REQUIREMENTS_NOT_MET;

  /**
   * Converts an unsigned session status to Netty's signed stream shutdown code. Negative ints
   * would be sign-extended to oversized unsigned native errors; retain the original status on
   * the session and use zero for transport shutdown when it cannot be represented safely.
   */
  static int toStreamShutdownCode(long closeCode) {
    return (closeCode < 0) || (closeCode > Integer.MAX_VALUE) ? 0 : (int) closeCode;
  }

  /**
   * Checks whether the given stream ID corresponds to a client-initiated bidirectional stream as
   * defined in RFC 9000 Section 2.1 (streamId % 4 == 0).
   *
   * @param streamId stream identifier
   * @return true if non-negative and streamId % 4 == 0
   */
  public static boolean isClientInitiatedBidirectionalStream(long streamId) {
    return streamId >= 0 && (streamId % 4L == 0L);
  }

  /**
   * Safely retrieves the {@link WebTransportMetricsListener} from a QUIC channel attribute. Returns
   * {@code null} if the attribute or its value is null (e.g., in unit test mocks).
   */
  public static @Nullable WebTransportMetricsListener getMetrics(@Nullable QuicChannel quic) {
    if (quic == null) {
      return null;
    }
    Attribute<WebTransportMetricsListener> attr =
        quic.attr(WebTransportAttributeKeys.METRICS_LISTENER);
    return attr != null ? attr.get() : null;
  }

  /**
   * Safely retrieves the {@link WebTransportMetricsListener} from any Channel: resolves the parent
   * QuicChannel automatically if the channel is a QuicStreamChannel.
   */
  public static @Nullable WebTransportMetricsListener getMetrics(@Nullable Channel channel) {
    if (channel == null) {
      return null;
    }
    QuicChannel quic =
        (channel instanceof QuicStreamChannel)
            ? ((QuicStreamChannel) channel).parent()
            : (channel instanceof QuicChannel ? (QuicChannel) channel : null);
    return getMetrics(quic);
  }

  /**
   * Creates a new Server-Initiated Unidirectional Stream.
   *
   * @param connectStreamChannel The parent connect stream channel
   * @param byPassLimit Whether to bypass flow control stream limits
   * @param streamHandler The channel handler to add to the stream pipeline
   * @return A Future that completes with the QuicStreamChannel
   */
  public static @NonNull Future<QuicStreamChannel> createUniStream(
      @NonNull QuicStreamChannel connectStreamChannel,
      boolean byPassLimit,
      @NonNull ChannelHandler streamHandler) {
    return wrapFutureStreamChannel(
        QuicStreamType.UNIDIRECTIONAL, streamHandler, connectStreamChannel, byPassLimit);
  }

  /**
   * Creates a new Server-Initiated Bidirectional Stream.
   *
   * @param connectStreamChannel The parent connect stream channel
   * @param byPassLimit Whether to bypass flow control stream limits
   * @param streamHandler The channel handler to add to the stream pipeline
   * @return A Future that completes with the QuicStreamChannel
   */
  public static @NonNull Future<QuicStreamChannel> createBiStream(
      @NonNull QuicStreamChannel connectStreamChannel,
      boolean byPassLimit,
      @NonNull ChannelHandler streamHandler) {
    // 1. Request Stream Creation
    return wrapFutureStreamChannel(
        QuicStreamType.BIDIRECTIONAL, streamHandler, connectStreamChannel, byPassLimit);
  }

  private static @NonNull Future<QuicStreamChannel> wrapFutureStreamChannel(
      @NonNull QuicStreamType quicStreamType,
      @NonNull ChannelHandler streamHandler,
      @NonNull QuicStreamChannel connectStreamChannel,
      boolean byPassLimit) {
    io.netty.channel.EventLoop owner = connectStreamChannel.parent().eventLoop();
    if (owner.inEventLoop()) {
      return createStreamOnEventLoop(
          quicStreamType, streamHandler, connectStreamChannel, byPassLimit);
    }
    Promise<QuicStreamChannel> result = owner.newPromise();
    try {
      owner.execute(
          () -> {
            try {
              createStreamOnEventLoop(
                      quicStreamType, streamHandler, connectStreamChannel, byPassLimit)
                  .addListener(
                      future -> {
                        if (future.isSuccess()) {
                          result.trySuccess((QuicStreamChannel) future.getNow());
                        } else {
                          result.tryFailure(future.cause());
                        }
                      });
            } catch (RuntimeException failure) {
              result.tryFailure(failure);
            }
          });
    } catch (java.util.concurrent.RejectedExecutionException failure) {
      result.tryFailure(failure);
    }
    return result;
  }

  // The QUIC owner serializes admission and reservation for any implementation of the session SPI.
  private static @NonNull Future<QuicStreamChannel> createStreamOnEventLoop(
      QuicStreamType quicStreamType,
      ChannelHandler streamHandler,
      QuicStreamChannel connectStreamChannel,
      boolean byPassLimit) {
    Promise<QuicStreamChannel> promise = connectStreamChannel.parent().eventLoop().newPromise();
    WebTransportSessionManager mgr =
        connectStreamChannel.parent().attr(WebTransportAttributeKeys.WT_SESSION_MGR).get();
    NettyWebTransportSession session =
        mgr != null ? mgr.get(connectStreamChannel.streamId()) : null;
    if (session == null) {
      promise.setFailure(
          new IllegalStateException("Session not found: " + connectStreamChannel.streamId()));
      return promise;
    }
    if (!session.isOpen()) {
      promise.setFailure(
          new IllegalStateException(
              "Cannot create stream: session " + connectStreamChannel.streamId() + " is CLOSED"));
      return promise;
    }
    if (!byPassLimit && session.isFlowControlEnabled()) {
      long current =
          QuicStreamType.BIDIRECTIONAL == quicStreamType
              ? session.getServerInitiatedStreamsBidi()
              : session.getServerInitiatedStreamsUni();
      long max =
          QuicStreamType.BIDIRECTIONAL == quicStreamType
              ? session.getPeerSettingsMaxStreamsBidi()
              : session.getPeerSettingsMaxStreamsUni();
      if (current >= max) {
        logger.warn(
            "❌ WebTransport stream limit exceeded for session {}: {} >= {}. Stream creation"
                + " failed.",
            connectStreamChannel.streamId(),
            current,
            max);
        sendStreamsBlockedCapsule(
            session.getConnectStream(), QuicStreamType.BIDIRECTIONAL == quicStreamType, max);
        promise.setFailure(
            new IllegalStateException(
                (QuicStreamType.BIDIRECTIONAL == quicStreamType
                        ? "Bidirectional"
                        : "Unidirectional")
                    + " stream limit exceeded"));
        return promise;
      }
    }
    if (QuicStreamType.BIDIRECTIONAL == quicStreamType) {
      session.incrementAndGetServerInitiatedStreamsBidi();
    } else {
      session.incrementAndGetServerInitiatedStreamsUni();
    }
    return connectStreamChannel
        .parent()
        .createStream(quicStreamType, streamHandler)
        .addListener(
            (Future<QuicStreamChannel> future) -> {
              if (!future.isSuccess()) {
                promise.setFailure(future.cause());
                return;
              }
              QuicStreamChannel stream = future.getNow();
              if (!session.isOpen()) {
                stream.close();
                promise.setFailure(
                    new IllegalStateException(
                        "Cannot create stream: session "
                            + connectStreamChannel.streamId()
                            + " is CLOSED"));
                return;
              }
              // Set channel attributes so other handlers/logs can retrieve them
              stream
                  .attr(WebTransportAttributeKeys.SESSION_ID_KEY)
                  .set(connectStreamChannel.streamId());
              stream
                  .attr(WebTransportAttributeKeys.STREAM_TYPE_KEY)
                  .set(
                      stream.type() == QuicStreamType.BIDIRECTIONAL
                          ? BI_STREAM_TYPE
                          : UNI_STREAM_TYPE);
              stream.attr(WebTransportAttributeKeys.SERVER_INITIATED_KEY).set(true);
              // 2. Write the Mandatory Header: [0x41] [SessionID]
              ByteBuf header = stream.alloc().buffer(16);
              try {
                writeVarInt(
                    header,
                    stream.type() == QuicStreamType.BIDIRECTIONAL
                        ? BI_STREAM_TYPE
                        : UNI_STREAM_TYPE);
                writeVarInt(header, connectStreamChannel.streamId());
                stream.writeAndFlush(header, stream.voidPromise());
                boolean isBidi = stream.type() == QuicStreamType.BIDIRECTIONAL;
                if (isBidi) {
                  session.getActiveServerInitiatedBi().add(stream);
                } else {
                  session.getActiveServerInitiatedUni().add(stream);
                }
                final long metricSessionId = connectStreamChannel.streamId();
                final long metricStreamId = stream.streamId();
                final WebTransportMetricsListener metrics =
                    getMetrics(connectStreamChannel.parent());
                if (metrics != null) {
                  metrics.onStreamOpened(metricSessionId, metricStreamId, isBidi);
                }
                stream
                    .closeFuture()
                    .addListener(
                        f -> {
                          if (isBidi) {
                            session.getActiveServerInitiatedBi().remove(stream);
                          } else {
                            session.getActiveServerInitiatedUni().remove(stream);
                          }
                          if (metrics != null) {
                            metrics.onStreamClosed(metricSessionId, metricStreamId);
                          }
                        });
                promise.setSuccess(stream);
              } catch (Exception e) {
                header.release();
                stream.close();
                promise.setFailure(e);
              }
            });
  }

  /** Writes a QUIC variable-length integer to the buffer. */
  public static void writeVarInt(@NonNull ByteBuf out, long value) {
    // QUIC VarInts are limited to 62 bits (max roughly 4.6 quintillion)
    // 0x3FFFFFFFFFFFFFFF is the max valid value (2^62 - 1)
    if (value < 0 || value > WebTransportProtocolSpec.MAX_QUIC_VAR_INT) {
      throw new IllegalArgumentException("Invalid QUIC VarInt: " + value);
    }
    // "LZCNT" calculation - extremely fast on modern CPUs
    int requiredBits = 64 - Long.numberOfLeadingZeros(value);
    if (requiredBits <= 6) {
      // 1 Byte (00xxxxxx)
      out.writeByte((int) value);
    } else if (requiredBits <= 14) {
      // 2 Bytes (01xxxxxx...)
      // We cast to int, but writeShort only uses the lower 16 bits
      out.writeShort((int) (value | 0x4000L));
    } else if (requiredBits <= 30) {
      // 4 Bytes (10xxxxxx...)
      out.writeInt((int) (value | 0x80000000L));
    } else {
      // 8 Bytes (11xxxxxx...)
      out.writeLong(value | 0xC000000000000000L);
    }
  }

  /** Returns the number of bytes needed to encode the given value as a VarInt. */
  public static int varIntLength(long value) {
    if (value < 0 || value > WebTransportProtocolSpec.MAX_QUIC_VAR_INT) {
      throw new IllegalArgumentException("Invalid QUIC VarInt: " + value);
    }
    int requiredBits = 64 - Long.numberOfLeadingZeros(value);
    if (requiredBits <= 6) {
      return 1;
    } else if (requiredBits <= 14) {
      return 2;
    } else if (requiredBits <= 30) {
      return 4;
    } else {
      return 8;
    }
  }

  /** Writes a WebTransport capsule to the buffer. */
  public static void writeCapsule(@NonNull ByteBuf out, long type, long value) {
    int valueLen = varIntLength(value);
    writeVarInt(out, type);
    writeVarInt(out, valueLen);
    writeVarInt(out, value);
  }

  /** Reads a QUIC variable-length integer from the buffer. */
  public static long readVariableLengthInt(@NonNull ByteBuf in) {
    // 1. Quick check: Is there even 1 byte to peek?
    if (!in.isReadable()) {
      return -1;
    }
    // 2. Peek at the first byte (unsigned) to determine the length
    // We do NOT move the readerIndex yet.
    int first = in.getUnsignedByte(in.readerIndex());
    // 3. OPTIMIZATION: Calculate length using bit shifts
    // The top 2 bits (0-3) map perfectly to powers of 2 (1, 2, 4, 8)
    // 00 (0) -> 1 << 0 = 1 byte
    // 01 (1) -> 1 << 1 = 2 bytes
    // 10 (2) -> 1 << 2 = 4 bytes
    // 11 (3) -> 1 << 3 = 8 bytes
    int len = 1 << (first >> 6);
    // 4. Check if we have the full integer available
    if (in.readableBytes() < len) {
      return -1;
    }
    // 5. Read and mask (strip the prefix bits)
    switch (len) {
      case 1:
        // Prefix 00: No masking needed (value is 0-63)
        return in.readUnsignedByte();
      case 2:
        // Prefix 01: Mask with 0x3FFF (14 bits)
        return in.readShort() & 0x3FFF;
      case 4:
        // Prefix 10: Mask with 0x3FFFFFFF (30 bits)
        return in.readInt() & 0x3FFFFFFF;
      case 8:
        // Prefix 11: Mask with 0x3FFFF... (62 bits)
        return in.readLong() & 0x3FFFFFFFFFFFFFFFL;
      default:
        throw new IllegalStateException("Should not happen");
    }
  }

  private static void sendCapsule(
      @NonNull QuicStreamChannel connectStream,
      long capsuleType,
      long value,
      @NonNull String capsuleName) {
    ByteBuf buf =
        (connectStream.alloc() != null) ? connectStream.alloc().buffer() : Unpooled.buffer();
    try {
      writeCapsule(buf, capsuleType, value);
      int totalBytes = buf.readableBytes();
      if (logger.isTraceEnabled()) {
        String capsuleHex = ByteBufUtil.hexDump(buf);
        String frameHex = "";
        ByteBuf frameBuf =
            (connectStream.alloc() != null) ? connectStream.alloc().buffer() : Unpooled.buffer();
        try {
          // HTTP/3 DATA Frame Type
          writeVarInt(frameBuf, 0x00);
          // Payload Length
          writeVarInt(frameBuf, totalBytes);
          frameBuf.writeBytes(buf.duplicate());
          frameHex = ByteBufUtil.hexDump(frameBuf);
        } finally {
          frameBuf.release();
        }
        logger.trace(
            "📤 Writing DefaultHttp3DataFrame with {} Capsule (Type: 0x{}, Value/Limit: {}, Total"
                + " Bytes: {})",
            capsuleName,
            Long.toHexString(capsuleType),
            value,
            totalBytes);
        logger.trace("   ├── Capsule Bytes:      {}", capsuleHex);
        logger.trace("   └── HTTP/3 Frame Bytes: {}", frameHex);
      }
      ChannelFuture future = connectStream.writeAndFlush(new DefaultHttp3DataFrame(buf));
      if (future != null) {
        future.addListener(
            f -> {
              if (f.isSuccess()) {
                logger.debug(
                    "✅ Capsule writeAndFlush SUCCESS (buffered/handed off to QUIC stack) for Type"
                        + " 0x{}",
                    Long.toHexString(capsuleType));
              } else {
                logger.error(
                    "❌ Capsule writeAndFlush FAILED for Type 0x{}",
                    Long.toHexString(capsuleType),
                    f.cause());
              }
            });
      } else {
        logger.debug(
            "✅ Capsule writeAndFlush called (no future returned) for Type 0x{}",
            Long.toHexString(capsuleType));
      }
    } catch (Exception e) {
      if (buf.refCnt() > 0) {
        buf.release();
      }
      logger.error("Failed to send {} capsule", capsuleName, e);
    }
  }

  public static void sendMaxStreamsCapsule(
      @NonNull QuicStreamChannel connectStream, boolean isBidi, long maxStreams) {
    long capsuleType =
        isBidi
            ? WebTransportProtocolSpec.CAPSULE_WT_MAX_STREAMS_BIDI
            : WebTransportProtocolSpec.CAPSULE_WT_MAX_STREAMS_UNI;
    sendCapsule(connectStream, capsuleType, maxStreams, "WT_MAX_STREAMS");
  }

  public static void sendMaxDataCapsule(@NonNull QuicStreamChannel connectStream, long maxData) {
    sendCapsule(
        connectStream, WebTransportProtocolSpec.CAPSULE_WT_MAX_DATA, maxData, "WT_MAX_DATA");
  }

  public static void sendDataBlockedCapsule(
      @NonNull QuicStreamChannel connectStream, long maxData) {
    sendCapsule(
        connectStream, WebTransportProtocolSpec.CAPSULE_WT_DATA_BLOCKED, maxData, "WT_DATA_BLOCKED");
  }

  public static void sendStreamsBlockedCapsule(
      @NonNull QuicStreamChannel connectStream, boolean isBidi, long maxStreams) {
    long capsuleType =
        isBidi
            ? WebTransportProtocolSpec.CAPSULE_WT_STREAMS_BLOCKED_BIDI
            : WebTransportProtocolSpec.CAPSULE_WT_STREAMS_BLOCKED_UNI;
    sendCapsule(connectStream, capsuleType, maxStreams, "WT_STREAMS_BLOCKED");
  }

  public static final long WT_ERROR_FIRST = WebTransportProtocolSpec.WT_APPLICATION_ERROR_FIRST;

  public static final long WT_ERROR_LAST = WebTransportProtocolSpec.WT_APPLICATION_ERROR_LAST;

  /**
   * Maps a 32-bit unsigned WebTransport application error code to a 62-bit HTTP/3 error code as per
   * draft-15 Section 4.4.
   */
  public static long webTransportCodeToHttpCode(long n) {
    if (n < 0 || n > 0xffffffffL) {
      throw new IllegalArgumentException(
          "WebTransport error code must be an unsigned 32-bit integer: " + n);
    }
    return WT_ERROR_FIRST + n + (n / 30L);
  }

  /**
   * Maps a 62-bit HTTP/3 error code back to a 32-bit unsigned WebTransport application error code
   * per Draft-17 Section 4.4 and Section 9.5.
   *
   * @param h 62-bit HTTP/3 error code
   * @return 32-bit unsigned WebTransport application error code ({@code 0x00000000..0xffffffff})
   * @throws IllegalArgumentException if {@code h} is outside {@code WT_APPLICATION_ERROR} or is a
   *     reserved GREASE codepoint ({@code 0x1f * N + 0x21})
   */
  public static long httpCodeToWebTransportCode(long h) {
    if (h >= WT_ERROR_FIRST && h <= WT_ERROR_LAST) {
      if ((h - 0x21L) % 31L == 0L) {
        throw new IllegalArgumentException("HTTP/3 error code is a reserved codepoint: " + h);
      }
      long shifted = h - WT_ERROR_FIRST;
      return shifted - (shifted / 31L);
    }
    throw new IllegalArgumentException(
        "HTTP/3 error code is outside WT_APPLICATION_ERROR range: 0x" + Long.toHexString(h));
  }

  /**
   * Checks whether a 62-bit HTTP/3 error code falls strictly within the {@code
   * WT_APPLICATION_ERROR} range per Draft-17 Section 4.4 and Section 9.5.
   *
   * @param h 62-bit HTTP/3 error code
   * @return {@code true} if {@code h} is a valid {@code WT_APPLICATION_ERROR} codepoint
   */
  public static boolean isWebTransportApplicationError(long h) {
    return h >= WT_ERROR_FIRST && h <= WT_ERROR_LAST && (h - 0x21L) % 31L != 0L;
  }

  /**
   * Maps an inbound QUIC stream reset HTTP/3 error code to a WebTransport application error code
   * when within {@code WT_APPLICATION_ERROR}, or returns {@link OptionalLong#empty()} for
   * non-application HTTP/3 error codes per Draft-17 Section 4.4.
   *
   * @param httpErrorCode 62-bit HTTP/3 error code received in {@code RESET_STREAM}, {@code
   *     RESET_STREAM_AT}, or {@code STOP_SENDING}
   * @return mapped 32-bit application error code, or empty if outside {@code WT_APPLICATION_ERROR}
   */
  public static @NonNull OptionalLong tryMapHttpToApplicationError(long httpErrorCode) {
    if (!isWebTransportApplicationError(httpErrorCode)) {
      return OptionalLong.empty();
    }
    return OptionalLong.of(httpCodeToWebTransportCode(httpErrorCode));
  }

  /**
   * Encapsulates the parameters required to reset a WebTransport QUIC stream.
   */
  public static final class StreamResetRequest {
    private final long sessionId;
    private final long appErrorCode;
    private final long reliableSize;
    private final StreamResetTransport transport;

    /**
     * Constructs a request to reset a WebTransport stream.
     *
     * @param sessionId WebTransport session ID
     * @param appErrorCode 32-bit unsigned application error code
     * @param reliableSize non-negative application payload byte offset
     * @param transport strategy dispatching the reset to the underlying QUIC channel
     */
    public StreamResetRequest(
        long sessionId,
        long appErrorCode,
        long reliableSize,
        @NonNull StreamResetTransport transport) {
      this.sessionId = sessionId;
      this.appErrorCode = appErrorCode;
      this.reliableSize = reliableSize;
      this.transport = Objects.requireNonNull(transport, "transport must not be null");
    }
  }

  /** Resets a QUIC stream with the given application error code and zero reliable offset. */
  public static void resetStream(@NonNull QuicStreamChannel streamChannel, long appErrorCode) {
    resetStream(streamChannel, appErrorCode, 0L);
  }

  /**
   * Resets a QUIC stream with the given application error code and application reliable offset per
   * Draft-17 Section 4.4.
   *
   * @param streamChannel stream channel to reset
   * @param appErrorCode 32-bit unsigned application error code
   * @param reliableSize non-negative application payload byte offset
   */
  public static void resetStream(
      @NonNull QuicStreamChannel streamChannel, long appErrorCode, long reliableSize) {
    resetStream(streamChannel, appErrorCode, reliableSize, StreamResetTransport.NETTY_DEFAULT);
  }

  /**
   * Resets a QUIC stream using the supplied {@link StreamResetTransport}, computing both the mapped
   * {@code WT_APPLICATION_ERROR} code and the exact {@code RESET_STREAM_AT} Reliable Size (local
   * WebTransport stream header bytes + {@code reliableSize}) per Draft-17 Section 4.4.
   *
   * @param streamChannel stream channel to reset
   * @param appErrorCode 32-bit unsigned application error code
   * @param reliableSize non-negative application payload byte offset
   * @param transport strategy dispatching the reset to the underlying QUIC channel
   * @return future returned by the transport strategy
   */
  public static @NonNull ChannelFuture resetStream(
      @NonNull QuicStreamChannel streamChannel,
      long appErrorCode,
      long reliableSize,
      @NonNull StreamResetTransport transport) {
    long sessionId = 0L;
    if (streamChannel.hasAttr(WebTransportAttributeKeys.SESSION_ID_KEY)) {
      Long attrSessionId = streamChannel.attr(WebTransportAttributeKeys.SESSION_ID_KEY).get();
      if (attrSessionId != null && attrSessionId >= 0L) {
        sessionId = attrSessionId;
      }
    }
    return resetStream(
        streamChannel, new StreamResetRequest(sessionId, appErrorCode, reliableSize, transport));
  }

  /**
   * Resets a QUIC stream using the supplied {@link StreamResetRequest}.
   *
   * @param streamChannel stream channel to reset
   * @param request stream reset parameters
   * @return future returned by the transport strategy
   */
  public static @NonNull ChannelFuture resetStream(
      @NonNull QuicStreamChannel streamChannel, @NonNull StreamResetRequest request) {
    Objects.requireNonNull(streamChannel, "streamChannel must not be null");
    Objects.requireNonNull(request, "request must not be null");
    long mappedHttpCode = webTransportCodeToHttpCode(request.appErrorCode);
    boolean localInitiated =
        streamChannel.isLocalCreated()
            || (streamChannel.hasAttr(WebTransportAttributeKeys.SERVER_INITIATED_KEY)
                && Boolean.TRUE.equals(
                    streamChannel.attr(WebTransportAttributeKeys.SERVER_INITIATED_KEY).get()));
    boolean bidirectional =
        streamChannel.type() == null || streamChannel.type() == QuicStreamType.BIDIRECTIONAL;
    long wireReliableSize =
        WebTransportProtocolSpec.computeResetReliableSize(
            localInitiated, bidirectional, Math.max(0L, request.sessionId), request.reliableSize);
    return request.transport.resetSendSide(
        streamChannel, request.appErrorCode, mappedHttpCode, wireReliableSize);
  }

  /** Resets a QUIC stream with the given HTTP/3 error code. */
  public static @NonNull ChannelFuture resetStreamWithHttpCode(
      @NonNull QuicStreamChannel streamChannel, long httpErrorCode) {
    int code = (int) httpErrorCode;
    if (code < 0) {
      long appCode =
          isWebTransportApplicationError(httpErrorCode)
              ? httpCodeToWebTransportCode(httpErrorCode)
              : 0L;
      code = (appCode >= 0 && appCode <= Integer.MAX_VALUE) ? (int) appCode : 0;
    }
    ChannelPromise promise = streamChannel.newPromise();
    streamChannel.shutdown(code, promise);
    return promise;
  }

  /** Formats the readable bytes of a ByteBuf as a hex dump with an ASCII column. */
  public static @NonNull String formatHexBytes(@NonNull ByteBuf buf) {
    int len = buf.readableBytes();
    if (len == 0) {
      return "\n    ├── Wire Bytes: [ ]\n    └── Characters: ( )";
    }
    StringBuilder hexLine = new StringBuilder("[ ");
    StringBuilder charLine = new StringBuilder("( ");
    int readerIndex = buf.readerIndex();
    for (int i = 0; i < len; i++) {
      byte b = buf.getByte(readerIndex + i);
      String hexStr = String.format("0x%02X", b);
      String charStr;
      if (b >= 32 && b < 127) {
        charStr = String.format("'%c'", (char) b);
      } else {
        charStr = "'.'";
      }
      int maxLen = Math.max(hexStr.length(), charStr.length());
      StringBuilder hexVal = new StringBuilder(hexStr);
      while (hexVal.length() < maxLen) {
        hexVal.append(" ");
      }
      StringBuilder charVal = new StringBuilder(charStr);
      while (charVal.length() < maxLen) {
        charVal.insert(0, " ").append(" ");
      }
      if (charVal.length() > maxLen) {
        charVal.setLength(maxLen);
      }
      hexLine.append(hexVal);
      charLine.append(charVal);
      if (i < len - 1) {
        hexLine.append(", ");
        charLine.append(", ");
      }
    }
    hexLine.append(" ]");
    charLine.append(" )");
    return String.format("\n    ├── Wire Bytes: %s\n    └── Characters: %s", hexLine, charLine);
  }

  /** Extracts the parent QUIC channel from a channel handler context. */
  public static @Nullable QuicChannel getQuicChannel(@NonNull ChannelHandlerContext ctx) {
    if (ctx.channel() instanceof QuicStreamChannel) {
      return ((QuicStreamChannel) ctx.channel()).parent();
    } else if (ctx.channel() instanceof QuicChannel) {
      return (QuicChannel) ctx.channel();
    }
    return null;
  }

  /**
   * Resolves a validated {@link WriteBufferWaterMark} from a single configuration snapshot,
   * clamping bounds so partial overrides of low or high watermark never violate {@code low <= high}.
   *
   * @return validated write buffer water mark
   */
  public static @NonNull WriteBufferWaterMark resolveWriteBufferWaterMark() {
    WebTransportConfig.Snapshot snapshot = WebTransportConfig.snapshot();
    int defaultLow = 2 * 1024 * 1024;
    int defaultHigh = 4 * 1024 * 1024;
    String lowKey = "webtransport4j.netty.write_buffer.low_water_mark";
    String highKey = "webtransport4j.netty.write_buffer.high_water_mark";
    Integer parsedLow = snapshot.getIntOrNull(lowKey);
    Integer parsedHigh = snapshot.getIntOrNull(highKey);
    int low = Math.max(1, parsedLow != null ? parsedLow : defaultLow);
    int high = Math.max(1, parsedHigh != null ? parsedHigh : defaultHigh);
    boolean lowOverridden = snapshot.hasNonStaticValue(lowKey) && parsedLow != null;
    boolean highOverridden = snapshot.hasNonStaticValue(highKey) && parsedHigh != null;
    if (low > high) {
      if (highOverridden && !lowOverridden) {
        low = Math.max(1, high / 2);
      } else {
        high = low;
      }
    }
    return new WriteBufferWaterMark(low, high);
  }

  /** Adds traffic shaping handlers to the stream pipeline. */
  public static void addTrafficShapers(@NonNull QuicStreamChannel stream) {
    QuicChannel quic = stream.parent();
    GlobalTrafficShapingHandler globalTrafficShapingHandler = null;
    if (quic != null && quic.parent() != null) {
      globalTrafficShapingHandler =
          quic.parent().attr(WebTransportAttributeKeys.GLOBAL_TRAFFIC_SHAPER).get();
    }
    if (globalTrafficShapingHandler == null && quic != null) {
      WebTransportServer server = quic.attr(WebTransportAttributeKeys.SERVER_KEY).get();
      if (server != null) {
        globalTrafficShapingHandler = server.getTrafficShaper();
      }
    }
    if (globalTrafficShapingHandler != null) {
      stream.pipeline().addFirst("global-traffic-shaper", globalTrafficShapingHandler);
      if (logger.isDebugEnabled()) {
        logger.debug("🔧 Added global traffic shaper to stream {}", stream.streamId());
      }
    }
    GlobalTrafficShapingHandler connShaper =
        quic.attr(WebTransportAttributeKeys.CONN_TRAFFIC_SHAPER).get();
    if (connShaper != null) {
      stream.pipeline().addFirst("conn-traffic-shaper", connShaper);
      if (logger.isDebugEnabled()) {
        logger.debug("🔧 Added connection traffic shaper to stream {}", stream.streamId());
      }
    }
    long streamWriteLimit =
        WebTransportConfig.getLong("webtransport4j.server.traffic.stream.write.limit", 0L);
    long streamReadLimit =
        WebTransportConfig.getLong("webtransport4j.server.traffic.stream.read.limit", 0L);
    if (streamWriteLimit > 0 || streamReadLimit > 0) {
      ChannelTrafficShapingHandler streamShaper =
          new ChannelTrafficShapingHandler(streamWriteLimit, streamReadLimit);
      stream.pipeline().addFirst("stream-traffic-shaper", streamShaper);
      if (logger.isDebugEnabled()) {
        logger.debug("🔧 Added stream traffic shaper to stream {}", stream.streamId());
      }
    }
  }

  /**
   * Checks whether Linux UDP Generic Segmentation Offload (GSO) is supported by active adapters.
   *
   * @return true if GSO is supported or cannot be determined, false if explicitly unsupported
   */
  public static boolean isLinuxUdpGsoSupported() {
    try {
      File netDir = new File("/sys/class/net");
      if (!netDir.exists() || !netDir.isDirectory()) {
        return true; // Non-Linux or sysfs unmounted; default to user setting
      }
      File[] interfaces = netDir.listFiles();
      if (interfaces == null) {
        return true;
      }
      for (File iface : interfaces) {
        String name = iface.getName();
        if ("lo".equals(name)
            || name.startsWith("docker")
            || name.startsWith("veth")
            || name.startsWith("br-")
            || name.startsWith("flannel")
            || name.startsWith("cni")) {
          continue; // Ignore loopback and container virtual bridges
        }
        File operStateFile = new File(iface, "operstate");
        if (operStateFile.exists() && operStateFile.canRead()) {
          String operState =
              new String(Files.readAllBytes(operStateFile.toPath()), StandardCharsets.UTF_8).trim();
          if ("down".equalsIgnoreCase(operState)) {
            continue; // Ignore inactive network adapters
          }
        }
        File featuresFile = new File(iface, "features");
        if (featuresFile.exists() && featuresFile.canRead()) {
          List<String> lines = Files.readAllLines(featuresFile.toPath());
          for (String line : lines) {
            String[] parts = line.split(":", 2);
            if (parts.length == 2) {
              String featureName = parts[0].trim().toLowerCase();
              String featureStatus = parts[1].trim().toLowerCase();
              if ("tx-udp-segmentation".equals(featureName)
                  || "tx_udp_segmentation".equals(featureName)) {
                if (featureStatus.startsWith("off") || featureStatus.contains("off")) {
                  logger.warn(
                      "⚠️ UDP GSO requested, but active network interface '{}' has"
                          + " 'tx-udp-segmentation: off'. Disabling GSO to prevent kernel packet drops.",
                      name);
                  return false;
                }
              }
            }
          }
        }
      }
    } catch (Throwable t) {
      logger.debug("Could not inspect Linux sysfs for UDP GSO support: {}", t.getMessage());
    }
    return true;
  }

  /**
   * Checks whether Linux UDP Generic Receive Offload (GRO) is supported by active adapters.
   *
   * @return true if GRO is supported or cannot be determined, false if explicitly unsupported
   */
  public static boolean isLinuxUdpGroSupported() {
    try {
      File netDir = new File("/sys/class/net");
      if (!netDir.exists() || !netDir.isDirectory()) {
        return true; // Non-Linux or sysfs unmounted; default to user setting
      }
      File[] interfaces = netDir.listFiles();
      if (interfaces == null) {
        return true;
      }
      for (File iface : interfaces) {
        String name = iface.getName();
        if ("lo".equals(name)
            || name.startsWith("docker")
            || name.startsWith("veth")
            || name.startsWith("br-")
            || name.startsWith("flannel")
            || name.startsWith("cni")) {
          continue; // Ignore loopback and container virtual bridges
        }
        File operStateFile = new File(iface, "operstate");
        if (operStateFile.exists() && operStateFile.canRead()) {
          String operState =
              new String(Files.readAllBytes(operStateFile.toPath()), StandardCharsets.UTF_8).trim();
          if ("down".equalsIgnoreCase(operState)) {
            continue; // Ignore inactive network adapters
          }
        }
        File featuresFile = new File(iface, "features");
        if (featuresFile.exists() && featuresFile.canRead()) {
          List<String> lines = Files.readAllLines(featuresFile.toPath());
          for (String line : lines) {
            String[] parts = line.split(":", 2);
            if (parts.length == 2) {
              String featureName = parts[0].trim().toLowerCase();
              String featureStatus = parts[1].trim().toLowerCase();
              if ("rx-udp-gro-forwarding".equals(featureName)
                  || "rx-gro-receive".equals(featureName)) {
                if (featureStatus.startsWith("off") || featureStatus.contains("off")) {
                  logger.warn(
                      "⚠️ Epoll UDP GRO requested (webtransport4j.epoll.udpgro=true), but active"
                          + " network interface '{}' has GRO offload disabled ('{}'). Disabling UDP"
                          + " GRO.",
                      name,
                      line.trim());
                  return false;
                }
              }
            }
          }
        }
      }
    } catch (Throwable t) {
      logger.debug("Could not inspect Linux sysfs for UDP GRO support: {}", t.getMessage());
    }
    return true;
  }

  /**
   * Parses the WT-Available-Protocols header field as an RFC 8941 Structured Fields List of
   * Strings.
   *
   * @param headerValue the raw header value
   * @return a list of advertised subprotocol names
   */
  public static @NonNull List<String> parseAvailableProtocols(@Nullable CharSequence headerValue) {
    if (headerValue == null || headerValue.length() == 0) {
      return Collections.emptyList();
    }
    String val = headerValue.toString().trim();
    if (val.isEmpty()) {
      return Collections.emptyList();
    }
    List<String> list = new ArrayList<>();
    for (String token : val.split(",")) {
      String item = token.trim();
      if (item.startsWith("\"") && item.endsWith("\"") && item.length() >= 2) {
        item = item.substring(1, item.length() - 1).replace("\\\"", "\"").replace("\\\\", "\\");
      }
      if (!item.isEmpty()) {
        list.add(item);
      }
    }
    return list;
  }

  /**
   * Formats a selected subprotocol as an RFC 8941 Structured Fields String (draft-16 § 3.3).
   *
   * @param protocol the protocol name
   * @return formatted String suitable for WT-Protocol header
   */
  public static @NonNull String formatProtocolHeader(@NonNull String protocol) {
    return "\"" + protocol.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
  }

  /**
   * Initializes and admits an incoming client-initiated WebTransport stream.
   *
   * <p>Enforces session existence, session open state, stream limits (accounting and quota
   * enforcement), registers the stream in the session's active stream set with automatic cleanup
   * on stream close, and records metrics.
   *
   * @param ctx the channel handler context of the stream
   * @param streamType the WebTransport stream type prefix (0x41 for bidi, 0x54 for uni)
   * @param sessionId the target WebTransport session ID
   * @return true if the stream was successfully admitted and registered; false if rejected
   */
  public static boolean initializeClientStream(
      @NonNull ChannelHandlerContext ctx, long streamType, long sessionId) {
    Channel channel = ctx.channel();
    Channel parent = channel != null ? channel.parent() : null;
    if (!(channel instanceof QuicStreamChannel) || !(parent instanceof QuicChannel)) {
      logger.warn(
          "❌ Rejecting incoming stream: invalid stream context (parent={}, channel={})"
              + " for session {}",
          parent,
          channel,
          sessionId);
      if (channel instanceof QuicStreamChannel) {
        rejectClientStream(ctx, WebTransportUtils.WT_BUFFERED_STREAM_REJECTED);
      } else if (channel != null) {
        ctx.close();
      }
      return false;
    }
    QuicStreamChannel stream = (QuicStreamChannel) channel;
    QuicChannel quic = (QuicChannel) parent;
    WebTransportSessionManager mgr =
        quic.attr(WebTransportAttributeKeys.WT_SESSION_MGR) != null
            ? quic.attr(WebTransportAttributeKeys.WT_SESSION_MGR).get()
            : null;
    if (mgr == null || !mgr.hasSession(sessionId)) {
      logger.warn("❌ Unknown Session ID: {}", sessionId);
      WebTransportMetricsListener metrics = WebTransportUtils.getMetrics(quic);
      if (metrics != null) {
        metrics.onDatagramDiscarded(sessionId, "unknown_session_id");
      }
      rejectClientStream(ctx, WebTransportUtils.WT_BUFFERED_STREAM_REJECTED);
      return false;
    }

    QuicStreamType streamTypeEnum = stream.type();
    if (streamTypeEnum != null) {
      boolean isBidiStream = streamTypeEnum == QuicStreamType.BIDIRECTIONAL;
      if ((isBidiStream && streamType != WebTransportUtils.BI_STREAM_TYPE)
          || (!isBidiStream && streamType != WebTransportUtils.UNI_STREAM_TYPE)) {
        logger.warn(
            "❌ Protocol Error: Mismatched stream type prefix {} on stream (bidi={})",
            streamType,
            isBidiStream);
        mgr.closeSessionWithFlowControlError(sessionId);
        rejectClientStream(ctx, WebTransportUtils.WT_FLOW_CONTROL_ERROR);
        return false;
      }
    }

    if (streamType == WebTransportUtils.BI_STREAM_TYPE) {
      if (logger.isDebugEnabled()) {
        logger.debug(
            "🆕 Client Initiated BIDIRECTIONAL Stream | Session: {} | StreamID: {}",
            sessionId,
            stream.id());
      }
    } else if (streamType == WebTransportUtils.UNI_STREAM_TYPE) {
      if (logger.isDebugEnabled()) {
        logger.debug(
            "➡️ Client Initiated UNIDIRECTIONAL Stream | Session: {} | StreamID: {}",
            sessionId,
            stream.id());
      }
    } else {
      logger.warn("❓ Unknown Stream Type: {}", streamType);
    }
    Attribute<Long> streamTypeAttr =
        stream.attr(WebTransportAttributeKeys.STREAM_TYPE_KEY);
    if (streamTypeAttr != null) {
      streamTypeAttr.set(streamType);
    }
    Attribute<Long> sessionIdAttr =
        stream.attr(WebTransportAttributeKeys.SESSION_ID_KEY);
    if (sessionIdAttr != null) {
      sessionIdAttr.set(sessionId);
    }
    NettyWebTransportSession session = mgr.get(sessionId);
    if (session == null) {
      logger.warn("❌ Session {} disappeared during stream admission", sessionId);
      rejectClientStream(ctx, WebTransportUtils.WT_SESSION_GONE);
      return false;
    }
    // Draft-16 Section 4.7 permits new streams after WT_DRAIN_SESSION.
    if (!session.isOpen()) {
      logger.warn(
          "❌ Rejecting incoming stream for session {}: session is closed."
              + " Resetting stream with WT_SESSION_GONE.",
          sessionId);
      rejectClientStream(ctx, WebTransportUtils.WT_SESSION_GONE);
      return false;
    }
    boolean isBidi = (streamType == WebTransportUtils.BI_STREAM_TYPE);
    long value =
        isBidi
            ? session.incrementAndGetClientInitiatedStreamsBidi()
            : session.incrementAndGetClientInitiatedStreamsUni();
    long maxAllowed =
        isBidi ? session.getSettingsMaxStreamsBidi() : session.getSettingsMaxStreamsUni();
    if (session.isFlowControlEnabled() && value > maxAllowed) {
      logger.warn(
          "❌ WebTransport stream limit exceeded for session {}: {} > {}",
          sessionId,
          value,
          maxAllowed);
      mgr.closeSessionWithFlowControlError(session);
      rejectClientStream(ctx, WebTransportUtils.WT_FLOW_CONTROL_ERROR);
      return false;
    }
    if (logger.isDebugEnabled()) {
      logger.debug("✅ Protocol Header Consumed | Type: {} Session: {}", streamType, sessionId);
    }
    Attribute<String> pathAttr =
        stream.attr(WebTransportAttributeKeys.SESSION_PATH_KEY);
    if (pathAttr != null && session.path() != null) {
      pathAttr.set(session.path());
    }

    // Coordinate admission with session closure:
    // Atomically register the stream while verifying session is open
    if (!session.registerActiveClientStream(stream, isBidi)) {
      logger.warn(
          "❌ Rejecting incoming stream for session {}: session was closed concurrently."
              + " Resetting stream with WT_SESSION_GONE.",
          sessionId);
      rejectClientStream(ctx, WebTransportUtils.WT_SESSION_GONE);
      return false;
    }

    WebTransportMetricsListener metrics = WebTransportUtils.getMetrics(quic);
    if (metrics != null) {
      final long metricSessionId = sessionId;
      final long metricStreamId = stream.streamId();
      metrics.onStreamOpened(metricSessionId, metricStreamId, isBidi);
      stream
          .closeFuture()
          .addListener(f -> metrics.onStreamClosed(metricSessionId, metricStreamId));
    }
    return true;
  }

  /**
   * Records received data bytes on an active WebTransport stream, updating session read time and
   * enforcing session-level flow control limits.
   *
   * @param ctx the channel handler context of the stream
   * @param payloadBytes the number of payload bytes received
   * @return true if the data is within limits and accepted; false if rejected due to error
   */
  public static boolean recordStreamDataReceived(
      @NonNull ChannelHandlerContext ctx, int payloadBytes) {
    if (payloadBytes <= 0) {
      return true;
    }
    Channel channel = ctx.channel();
    Channel parent = channel != null ? channel.parent() : null;
    if (!(channel instanceof QuicStreamChannel) || !(parent instanceof QuicChannel)) {
      logger.warn(
          "❌ Rejecting received data: invalid stream context (parent={}, channel={})",
          parent,
          channel);
      if (channel instanceof QuicStreamChannel) {
        rejectClientStream(ctx, WebTransportUtils.WT_SESSION_GONE);
      } else if (channel != null) {
        ctx.close();
      }
      return false;
    }
    QuicStreamChannel stream = (QuicStreamChannel) channel;
    QuicChannel quic = (QuicChannel) parent;
    Attribute<Long> sessionIdAttr =
        stream.attr(WebTransportAttributeKeys.SESSION_ID_KEY);
    Long sessionId = sessionIdAttr != null ? sessionIdAttr.get() : null;
    if (sessionId == null) {
      return true;
    }
    Attribute<WebTransportSessionManager> mgrAttr =
        quic.attr(WebTransportAttributeKeys.WT_SESSION_MGR);
    WebTransportSessionManager mgr = mgrAttr != null ? mgrAttr.get() : null;
    if (mgr == null) {
      logger.warn(
          "❌ Received stream data with missing SessionManager for session {}",
          sessionId);
      rejectClientStream(ctx, WebTransportUtils.WT_SESSION_GONE);
      return false;
    }
    NettyWebTransportSession session = mgr.get(sessionId);
    if (session == null || !session.isOpen()) {
      logger.warn(
          "❌ Received data for unknown or closed WebTransport Session {}. Rejecting QUIC stream.",
          sessionId);
      rejectClientStream(ctx, WebTransportUtils.WT_SESSION_GONE);
      return false;
    }

    session.updateLastReadTime();

    if (session.isFlowControlEnabled()) {
      long localLimit = session.getSettingsMaxData();
      long newCumulativeReceived =
          session.incrementCumulativeBytesReceived(payloadBytes);
      // Validate that the increment didn't exceed the limit
      if (newCumulativeReceived > localLimit) {
        logger.warn(
            "❌ Flow control: Read blocked. Cumulative received ({}) exceeds local limit"
                + " ({}). Closing session.",
            newCumulativeReceived,
            localLimit);
        mgr.closeSessionWithFlowControlError(session);
        rejectClientStream(ctx, WebTransportUtils.WT_FLOW_CONTROL_ERROR);
        return false;
      }
      if (logger.isDebugEnabled()) {
        logger.debug(
            "Flow control: Received {} bytes, cumulative = {}/{}",
            payloadBytes,
            newCumulativeReceived,
            localLimit);
      }
    }
    return true;
  }

  /**
   * Returns true if the parent connection has at least one active WebTransport session, or if the
   * parent is not a server-managed {@link QuicChannel} with a session manager attached.
   */
  static boolean hasAnySession(@Nullable Channel parent) {
    if (!(parent instanceof QuicChannel)) {
      return true;
    }
    Attribute<WebTransportSessionManager> mgrAttr =
        parent.attr(WebTransportAttributeKeys.WT_SESSION_MGR);
    WebTransportSessionManager mgr = mgrAttr != null ? mgrAttr.get() : null;
    return mgr == null || mgr.sessionsSize() > 0;
  }

  /**
   * Reserves one slot from the connection's concurrent pending-stream-header budget.
   *
   * @return true if a slot was acquired (or no parent {@link QuicChannel} applies), false if full
   */
  static boolean tryAcquirePendingHeaderSlot(@Nullable Channel parent) {
    if (!(parent instanceof QuicChannel)) {
      return true;
    }
    AtomicInteger pending =
        getOrInitCounter(parent, WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS);
    if (pending == null) {
      return true;
    }
    int limit =
        Math.max(
            1,
            WebTransportConfig.getInt(
                "webtransport4j.webtransport.max.pending.header.streams.per.connection", 16));
    if (pending.incrementAndGet() > limit) {
      pending.decrementAndGet();
      return false;
    }
    return true;
  }

  /** Releases one slot previously acquired via {@link #tryAcquirePendingHeaderSlot(Channel)}. */
  static void releasePendingHeaderSlot(@Nullable Channel parent) {
    if (!(parent instanceof QuicChannel)) {
      return;
    }
    Attribute<AtomicInteger> attr =
        parent.attr(WebTransportAttributeKeys.PENDING_CLIENT_STREAM_HEADERS);
    AtomicInteger pending = attr != null ? attr.get() : null;
    if (pending != null) {
      pending.updateAndGet(v -> v > 0 ? v - 1 : 0);
    }
  }

  /** Resolves the timeout (in milliseconds) allowed to complete a client stream header. */
  static long resolveStreamHeaderTimeoutMs() {
    return Math.max(
        1L, WebTransportConfig.getLong("webtransport4j.webtransport.stream.header.timeout.ms", 2000L));
  }

  /** Signal the protocol error on a {@link QuicStreamChannel} and record the rejection. */
  static void rejectStreamChannel(@NonNull QuicStreamChannel stream, int error) {
    rejectChannel(stream, stream.newPromise(), error);
  }

  /** Signal the protocol error and release local channel ownership even without peer FIN. */
  static void rejectClientStream(@NonNull ChannelHandlerContext ctx, int error) {
    Channel channel = ctx.channel();
    if (channel == null) {
      return;
    }
    ChannelPromise promise = ctx.newPromise();
    if (promise == null && channel instanceof QuicStreamChannel) {
      promise = channel.newPromise();
    }
    rejectChannel(channel, promise, error);
  }

  private static void rejectChannel(
      @NonNull Channel channel, @Nullable ChannelPromise promise, int error) {
    try {
      if (channel instanceof QuicStreamChannel) {
        ChannelPromise shutdownPromise = promise != null ? promise : channel.newPromise();
        ((QuicStreamChannel) channel).shutdown(error, shutdownPromise);
      }
    } finally {
      channel.close();
      Channel parent = channel.parent();
      if (parent instanceof QuicChannel) {
        AtomicInteger rejected =
            getOrInitCounter(parent, WebTransportAttributeKeys.REJECTED_CLIENT_STREAMS);
        if (rejected != null) {
          int limit =
              Math.max(
                  1,
                  WebTransportConfig.getInt(
                      "webtransport4j.webtransport.max.rejected.streams.per.connection", 64));
          if (rejected.incrementAndGet() >= limit) {
            // Netty retains remotely-created stream entries until peer FIN/RESET, even after local
            // close. Bound peers that ignore STOP_SENDING by retiring the abusive connection.
            logger.warn("Closing QUIC connection after {} rejected WebTransport streams", limit);
            ((QuicChannel) parent)
                .close(
                    true,
                    (int) io.netty.handler.codec.http3.Http3ErrorCode.H3_EXCESSIVE_LOAD.code(),
                    Unpooled.EMPTY_BUFFER);
          }
        }
      }
    }
  }

  private static @Nullable AtomicInteger getOrInitCounter(
      @NonNull Channel channel, @NonNull AttributeKey<AtomicInteger> key) {
    Attribute<AtomicInteger> attribute = channel.attr(key);
    if (attribute == null) {
      return null;
    }
    AtomicInteger counter = attribute.get();
    if (counter == null) {
      AtomicInteger candidate = new AtomicInteger();
      AtomicInteger existing = attribute.setIfAbsent(candidate);
      counter = existing == null ? candidate : existing;
    }
    return counter;
  }

  /**
   * Shared per-stream guard that bounds concurrent pending client WT stream headers and enforces a
   * header-completion timeout so peers cannot stall streams indefinitely without a Session ID.
   */
  static final class PendingHeaderGuard {
    private boolean slotAcquired;
    private boolean rejected;
    private boolean completed;
    private @Nullable ScheduledFuture<?> timeoutFuture;
    private @Nullable Channel pendingParent;

    boolean isActive() {
      return slotAcquired;
    }

    boolean isRejected() {
      return rejected;
    }

    boolean begin(
        @NonNull ChannelHandlerContext ctx,
        @NonNull String streamKind,
        @Nullable Runnable onBeforeReject) {
      if (completed || rejected || slotAcquired) {
        return !rejected;
      }
      Channel channel = ctx.channel();
      Channel parent = channel != null ? channel.parent() : null;
      if (!hasAnySession(parent)) {
        reject(ctx, streamKind + ": no active WebTransport session", onBeforeReject, false);
        return false;
      }
      if (!tryAcquirePendingHeaderSlot(parent)) {
        reject(ctx, streamKind + ": pending header limit exceeded", onBeforeReject, false);
        return false;
      }
      slotAcquired = true;
      pendingParent = parent;
      if (ctx.executor() != null) {
        long timeoutMs = resolveStreamHeaderTimeoutMs();
        timeoutFuture =
            ctx.executor()
                .schedule(
                    () -> onTimeout(ctx, streamKind, timeoutMs, onBeforeReject),
                    timeoutMs,
                    TimeUnit.MILLISECONDS);
      }
      return true;
    }

    void complete() {
      completed = true;
      release();
    }

    void markRejectedAndRelease() {
      rejected = true;
      release();
    }

    void reject(
        @NonNull ChannelHandlerContext ctx,
        @NonNull String reason,
        @Nullable Runnable onBeforeReject,
        boolean requireOpen) {
      if (rejected) {
        return;
      }
      rejected = true;
      release();
      if (onBeforeReject != null) {
        onBeforeReject.run();
      }
      Channel channel = ctx.channel();
      if (channel != null && (!requireOpen || channel.isOpen())) {
        logger.warn("❌ Rejecting {}", reason);
        rejectClientStream(ctx, WT_BUFFERED_STREAM_REJECTED);
      }
    }

    void release() {
      ScheduledFuture<?> future = timeoutFuture;
      if (future != null) {
        timeoutFuture = null;
        future.cancel(false);
      }
      if (slotAcquired) {
        slotAcquired = false;
        releasePendingHeaderSlot(pendingParent);
        pendingParent = null;
      }
    }

    private void onTimeout(
        @NonNull ChannelHandlerContext ctx,
        @NonNull String streamKind,
        long timeoutMs,
        @Nullable Runnable onBeforeReject) {
      timeoutFuture = null;
      if (completed || rejected || ctx.isRemoved()) {
        return;
      }
      reject(
          ctx,
          streamKind + " after " + timeoutMs + " ms without Session ID",
          onBeforeReject,
          true);
    }
  }
}
