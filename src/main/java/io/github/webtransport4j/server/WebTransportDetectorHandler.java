package io.github.webtransport4j.server;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.traffic.ChannelTrafficShapingHandler;
import io.netty.handler.traffic.GlobalTrafficShapingHandler;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;
import java.util.List;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Detects whether a newly created QUIC bidirectional stream is:
 *
 * <p>1. A normal HTTP/3 request stream 2. A WebTransport WT_STREAM (0x41) -BiDirectional
 *
 * <p>This implementation: - Uses Netty's built-in cumulation via ByteToMessageDecoder - Handles
 * fragmented packets correctly - Uses QUIC varint decoding instead of raw byte matching - Does not
 * consume bytes during detection
 */
public final class WebTransportDetectorHandler extends ByteToMessageDecoder {

  private static final Logger logger = LoggerFactory.getLogger(WebTransportDetectorHandler.class);

  public WebTransportDetectorHandler() {}

  private boolean detected;

  @Override
  protected void decode(
      @NonNull ChannelHandlerContext ctx, @NonNull ByteBuf in, @NonNull List<Object> out) {
    if (detected) {
      if (in.isReadable()) {
        out.add(in.readRetainedSlice(in.readableBytes()));
      }
      return;
    }
    if (!in.isReadable()) {
      return;
    }
    if (logger.isTraceEnabled()) {
      logger.trace(
          "📦 [SNIFFER] Bytes: {} | HEX: [{}]", in.readableBytes(), ByteBufUtil.hexDump(in));
    }

    long marker = peekVarInt(in);
    // Not enough bytes yet to decode a complete QUIC varint.
    if (marker == -1) {
      return;
    }
    if (marker == WebTransportUtils.BI_STREAM_TYPE) {
      Channel channel = ctx.channel();
      if (channel instanceof QuicStreamChannel) {
        long streamId = ((QuicStreamChannel) channel).streamId();
        if (streamId == 0) {
          logger.warn(
              "❌ Malicious WT_STREAM (0x41) on streamId == 0: stream 0 cannot reference an"
                  + " established WebTransport session");
          in.skipBytes(in.readableBytes());
          detected = true;
          WebTransportUtils.rejectClientStream(ctx, WebTransportUtils.WT_BUFFERED_STREAM_REJECTED);
          return;
        }
      }
      if (!WebTransportUtils.hasAnySession(channel != null ? channel.parent() : null)) {
        logger.warn("❌ Rejecting WT_STREAM (0x41) without an active WebTransport session");
        in.skipBytes(in.readableBytes());
        detected = true;
        WebTransportUtils.rejectClientStream(ctx, WebTransportUtils.WT_BUFFERED_STREAM_REJECTED);
        return;
      }
      if (logger.isDebugEnabled()) {
        logger.debug(
            "🚀 Decision: WebTransport WT_STREAM detected (0x{})", Long.toHexString(marker));
      }
      detected = true;
      hijackPipeline(ctx);
      return;
    }
    if (logger.isDebugEnabled()) {
      logger.debug(
          "👉 Decision: Standard HTTP/3 request stream (first varint = 0x{})",
          Long.toHexString(marker));
    }
    detected = true;
    ctx.pipeline()
        .addAfter(
            ctx.name(),
            Http3WtStreamFrameGuard.HANDLER_NAME,
            Http3WtStreamFrameGuard.forRequestStream());
    ctx.pipeline().remove(this);
  }

  /**
   * Peeks a QUIC variable-length integer without consuming bytes.
   *
   * <p>Returns: - decoded value - -1 if more bytes are needed
   */
  private static long peekVarInt(@NonNull ByteBuf in) {
    in.markReaderIndex();
    try {
      return WebTransportUtils.readVariableLengthInt(in);
    } finally {
      in.resetReaderIndex();
    }
  }

  /**
   * Removes HTTP/3 request-stream handlers and keeps only the handlers needed for raw WebTransport
   * processing.
   */
  private void hijackPipeline(@NonNull ChannelHandlerContext ctx) {
    ChannelPipeline p = ctx.pipeline();
    List<String> toRemove = new ObjectArrayList<>();
    RawWebTransportHandler rawHandler = null;
    for (String name : p.names()) {
      ChannelHandler h = p.get(name);
      if (h == null) {
        continue;
      }
      if (h == this) {
        continue;
      }
      if (h instanceof RawWebTransportHandler) {
        rawHandler = (RawWebTransportHandler) h;
        continue;
      }
      if (h instanceof QuicGlobalSniffer
          || h instanceof WebTransportStreamFrameDecoder
          || h instanceof MessageDispatcher
          || h instanceof GlobalTrafficShapingHandler
          || h instanceof ChannelTrafficShapingHandler
          || h instanceof WebTransportChunkedWriteHandler) {
        continue;
      }
      toRemove.add(name);
    }
    for (String name : toRemove) {
      try {
        p.remove(name);
        if (logger.isDebugEnabled()) {
          logger.debug("🗑 Removed: {}", name);
        }
      } catch (Exception e) {
        logger.warn("Failed removing handler: {}", name, e);
      }
    }
    if (rawHandler != null) {
      ChannelHandlerContext rawCtx = p.context(rawHandler);
      if (rawCtx != null) {
        rawHandler.beginClientHeaderWait(rawCtx);
      }
    }
    p.remove(this);
  }
}
