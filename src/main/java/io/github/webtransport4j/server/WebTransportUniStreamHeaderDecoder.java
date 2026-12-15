package io.github.webtransport4j.server;

import static io.github.webtransport4j.server.WebTransportUtils.readVariableLengthInt;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.ByteToMessageDecoder;
import java.util.List;
import org.jspecify.annotations.NonNull;

/**
 * Decodes WebTransport unidirectional stream headers.
 *
 * @author https://github.com/sanjomo
 * @date 24/06/26 2:02 pm
 */
public class WebTransportUniStreamHeaderDecoder extends ByteToMessageDecoder {

  private boolean sessionHeaderRead = false;

  private final WebTransportUtils.PendingHeaderGuard headerGuard =
      new WebTransportUtils.PendingHeaderGuard();

  private final long streamType;

  public WebTransportUniStreamHeaderDecoder(long streamType) {
    this.streamType = streamType;
  }

  @Override
  public void handlerAdded(@NonNull ChannelHandlerContext ctx) throws Exception {
    super.handlerAdded(ctx);
    if (!sessionHeaderRead) {
      headerGuard.begin(ctx, "unidirectional WebTransport stream", null);
    }
  }

  @Override
  protected void handlerRemoved0(@NonNull ChannelHandlerContext ctx) throws Exception {
    headerGuard.release();
    super.handlerRemoved0(ctx);
  }

  @Override
  public void channelInactive(@NonNull ChannelHandlerContext ctx) throws Exception {
    headerGuard.release();
    super.channelInactive(ctx);
  }

  @Override
  protected void decode(
      @NonNull ChannelHandlerContext ctx, @NonNull ByteBuf in, @NonNull List<Object> out)
      throws Exception {
    if (headerGuard.isRejected()) {
      in.skipBytes(in.readableBytes());
      return;
    }
    if (!sessionHeaderRead) {
      in.markReaderIndex();
      long sessionId = readVariableLengthInt(in);
      if (sessionId == -1) {
        in.resetReaderIndex();
        return;
      }
      if (!WebTransportUtils.initializeClientStream(ctx, this.streamType, sessionId)) {
        headerGuard.markRejectedAndRelease();
        in.skipBytes(in.readableBytes());
        return;
      }
      sessionHeaderRead = true;
      headerGuard.complete();
    }
    if (!in.isReadable()) {
      return;
    }
    int payloadBytes = in.readableBytes();
    if (!WebTransportUtils.recordStreamDataReceived(ctx, payloadBytes)) {
      in.skipBytes(in.readableBytes());
      return;
    }
    ctx.pipeline().replace(this, "uniStreamPayloadHandler", ZeroGcUniStreamHandler.INSTANCE);
    out.add(in.readRetainedSlice(in.readableBytes()));
  }

  @Override
  protected void decodeLast(
      @NonNull ChannelHandlerContext ctx, @NonNull ByteBuf in, @NonNull List<Object> out)
      throws Exception {
    super.decodeLast(ctx, in, out);
    if (!sessionHeaderRead && !headerGuard.isRejected() && !ctx.isRemoved()) {
      in.skipBytes(in.readableBytes());
      headerGuard.reject(
          ctx, "unidirectional WebTransport stream closed before Session ID", null, true);
    }
  }

  /**
   * Lightweight payload handler that unconditionally replaces the decoder once the
   * unidirectional stream header has been consumed.
   */
  @ChannelHandler.Sharable
  public static final class ZeroGcUniStreamHandler extends ChannelInboundHandlerAdapter {

    public static final ZeroGcUniStreamHandler INSTANCE = new ZeroGcUniStreamHandler();

    @Override
    public void channelRead(@NonNull ChannelHandlerContext ctx, @NonNull Object msg)
        throws Exception {
      if (msg instanceof ByteBuf) {
        ByteBuf buf = (ByteBuf) msg;
        int payloadBytes = buf.readableBytes();
        if (payloadBytes > 0) {
          if (!WebTransportUtils.recordStreamDataReceived(ctx, payloadBytes)) {
            buf.release();
            return;
          }
        }
        ctx.fireChannelRead(buf);
        return;
      }
      ctx.fireChannelRead(msg);
    }
  }
}
