/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.handler.codec.http;

import com.aayushatharva.brotli4j.decoder.DecoderJNI;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.compression.Brotli;
import io.netty.handler.codec.compression.DecompressionException;
import io.netty.util.internal.ObjectUtil;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * Decompresses a {@link ByteBuf} encoded with the brotli format for an {@link HttpContentDecompressor} that has a
 * {@code maxAllocation} configured.
 * <p>
 * {@link io.netty.handler.codec.compression.BrotliDecoder} collects the whole decompressed output of an input buffer
 * before it is passed on and cannot bound the size of its output buffers, so a small, highly compressed body would
 * still be fully inflated in memory. This decoder instead forwards the decompressed data as soon as brotli produces
 * it, in buffers of at most {@code outputBufferSize} bytes.
 * <p>
 * See <a href="https://github.com/google/brotli">brotli</a>.
 */
final class HttpBrotliDecoder extends ByteToMessageDecoder {

    private static final int DEFAULT_INPUT_BUFFER_SIZE = 8 * 1024;

    static {
        try {
            Brotli.ensureAvailability();
        } catch (Throwable throwable) {
            throw new ExceptionInInitializerError(throwable);
        }
    }

    private final int outputBufferSize;
    private DecoderJNI.Wrapper decoder;
    private boolean destroyed;

    /**
     * Creates a new decoder with a default 8kB input buffer.
     *
     * @param outputBufferSize maximum size, in bytes, of each decompressed buffer forwarded downstream
     */
    HttpBrotliDecoder(int outputBufferSize) {
        this.outputBufferSize = ObjectUtil.checkPositive(outputBufferSize, "outputBufferSize");
    }

    /**
     * Forwards the output brotli has ready, split in buffers of at most {@code outputBufferSize} bytes.
     *
     * @return {@code false} if the decoder was destroyed while forwarding, e.g. because the channel was closed.
     */
    private boolean forwardOutput(ChannelHandlerContext ctx) {
        ByteBuffer nativeBuffer = decoder.pull();
        // nativeBuffer actually wraps brotli's internal buffer so we need to copy its content
        while (nativeBuffer.hasRemaining()) {
            int length = Math.min(nativeBuffer.remaining(), outputBufferSize);
            ByteBuf copy = ctx.alloc().heapBuffer(length);
            int limit = nativeBuffer.limit();
            nativeBuffer.limit(nativeBuffer.position() + length);
            copy.writeBytes(nativeBuffer);
            nativeBuffer.limit(limit);
            ctx.fireChannelRead(copy);
            if (destroyed) {
                // The native buffer was released together with the decoder and must not be accessed anymore.
                return false;
            }
        }
        return true;
    }

    private void decompress(ChannelHandlerContext ctx, ByteBuf input) {
        for (;;) {
            DecoderJNI.Status status = decoder.getStatus();
            if (status == DecoderJNI.Status.DONE) {
                destroy();
                return;
            }
            if (status == DecoderJNI.Status.OK) {
                decoder.push(0);
            } else if (status == DecoderJNI.Status.NEEDS_MORE_INPUT) {
                while (decoder.hasOutput()) {
                    if (!forwardOutput(ctx)) {
                        return;
                    }
                }

                if (!input.isReadable()) {
                    return;
                }

                ByteBuffer decoderInputBuffer = decoder.getInputBuffer();
                decoderInputBuffer.clear();
                int readBytes = readBytes(input, decoderInputBuffer);
                decoder.push(readBytes);
            } else if (status == DecoderJNI.Status.NEEDS_MORE_OUTPUT) {
                if (!forwardOutput(ctx)) {
                    return;
                }
            } else {
                throw new DecompressionException("Brotli stream corrupted");
            }
        }
    }

    private static int readBytes(ByteBuf in, ByteBuffer dest) {
        int limit = Math.min(in.readableBytes(), dest.remaining());
        ByteBuffer slice = dest.slice();
        slice.limit(limit);
        in.readBytes(slice);
        dest.position(dest.position() + limit);
        return limit;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
        decoder = new DecoderJNI.Wrapper(DEFAULT_INPUT_BUFFER_SIZE);
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
        if (destroyed) {
            // Skip data received after finished.
            in.skipBytes(in.readableBytes());
            return;
        }

        if (!in.isReadable()) {
            return;
        }

        try {
            decompress(ctx, in);
        } catch (Exception e) {
            destroy();
            throw e;
        }
    }

    private void destroy() {
        if (!destroyed) {
            destroyed = true;
            decoder.destroy();
        }
    }

    @Override
    protected void handlerRemoved0(ChannelHandlerContext ctx) throws Exception {
        try {
            destroy();
        } finally {
            super.handlerRemoved0(ctx);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        try {
            destroy();
        } finally {
            super.channelInactive(ctx);
        }
    }
}
