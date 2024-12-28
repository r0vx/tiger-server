package com.virjar.sekiro.netty.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

public class SekiroMessageEncoder extends MessageToByteEncoder {
    private static final int SERIAL_NUMBER_SIZE = 8;
    private static final int TYPE_SIZE = 1;
    private static final int URI_LENGTH_SIZE = 1;

    protected void encode(ChannelHandlerContext ctx, SekiroNatMessage msg, ByteBuf out) throws Exception {
        int bodyLength = 10;
        byte[] uriBytes = null;
        if(msg.getExtra() != null) {
            uriBytes = msg.getExtra().getBytes();
            bodyLength = 10 + uriBytes.length;
        }

        if(msg.getData() != null) {
            bodyLength += msg.getData().length;
        }

        out.writeInt(bodyLength);
        out.writeByte(msg.getType());
        out.writeLong(msg.getSerialNumber());
        if(uriBytes == null) {
            out.writeByte(0);
        }
        else {
            out.writeByte(((int)(((byte)uriBytes.length))));
            out.writeBytes(uriBytes);
        }

        if(msg.getData() != null) {
            out.writeBytes(msg.getData());
        }
    }

    @Override  // io.netty.handler.codec.MessageToByteEncoder
    protected void encode(ChannelHandlerContext channelHandlerContext0, Object object0, ByteBuf byteBuf0) throws Exception {
        this.encode(channelHandlerContext0, ((SekiroNatMessage)object0), byteBuf0);
    }
}

