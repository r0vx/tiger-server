package com.virjar.sekiro.netty.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import java.util.List;

public class SekiroNatMessageDecoderError extends ByteToMessageDecoder {
    private static final byte HEADER_SIZE = 4;
    private static final int SERIAL_NUMBER_SIZE = 8;
    private static final int TYPE_SIZE = 1;
    private static final int URI_LENGTH_SIZE = 1;

    @Override  // io.netty.handler.codec.ByteToMessageDecoder
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List list0) {
        if(in.readableBytes() < 4) {
            return;
        }

        int v = in.getInt(0);
        if(in.readableBytes() < v) {
            return;
        }

        in.readInt();
        SekiroNatMessage sekiroNatMessage = new SekiroNatMessage();
        sekiroNatMessage.setType(in.readByte());
        sekiroNatMessage.setSerialNumber(in.readLong());
        int v1 = in.readByte();
        byte[] uriBytes = new byte[v1];
        in.readBytes(uriBytes);
        sekiroNatMessage.setExtra(new String(uriBytes));
        byte[] data = new byte[v - 10 - v1];
        in.readBytes(data);
        sekiroNatMessage.setData(data);
        list0.add(sekiroNatMessage);
    }
}

