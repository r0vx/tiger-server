package com.virjar.sekiro.netty.protocol;

import java.util.Arrays;

public class SekiroNatMessage {
    public static final byte C_TYPE_REGISTER = 1;
    public static final byte TYPE_HEARTBEAT = 7;
    public static final byte TYPE_INVOKE = 2;
    private byte[] data;
    private String extra;
    private long serialNumber;
    private byte type;

    public byte[] getData() {
        return this.data;
    }

    public String getExtra() {
        return this.extra;
    }

    public long getSerialNumber() {
        return this.serialNumber;
    }

    public byte getType() {
        return this.type;
    }

    public String getTypeReadable() {
        int v = this.type;
        if(v == 1) {
            return "C_TYPE_REGISTER";
        }

        switch(v) {
            case 2: {
                return "TYPE_INVOKE";
            }
            case 7: {
                return "TYPE_HEARTBEAT";
            }
            default: {
                return "TYPE_UNKNOWN_" + ((int)this.type);
            }
        }
    }

    public void setData(byte[] data) {
        this.data = data;
    }

    public void setExtra(String extra) {
        this.extra = extra;
    }

    public void setSerialNumber(long serialNumber) {
        this.serialNumber = serialNumber;
    }

    public void setType(byte type) {
        this.type = type;
    }

    @Override
    public String toString() {
        return "ProxyMessage [type=" + ((int)this.type) + ", serialNumber=" + this.serialNumber + ", extra=" + this.extra + ", data=" + Arrays.toString(this.data) + "]";
    }
}

